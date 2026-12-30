package cmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/datapointchris/goapiauth/authtest"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/handover"
	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/publicweb"
	"github.com/datapointchris/ingestion/scan"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

// The service client that a worker hands items over to the stand-in library
// as.
const (
	libraryClient = "content-library-svc-ingestion"
	librarySecret = "library-secret"
)

// standInLibrary answers the content library's two hand-over routes as its
// item-handover schema states them. PUT /api/v1/originals/{sha256} keeps
// bytes that hash to their name. PUT /api/v1/items/{address} takes a body
// that holds to the schema, refuses one whose original it does not hold with
// 422 original_not_held, and one older than the revision it holds with 409
// revision_superseded. Both admit a service token whose scp holds the
// hand-over scope.
type standInLibrary struct {
	*httptest.Server
	mu        sync.Mutex
	items     map[string]heldHandOver
	originals map[string]int64
}

// heldHandOver is what the stand-in reads of a hand-over it took.
type heldHandOver struct {
	Revision     int                `json:"revision"`
	Type         string             `json:"type"`
	Outcome      string             `json:"outcome"`
	OutcomeCause string             `json:"outcome_cause"`
	Lists        []string           `json:"lists"`
	Original     *handover.Original `json:"original"`
	RulesVersion string             `json:"rules_version"`
	Findings     []handover.Finding `json:"findings"`
}

func newStandInLibrary(t *testing.T, provider *authtest.Provider) *standInLibrary {
	t.Helper()
	provider.Register(libraryClient, librarySecret, handover.Scope)
	verifier := provider.Verifier(t, "content-library-cli-", "content-library-svc-")
	schema := handOverSchema(t)
	l := &standInLibrary{items: map[string]heldHandOver{}, originals: map[string]int64{}}
	admitted := func(w http.ResponseWriter, r *http.Request) bool {
		token, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		caller, err := verifier.Verify(r.Context(), token)
		if !bearer || err != nil || !caller.Service || !slices.Contains(caller.Scopes, handover.Scope) {
			libraryRefuses(w, http.StatusForbidden, "forbidden")
			return false
		}
		return true
	}
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /api/v1/originals/{sha256}", func(w http.ResponseWriter, r *http.Request) {
		if !admitted(w, r) {
			return
		}
		raw, err := io.ReadAll(r.Body)
		sum := sha256.Sum256(raw)
		if err != nil || hex.EncodeToString(sum[:]) != r.PathValue("sha256") {
			libraryRefuses(w, http.StatusUnprocessableEntity, "sha256_mismatch")
			return
		}
		l.mu.Lock()
		l.originals[r.PathValue("sha256")] = int64(len(raw))
		l.mu.Unlock()
		writeLibrary(w, http.StatusOK, map[string]any{"sha256": r.PathValue("sha256"), "size_bytes": len(raw)})
	})
	mux.HandleFunc("PUT /api/v1/items/{address}", func(w http.ResponseWriter, r *http.Request) {
		if !admitted(w, r) {
			return
		}
		raw, err := io.ReadAll(io.LimitReader(r.Body, handover.MaxBodyBytes+1))
		if err != nil {
			t.Fatal(err)
		}
		holdsToLibrary(t, schema, raw, "the hand-over of "+r.PathValue("address"))
		var sent heldHandOver
		if err := json.Unmarshal(raw, &sent); err != nil {
			libraryRefuses(w, http.StatusUnprocessableEntity, "invalid_item")
			return
		}
		l.mu.Lock()
		defer l.mu.Unlock()
		if o := sent.Original; o != nil && o.Home == nil && l.originals[o.SHA256] != o.SizeBytes {
			libraryRefuses(w, http.StatusUnprocessableEntity, "original_not_held")
			return
		}
		if held, ok := l.items[r.PathValue("address")]; ok && held.Revision > sent.Revision {
			libraryRefuses(w, http.StatusConflict, "revision_superseded")
			return
		}
		l.items[r.PathValue("address")] = sent
		writeLibrary(w, http.StatusOK, map[string]any{"key": r.PathValue("address"), "revision": sent.Revision})
	})
	l.Server = httptest.NewServer(mux)
	t.Cleanup(l.Close)
	return l
}

func libraryRefuses(w http.ResponseWriter, status int, code string) {
	writeLibrary(w, status, map[string]any{"error": http.StatusText(status), "message": code, "code": code})
}

func writeLibrary(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func (l *standInLibrary) held(key string) (heldHandOver, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	held, ok := l.items[key]
	return held, ok
}

// handOverSchema is handover's byte copy of the content library's
// item-handover schema.
func handOverSchema(t *testing.T) *jsonschema.Schema {
	t.Helper()
	copied, err := os.ReadFile(mustAbs(t, "../handover/testdata/item-handover.schema.json"))
	if err != nil {
		t.Fatal(err)
	}
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(copied))
	if err != nil {
		t.Fatal(err)
	}
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	const id = "urn:content-library:item-handover:v1"
	if err := compiler.AddResource(id, document); err != nil {
		t.Fatal(err)
	}
	return compiler.MustCompile(id)
}

// handOverSender is the hand-over handler that a worker opens from a config
// whose [hand-over] names the stand-in, with the client's secret in the
// environment.
func (p *pipeline) handOverSender(t *testing.T, library *standInLibrary) worker.Handler {
	t.Helper()
	t.Setenv(handOverSecretEnv, librarySecret)
	sender := openHandOver(t.Context(), serviceClient{API: library.URL, ClientID: libraryClient}, p.provider.URL, p.worker, quiet)
	if sender == nil {
		t.Fatal("the worker opened no hand-over sender")
	}
	return sender
}

// A save that a person drops is handed over to the library with its cause and
// on no list, its bytes kept before it. Placed later by the articles choice on
// life-articles, the articles destination, it is handed over again at
// its next revision, and goes on the articles list.
func TestADroppedItemHasARowWithItsCauseAndIsOnNoList(t *testing.T) {
	p := newGatedPipeline(t, exampleSetWith(t, sideDefaults))
	library := newStandInLibrary(t, p.provider)
	key := "reddit/t3_bb2"
	p.landExports(t, map[string][]byte{"first": redditExport(redditSave("t3_bb2", "golang"))})
	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)
	if out, err := runCLI(t, "review", "drop", key, "--cause", "subreddit", "--config", p.config); err != nil {
		t.Fatalf("review drop printed %q, %v", out, err)
	}
	sender := p.handOverSender(t, library)
	if ran := p.run(t, sender); ran != 1 {
		t.Fatalf("the worker ran %d hand-overs after the drop, want 1 of the dropped save", ran)
	}
	held, ok := library.held(key)
	if !ok || held.Revision != 1 || held.Outcome != "dropped" || held.OutcomeCause != "subreddit" || len(held.Lists) != 0 {
		t.Fatalf("the library holds %s as %s, want revision 1 dropped for subreddit on no list", key, jsonOf(held))
	}
	if held.Original == nil || library.originals[held.Original.SHA256] != held.Original.SizeBytes {
		t.Errorf("the library holds no original %s that the hand-over names", jsonOf(held.Original))
	}

	if out, err := runCLI(t, "review", "place", key, "articles", "--config", p.config); err != nil {
		t.Fatalf("review place printed %q, %v", out, err)
	}
	if ran := p.run(t, sender); ran != 1 {
		t.Fatalf("the worker ran %d hand-overs after the placement, want 1", ran)
	}
	if held, _ := library.held(key); held.Revision != 2 || held.Outcome != "placed" || !slices.Equal(held.Lists, []string{"articles"}) {
		t.Errorf("after the placement the library holds %s as %s, want revision 2 placed on articles", key, jsonOf(held))
	}
}

// A books share that lists nothing, as one that failed to mount does, while
// serve reads a book below homes_handed_over_whole for its hand-over: the
// item goes to the library by its place, and the task tries again. Once the
// share is back, the retry puts the book's bytes, read from its home through
// serve's blob route, and the item still names its home. serve says so on the
// body's answer, so the worker reads no list of its own.
func TestABookWhoseShareIsAwayGoesByItsPlaceAndIsKeptWithItsBytesOnceTheShareIsBack(t *testing.T) {
	books := t.TempDir()
	const name, body = "shelf/whole.pdf", "a book whose bytes travel"
	path := filepath.Join(books, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(body))
	key, err := itemkey.FromFileSHA256(hex.EncodeToString(sum[:]))
	if err != nil {
		t.Fatal(err)
	}
	extractors := standInBookExtractors(t)
	p := newPipelineOver(t, extractors, afterStage(quiet), map[string]string{"books": books}, "books")
	declarations := exampleSetWith(t, sideDefaults+"  - name: learning\n    side: personal\n    tags: [book]\n    deliverer: learning-resources\n")
	p.apply(t, declarations)
	library := newStandInLibrary(t, p.provider)
	set, err := connectors.Read(declarations, nil)
	if err != nil {
		t.Fatal(err)
	}
	folder, _ := set.Connector("books-folder")
	if _, err := connectors.ScanFolder(t.Context(), p.lander, folder, time.Now().Add(time.Minute), time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	p.parse(t, extractors)
	p.scanFindingNothing(t)

	away := books + ".away"
	if err := os.Rename(books, away); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(books, 0o700); err != nil {
		t.Fatal(err)
	}
	sender := p.handOverSender(t, library)
	claimed, err := p.worker.Claim(t.Context(), server.ClaimRequest{WorkerID: "test", Capabilities: []string{store.StageHandOver}, Version: "test", Max: 1, LeaseSeconds: 60})
	if err != nil || len(claimed.Tasks) != 1 {
		t.Fatalf("the worker claimed %+v, %v; want the book's hand-over", claimed, err)
	}
	task := claimed.Tasks[0]
	result := sender.Run(t.Context(), task)
	if result.Outcome != server.OutcomeRetry || result.Error == nil || !strings.Contains(*result.Error, server.CodeBlobHomeUnread) {
		t.Errorf("with the share away the hand-over ended %+v, want a retry naming %s", result, server.CodeBlobHomeUnread)
	}
	if held, ok := library.held(key); !ok || held.Original == nil || held.Original.Home == nil || library.originals[held.Original.SHA256] != 0 {
		t.Errorf("with the share away the library holds %s as %s, want the item by its place and no bytes", key, jsonOf(held))
	}
	if err := p.worker.Report(t.Context(), task.ID, server.ReportRequest{Token: task.LeaseToken, TaskResult: result}); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(books); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(away, books); err != nil {
		t.Fatal(err)
	}

	if ran := p.run(t, sender); ran != 1 {
		t.Fatalf("the worker ran %d hand-overs once the share was back, want the retry", ran)
	}
	held, ok := library.held(key)
	if !ok || held.Original == nil || held.Original.Home == nil || *held.Original.Home != (handover.Home{Root: "books", Path: name}) {
		t.Fatalf("the library holds %s as %s, want its original at books:%s", key, jsonOf(held), name)
	}
	if kept := library.originals[held.Original.SHA256]; kept != int64(len(body)) {
		t.Errorf("the library keeps %d bytes of the book's original, want its %d", kept, len(body))
	}
}

// foundACommandAndAThreat scans each parse as rules-1 finding one command
// that the text suggests and one span aimed at its reader.
type foundACommandAndAThreat struct{ client *worker.Client }

func (foundACommandAndAThreat) Capability() string { return scan.Capability }

func (h foundACommandAndAThreat) Run(ctx context.Context, task worker.Task) worker.Result {
	parse, err := h.client.TaskParse(ctx, task.ID, task.LeaseToken, store.ParsePick{})
	if err != nil {
		reason := err.Error()
		return worker.Result{Outcome: server.OutcomeFailed, Error: &reason}
	}
	return worker.Result{Outcome: server.OutcomeDone, Outputs: []server.ReportOutput{{
		Producer: scan.Producer, ProducerVersion: store.ScanVersion("rules-1", parse.Extractor, parse.ExtractorVersion),
		State: store.OutputDone, InputProducer: &parse.Extractor, InputVersion: &parse.ExtractorVersion,
		Findings: []store.Finding{{Rule: "ingestion.command", Severity: "info", Length: 3}, {Rule: "test-instruction", Severity: "high", Length: 4}},
		Spans:    []store.Span{{Rule: "ingestion.command", Span: "Its"}, {Rule: "test-instruction", Span: "body"}},
	}}}
}

// A release that sends more leaves each past item's hand-over as it was,
// because no write touched the item. send --changed hands such an item over
// again at its next revision, with the kind that each finding's rule
// suggests and the scan's rules, and a run again queues none.
func TestSendChangedHandsOverAgainAnItemThatAnOlderReleaseHandedOver(t *testing.T) {
	p := newGatedPipeline(t, exampleSetWith(t, sideDefaults))
	library := newStandInLibrary(t, p.provider)
	key := "reddit/t3_bb3"
	p.landExports(t, map[string][]byte{"first": redditExport(redditSave("t3_bb3", "golang"))})
	p.parse(t, extract.Builtin())
	if out, err := runCLI(t, "review", "drop", key, "--cause", "subreddit", "--config", p.config); err != nil {
		t.Fatalf("review drop printed %q, %v", out, err)
	}
	p.run(t, foundACommandAndAThreat{p.worker})
	sender := p.handOverSender(t, library)
	if ran := p.run(t, sender); ran != 1 {
		t.Fatalf("the worker ran %d hand-overs after the drop, want 1", ran)
	}
	held, _ := library.held(key)
	if held.RulesVersion != "rules-1" || len(held.Findings) != 2 || held.Findings[0].Suggests != "command" || held.Findings[1].Suggests != "" {
		t.Fatalf("the library holds the scan of %s as %s, want rules-1 with a command suggested and a threat", key, jsonOf(held))
	}

	if _, err := p.st.Reader().Exec(t.Context(), `UPDATE hand_overs SET digest = 'what-an-older-release-sent' WHERE item_key = $1`, key); err != nil {
		t.Fatal(err)
	}
	sent := func() handover.SendAnswer {
		t.Helper()
		out, err := runCLI(t, "hand-over", "send", "--changed", "--json", "--config", p.config)
		var answer handover.SendAnswer
		if err != nil || json.Unmarshal([]byte(out), &answer) != nil {
			t.Fatalf("hand-over send --changed printed %q, %v", out, err)
		}
		return answer
	}
	if answer := sent(); !slices.Equal(answer.Keys, []string{key}) {
		t.Fatalf("send --changed queued %q, want the item whose hand-over moved", answer.Keys)
	}
	if ran := p.run(t, sender); ran != 1 {
		t.Fatalf("the worker ran %d hand-overs after send --changed, want 1", ran)
	}
	if again, _ := library.held(key); again.Revision != held.Revision+1 {
		t.Errorf("after send --changed the library holds %s at revision %d, want %d", key, again.Revision, held.Revision+1)
	}
	if answer := sent(); answer.Queued != 0 {
		t.Errorf("a second send --changed queued %q, want none", answer.Keys)
	}
}

// fetch-text pushes a held link again with its line's title where its item
// holds none, as for a page whose parse was refused. The item takes the
// title, and no parse runs again. A later push's title is not taken, because
// the item holds one.
func TestFetchTextFillsTheTitleOfAHeldItemThatHoldsNone(t *testing.T) {
	pages := newStandInPages(t, []int{6}, nil)
	p, extractors := newFreshRSSPipeline(t)
	parse := extractors.Handlers(p.worker, publicweb.NewReader(&http.Client{Timeout: 10 * time.Second, Transport: standInPagesAlone(pages)}), quiet)
	link := pages.URL + "/post/6"
	key, err := itemkey.FromURL(link)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "links.tsv")
	fetch := func(t *testing.T, line string) fetchedText {
		t.Helper()
		if err := os.WriteFile(file, []byte(line+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		out, err := runCLI(t, "hand-over", "fetch-text", "--from", file, "--wait", "0", "--json", "--config", p.config)
		if err != nil {
			t.Fatal(err)
		}
		var got fetchedText
		if err := json.Unmarshal([]byte(out), &got); err != nil {
			t.Fatalf("fetch-text printed %q: %v", out, err)
		}
		return got
	}
	title := func(t *testing.T) string {
		t.Helper()
		return text(p.item(t, key).Item.Title)
	}

	if got := fetch(t, link); !got.Landed || got.TitleFilled {
		t.Fatalf("fetch-text of a new link with no title printed %s, want it landed with no title filled", jsonOf(got))
	}
	if ran := p.run(t, parse...); ran != 1 || title(t) != "" {
		t.Fatalf("%d parses ran and the item holds title %q, want one parse refused with 403 that left no title", ran, title(t))
	}
	if got := fetch(t, link+"\tThe person's title"); got.Landed || !got.TitleFilled {
		t.Errorf("fetch-text of the held link with a title printed %s, want its title filled", jsonOf(got))
	}
	if title(t) != "The person's title" {
		t.Errorf("the held item holds title %q, want the line's", title(t))
	}
	if ran := p.run(t, parse...); ran != 0 {
		t.Errorf("%d parses ran after the title's push, want none", ran)
	}
	if _, err := pushOne(t.Context(), p.config, "", server.PushRequest{Connector: "cli-push", URL: link, Title: "Another title"}, ""); err != nil ||
		title(t) != "The person's title" {
		t.Errorf("a push with another title answered %v and left %q, want the item's own title kept", err, title(t))
	}
}
