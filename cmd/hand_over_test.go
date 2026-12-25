package cmd

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/datapointchris/goapiauth/authtest"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/handover"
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
	Outcome      string             `json:"outcome"`
	OutcomeCause string             `json:"outcome_cause"`
	Lists        []string           `json:"lists"`
	Original     *handover.Original `json:"original"`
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
