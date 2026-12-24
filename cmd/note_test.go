package cmd

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/datapointchris/goapiauth/authtest"
	"github.com/datapointchris/slate/client/slatefake"

	"github.com/datapointchris/ingestion/accuracy"
	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/lens"
	"github.com/datapointchris/ingestion/lens/slatestandin"
	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/note"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/views/review"
	"github.com/datapointchris/ingestion/worker"
)

// slateClient is the service client that a worker reads the stand-in slate
// as, with slateSecret.
const (
	slateClient = "slate-svc-ingestion"
	slateSecret = "slate-secret"
)

// standInSlate answers slate's focus and active initiatives as
// slatestandin.Answers holds them, through slate's generated fake, to a
// caller whose token carries lens.SlateScopes, and records each request it
// answered.
type standInSlate struct {
	*httptest.Server
	mu    sync.Mutex
	asked []string
}

func newStandInSlate(t *testing.T, provider *authtest.Provider) *standInSlate {
	t.Helper()
	provider.Register(slateClient, slateSecret, lens.SlateScopes...)
	verifier := provider.Verifier(t, "slate-cli-", "slate-svc-")
	fake, err := url.Parse(slatefake.Serve(t, slatestandin.Answers{}).URL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(fake)
	s := &standInSlate{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		caller, err := verifier.Verify(r.Context(), token)
		if !bearer || err != nil || slices.ContainsFunc(lens.SlateScopes, func(scope string) bool { return !slices.Contains(caller.Scopes, scope) }) {
			http.Error(w, `{"detail":"Unauthorized"}`, http.StatusUnauthorized)
			return
		}
		s.mu.Lock()
		s.asked = append(s.asked, r.URL.RequestURI())
		s.mu.Unlock()
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

// requests is each request the stand-in answered so far.
func (s *standInSlate) requests() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.asked)
}

// lensReaders is the context readers that a worker opens from a config whose
// [lens.fleet.context] names the slate reader at api, with the client's
// secret in the environment.
func (p *pipeline) lensReaders(t *testing.T, api string, log *slog.Logger) lens.Readers {
	t.Helper()
	t.Setenv(lensSecretEnv("fleet"), slateSecret)
	table := lensContextTable{serviceClient: serviceClient{API: api, ClientID: slateClient}, Reader: lens.Slate}
	return openLensReaders(t.Context(), fileConfig{Lens: map[string]lensTable{"fleet": {Context: table}}}, p.provider.URL, log)
}

// noteDrafter is the note stage's handler that a worker opens from models,
// with contexts as its lenses' context readers.
func (p *pipeline) noteDrafter(t *testing.T, models modelConfig, contexts lens.Readers) worker.Handler {
	t.Helper()
	drafter := p.modelHandlerOver(t, models, contexts, note.Capability)
	if drafter == nil {
		t.Fatal("the worker holds no note handler")
	}
	return drafter
}

// drafted is an answer holding to note/answer.schema.json, whose
// every field names topic.
func drafted(confidence float64, topic string) map[string]any {
	return map[string]any{
		"questions": []string{"What would the " + topic + " change?"}, "why_saved": "It bears on the " + topic + ".",
		"relation": "The " + topic + " relation.", "summary": "The " + topic + " summary.", "idea": "The " + topic + " idea.",
		"confidence": confidence,
	}
}

// draftedInput is the model read's input that quotes its note as a model's
// draft, and currentWork is the focus that the stand-in slate answers.
const (
	draftedInput = `"drafted":true`
	currentWork  = "Focus until 2030-04-12: Mostly the rocket garden's irrigation controller for six weeks."
)

// promptOfRun is the JSON of the inputs of the dispatch whose id is id.
func (d *standInDispatch) promptOfRun(id string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if run, ok := d.dispatches[id]; ok {
		return run.prompt
	}
	return ""
}

// A rule places two saves on the fleet side and a person places a third, each
// with no note. A model drafts each one's note under the fleet lens's kind,
// from its opening beside the owner's current work that the stand-in slate
// answers. The rule's draft at or above the note floor becomes the read's
// note: the model read quotes its questions under their own heading, beside
// the same current work, which slate answered once for the batch. The rule's
// draft below the floor waits in review as note-unclear, showing its summary,
// relation and idea in the review list and the review tab. Placing it with no
// note takes the draft, and placing it with one answers that note in the
// draft's place. The person's save is read from its draft at once, though the
// draft is below the floor, and never returns to review. Its worker opens no
// context reader, so it drafts without the current work. No draft reaches a
// decision's note, and gates agreement counts each draft by its confidence as
// applied or rewritten.
func TestOnlyARulesUnclearDraftWaitsOnAPersonAndAPersonsPlacementIsReadAtOnce(t *testing.T) {
	set := lifeSet(t, withLife)
	rules := filepath.Join(set, connectors.RoutingRulesFile)
	declared, err := os.ReadFile(rules)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(rules, append(declared, "  - name: build-subreddits\n    match:\n      connector: reddit-exports\n"+
		"      field: subreddit\n      values: [golang]\n    destination: work-inbox\n"...), 0o600); err != nil {
		t.Fatal(err)
	}
	p := newGatedPipeline(t, set)
	stand := newStandInDispatch(t, p.provider)
	stand.note = func(prompt string) map[string]any {
		switch {
		case strings.Contains(prompt, "/comments/bb2/"):
			return drafted(0.9, "valve")
		case strings.Contains(prompt, "/comments/cc3/"):
			return drafted(0.4, "ledger")
		}
		return drafted(0.5, "compost")
	}
	stand.read = func(string) map[string]any { return readAnswered("A post.", "") }
	life := newStandInLife(t, p.provider)
	slate := newStandInSlate(t, p.provider)
	p.landExports(t, map[string][]byte{"first": redditExport(
		redditSave("t3_aa1", "Cooking"), redditSave("t3_bb2", "golang"), redditSave("t3_cc3", "golang"), redditSave("t3_dd4", "selfhosted"),
	)})
	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)
	place := func(key string, flags ...string) {
		t.Helper()
		if _, err := runCLI(t, append([]string{"review", "place", key, "work-inbox", "--config", p.config}, flags...)...); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := runCLI(t, "connectors", "release", "reddit-exports", "--config", p.config); err != nil {
		t.Fatal(err)
	}

	models := stand.models(t)
	contexts := p.lensReaders(t, slate.URL, quiet)
	reader := p.modelRead(t, models, contexts)
	if ran := p.run(t, p.noteDrafter(t, models, contexts), reader, p.lifeDeliverer(t, life)); ran != 4 {
		t.Fatalf("the worker ran %d tasks, want two drafts, the confident one's model read and the ruled save's delivery", ran)
	}
	starts := stand.starts()
	drafts := slices.DeleteFunc(slices.Clone(starts), func(s dispatchStart) bool { return s.Agent != store.KindNotePrefix+"fleet" })
	if len(starts) != 3 || len(drafts) != 2 {
		t.Fatalf("the stand-in started %s, want two drafts of the fleet lens's kind and one model read", jsonOf(starts))
	}
	for _, d := range drafts {
		inputs := stand.prompt(d.Key)
		for _, want := range []string{currentWork, "Garden automation, 70% of the work", "102 The kitchen ledger imports each receipt", "Its body"} {
			if !strings.Contains(inputs, want) {
				t.Errorf("a draft's inputs lack %q", want)
			}
		}
	}
	if got := slate.requests(); !slices.Equal(got, []string{"/api/v1/focus", "/api/v1/initiatives?status=active"}) {
		t.Errorf("slate answered %q, want the focus and the active initiatives once for the batch", got)
	}

	// readOf is the item under key, its newest model read and that read's
	// prompt.
	readOf := func(key string) (server.ItemAnswer, server.OutputView, string) {
		t.Helper()
		shown := p.shown(t, key)
		i := slices.IndexFunc(shown.Outputs, func(o server.OutputView) bool { return o.Stage == store.StageModelRead })
		if i < 0 || shown.Outputs[i].DispatchID == nil {
			t.Fatalf("%s holds no dispatched model read: %s", key, jsonOf(shown.Outputs))
		}
		return shown, shown.Outputs[i], stand.promptOfRun(*shown.Outputs[i].DispatchID)
	}
	shown, read, prompt := readOf("reddit/t3_bb2")
	valve := draftedNote(t, shown)
	if !strings.Contains(prompt, draftedInput) || !strings.Contains(prompt, "What would the valve change?") || !strings.Contains(prompt, currentWork) {
		t.Errorf("the confident save's model read sends neither the draft, marked drafted, nor the owner's current work")
	}
	if read.State != store.OutputDone || text(read.NoteDigest) != text(store.NoteDigest(&valve)) || shown.Item.Phase != "read" {
		t.Errorf("the confident save's read is %s answering %s and the save is %s, want done answering the draft, and read",
			read.State, text(read.NoteDigest), shown.Item.Phase)
	}

	out, err := runCLI(t, "review", "list", "--json", "--config", p.config)
	if err != nil {
		t.Fatal(err)
	}
	holdsTo(t, []byte(out), "review-list.schema.json")
	var queue server.ReviewAnswer
	if err := json.Unmarshal([]byte(out), &queue); err != nil {
		t.Fatal(err)
	}
	var unclear note.Answer
	if len(queue.Items) != 1 || queue.Items[0].Key != "reddit/t3_cc3" || queue.Items[0].Reason != route.CauseNoteUnclear ||
		json.Unmarshal(queue.Items[0].NoteDraft, &unclear) != nil || unclear.Summary != "The ledger summary." ||
		unclear.Relation != "The ledger relation." || unclear.Idea != "The ledger idea." {
		t.Fatalf("review lists %s, want the unsure save as note-unclear with its draft's summary, relation and idea", jsonOf(queue.Items))
	}
	tab, err := runCLI(t, "tui", "--view", "review", "--json", "--config", p.config)
	if err != nil {
		t.Fatal(err)
	}
	holdsTo(t, []byte(tab), "tui-review.schema.json")
	var snap review.Snapshot
	if err := json.Unmarshal([]byte(tab), &snap); err != nil || len(snap.Items) != 1 || snap.Items[0].Item.Reason != route.CauseNoteUnclear {
		t.Errorf("the review tab lists %s, want the unsure save as note-unclear", jsonOf(snap.Items))
	}
	t.Setenv("COLUMNS", "200")
	t.Setenv("LINES", "80")
	frame, err := runCLI(t, "tui", "--once", "--config", p.config)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"The ledger summary.", "The ledger relation.", "The ledger idea.", "What would the ledger change?"} {
		if !strings.Contains(frame, want) {
			t.Errorf("the review tab's frame lacks %q", want)
		}
	}

	place("reddit/t3_cc3")
	if ran := p.run(t, reader); ran != 1 {
		t.Fatalf("placing the unclear save with no note ran %d tasks, want its model read of the draft", ran)
	}
	shown, read, prompt = readOf("reddit/t3_cc3")
	ledger := draftedNote(t, shown)
	if !strings.Contains(prompt, draftedInput) || !strings.Contains(prompt, "What would the ledger change?") ||
		text(read.NoteDigest) != text(store.NoteDigest(&ledger)) {
		t.Errorf("placing the unclear save with no note did not read its draft")
	}
	own := "how would each receipt land as a row?"
	place("reddit/t3_cc3", "--note", own)
	if ran := p.run(t, reader); ran != 1 {
		t.Fatalf("placing the unsure save with a note ran %d tasks, want its model read", ran)
	}
	_, read, prompt = readOf("reddit/t3_cc3")
	if !strings.Contains(prompt, own) || strings.Contains(prompt, draftedInput) || strings.Contains(prompt, "ledger change") {
		t.Errorf("the unsure save's model read does not answer the person's note in the draft's place")
	}
	if text(read.NoteDigest) != text(store.NoteDigest(&own)) {
		t.Errorf("the unsure save's read answers %s, want the person's note", text(read.NoteDigest))
	}

	place("reddit/t3_dd4")
	if ran := p.run(t, p.noteDrafter(t, models, nil), reader); ran != 2 {
		t.Fatalf("the person's save ran %d tasks, want its draft below the floor and the model read of it", ran)
	}
	starts = stand.starts()
	drafting := starts[len(starts)-2]
	if drafting.Agent != store.KindNotePrefix+"fleet" || strings.Contains(stand.prompt(drafting.Key), currentWork) {
		t.Errorf("the draft with no context reader carries the owner's current work")
	}
	shown, read, prompt = readOf("reddit/t3_dd4")
	compost := draftedNote(t, shown)
	if shown.Item.Phase != "read" || !strings.Contains(prompt, draftedInput) || !strings.Contains(prompt, "What would the compost change?") ||
		text(read.NoteDigest) != text(store.NoteDigest(&compost)) {
		t.Errorf("the person's save is %s, want read from its draft below the floor", shown.Item.Phase)
	}

	if n := p.count(t, `SELECT count(*) FROM decisions WHERE note IS NOT NULL AND note != ?`, own); n != 0 {
		t.Errorf("%d decisions carry a note other than the person's, want no draft in any decision", n)
	}
	out, err = runCLI(t, "gates", "agreement", "--json", "--config", p.config)
	if err != nil {
		t.Fatal(err)
	}
	holdsTo(t, []byte(out), "gate-agreement.schema.json")
	var report accuracy.Report
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	n := report.Note
	if o := n.Overall; n.Floor != route.DefaultNoteFloor || o.Drafts != 3 || o.Kept != 0 || o.Applied != 2 || o.Rewritten != 1 || o.Waiting != 0 ||
		len(n.ByConfidence) != 3 || n.ByConfidence[0].From != 0.4 || n.ByConfidence[0].To != 0.5 || n.ByConfidence[0].Rewritten != 1 {
		t.Errorf("the note band is %s, want three drafts in three bands at the default floor: two applied and the lowest rewritten", jsonOf(n))
	}
}

// A person places a fleet save with no note, the draft's run fails, and the
// person then places the save with a note. The failed draft fails the save
// while its read waits on the draft. The person's note leaves nothing waiting
// on it, so the read answers that note and the save reads as read.
func TestAFailedDraftFailsAFleetSaveOnlyWhileItsReadWaitsOnTheDraft(t *testing.T) {
	p := newGatedPipeline(t, lifeSet(t, withLife))
	stand := newStandInDispatch(t, p.provider)
	stand.fail = modelport.FailureClaudeFailed
	stand.read = func(string) map[string]any { return readAnswered("A post.", "") }
	p.landExports(t, map[string][]byte{"first": redditExport(redditSave("t3_bb2", "golang"))})
	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)
	place := func(flags ...string) {
		t.Helper()
		if _, err := runCLI(t, append([]string{"review", "place", "reddit/t3_bb2", "work-inbox", "--config", p.config}, flags...)...); err != nil {
			t.Fatal(err)
		}
	}
	place()
	if _, err := runCLI(t, "connectors", "release", "reddit-exports", "--config", p.config); err != nil {
		t.Fatal(err)
	}
	models := stand.models(t)
	drafter, reader := p.noteDrafter(t, models, nil), p.modelRead(t, models, nil)
	if ran := p.run(t, drafter, reader); ran != 1 || p.shown(t, "reddit/t3_bb2").Item.Phase != "failed" {
		t.Fatalf("the worker ran %d tasks and the save is %s, want the failed draft alone, and failed", ran, p.shown(t, "reddit/t3_bb2").Item.Phase)
	}
	place("--note", "what would this change in the build?")
	if ran := p.run(t, drafter, reader); ran != 1 {
		t.Fatalf("placing the save with a note ran %d tasks, want its model read", ran)
	}
	if shown := p.shown(t, "reddit/t3_bb2"); shown.Item.Phase != "read" {
		t.Errorf("after its read answered the person's note the save is %s, want read", shown.Item.Phase)
	}
}

// A person can place a save for a model read before any parse of it is done.
// The draft quotes the parse, so it is queued only once a parse is done. A
// save whose parse fails is never drafted, and reads failed with its parse's
// failure, so a person sees why its read cannot run.
func TestASaveThatAPersonPlacesBeforeItsParseIsDraftedOnlyOnceAParseIsDone(t *testing.T) {
	p := newGatedPipeline(t, lifeSet(t, withLife))
	stand := newStandInDispatch(t, p.provider)
	stand.note = func(string) map[string]any { return drafted(0.9, "valve") }
	stand.read = func(string) map[string]any { return readAnswered("A post.", "") }
	p.landExports(t, map[string][]byte{"first": redditExport(redditSave("t3_bb2", "golang"), redditSave("t3_cc3", "golang"))})
	for _, key := range []string{"reddit/t3_bb2", "reddit/t3_cc3"} {
		if _, err := runCLI(t, "review", "place", key, "work-inbox", "--config", p.config); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := runCLI(t, "connectors", "release", "reddit-exports", "--config", p.config); err != nil {
		t.Fatal(err)
	}
	drafts := func(key string) int {
		t.Helper()
		return p.count(t, `SELECT count(*) FROM tasks WHERE item_key = ? AND stage = ? AND state = ?`, key, store.StageNote, store.TaskQueued)
	}
	if n := drafts("reddit/t3_bb2") + drafts("reddit/t3_cc3"); n != 0 {
		t.Fatalf("placing two saves before their parse queued %d drafts, want none", n)
	}

	parse := extract.Capability(extract.ThreadText)
	for range store.LapsedClaimsFail + 1 {
		if _, err := p.worker.Claim(t.Context(), server.ClaimRequest{
			WorkerID: "dies", Capabilities: []string{parse}, Version: "test", Max: 1, LeaseSeconds: 60,
		}); err != nil {
			t.Fatal(err)
		}
		p.advance(2 * time.Minute)
	}
	var failed string
	if err := p.st.Reader().QueryRowContext(t.Context(), `SELECT item_key FROM tasks WHERE capability = ? AND state = ?`, parse, store.TaskFailed).
		Scan(&failed); err != nil {
		t.Fatalf("no parse failed after its leases lapsed: %v", err)
	}
	parsed := map[string]string{"reddit/t3_bb2": "reddit/t3_cc3", "reddit/t3_cc3": "reddit/t3_bb2"}[failed]
	if ran := p.parse(t, extract.Builtin()); ran != 1 {
		t.Fatalf("%d parses ran, want the one whose leases did not lapse", ran)
	}
	if n := drafts(parsed); n != 1 {
		t.Errorf("the save's done parse queued %d drafts, want 1", n)
	}
	if n := drafts(failed); n != 0 {
		t.Errorf("the save whose parse failed holds %d queued drafts, want none", n)
	}
	shown := p.shown(t, failed)
	i := slices.IndexFunc(shown.Progress, func(s store.StageProgress) bool { return s.Stage == store.StageParse })
	if shown.Item.Phase != store.PhaseFailed || i < 0 || shown.Progress[i].State != store.ProgressFailed {
		t.Errorf("the save whose parse failed is %s with progress %s, want failed at its parse", shown.Item.Phase, jsonOf(shown.Progress))
	}

	models := stand.models(t)
	if ran := p.run(t, p.noteDrafter(t, models, nil), p.modelRead(t, models, nil)); ran != 2 {
		t.Fatalf("the worker ran %d tasks, want the parsed save's draft and its model read", ran)
	}
	if phase := p.shown(t, parsed).Item.Phase; phase != store.PhaseRead {
		t.Errorf("the parsed save is %s after its draft and model read, want read", phase)
	}
}

// draftedNote is the note that the item's newest done draft reads as.
func draftedNote(t *testing.T, shown server.ItemAnswer) string {
	t.Helper()
	i := slices.IndexFunc(shown.Outputs, func(o server.OutputView) bool { return o.Stage == store.StageNote && o.State == store.OutputDone })
	if i < 0 {
		t.Fatalf("%s holds no done draft: %s", shown.Item.Key, jsonOf(shown.Outputs))
	}
	d, err := route.DraftOf(store.Output{StageRun: store.StageRun{Answer: shown.Outputs[i].Answer}})
	if err != nil {
		t.Fatal(err)
	}
	return d.Note()
}
