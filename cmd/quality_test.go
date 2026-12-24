package cmd

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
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
	"github.com/datapointchris/goclikit"

	"github.com/datapointchris/ingestion/chapterdescriptions"
	"github.com/datapointchris/ingestion/comments"
	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/contents"
	"github.com/datapointchris/ingestion/critique"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/kindsrefresh"
	"github.com/datapointchris/ingestion/lens"
	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/modelread"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/note"
	"github.com/datapointchris/ingestion/promptproposal"
	"github.com/datapointchris/ingestion/qualitygate"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/scanjudge"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/topics"
	"github.com/datapointchris/ingestion/worker"
)

// dispatchClient is the service client that a worker dispatches to the
// stand-in dispatch service as, with dispatchSecret.
const (
	dispatchClient = "dispatch-svc-ingestion"
	dispatchSecret = "dispatch-secret"
)

// standInDispatch answers a dispatch service's three routes as its published
// shapes state them. POST /api/v1/dispatches/ starts one dispatch under each
// Idempotency-Key and answers the same dispatch to the key again. GET
// /api/v1/dispatches/{id}/ reads it, and GET /api/v1/outside-text-answers/{id}
// answers its run once it finished. While hold is set, every dispatch waits
// with hold as its note. Once hold clears, a read finishes it. GET
// /api/v1/agents/kinds/{kind}/template answers each template of kinds. A
// dispatch names one of those kinds and sends its inputs, which the stand-in
// checks against the kind's declared inputs as fleet does, and its answer
// carries the template's version. A model read's kind is answered by read, a
// prompt proposal's draft by draft, a note's draft by note, the comments
// stage's by comments, a critique's by critique, the scan judge's by judge,
// and any other by answer. Each answers the JSON of the run's inputs.
type standInDispatch struct {
	*httptest.Server
	mu sync.Mutex
	// hold is the waiting note of every unfinished dispatch, and "" to answer.
	hold string
	// fail is the failure code that the next run to finish ends with.
	fail string
	// answer is the structured output of a run on prompt, the JSON of its
	// inputs, read that of a model read's run, draft that of a prompt
	// proposal's draft, note that of a note's draft, and comments that of a
	// read of a video's comments.
	answer   func(prompt string) map[string]any
	read     func(prompt string) map[string]any
	draft    func(prompt string) map[string]any
	note     func(prompt string) map[string]any
	comments func(prompt string) map[string]any
	critique func(prompt string) map[string]any
	judge    func(prompt string) map[string]any
	// kinds are the templates that the stand-in holds, by kind. A dispatch
	// of a kind outside it is refused. rowModel, where set, is the model that
	// every kind's library row names, as after a change to the row.
	kinds    map[string]modelport.KindTemplate
	rowModel string
	// kindsDown answers each read of a template 503, as a daemon that has
	// not read its library.
	kindsDown  bool
	dispatches map[string]*standInRun
	byKey      map[string]string
	started    []dispatchStart
	reads      int
}

// standInRun is one dispatch and, once finished, its stored answer. Its prompt
// is the JSON of the inputs that it sent.
type standInRun struct {
	id, prompt, model, effort string
	// kind and version are the kind that the run dispatched and its
	// template's version.
	kind, version string
	finished      time.Time
	answer        map[string]any
}

// dispatchStart is what one new dispatch asked for. Agent is the kind that it
// named.
type dispatchStart struct {
	Key, Agent, Model, Effort string
}

func newStandInDispatch(t *testing.T, provider *authtest.Provider) *standInDispatch {
	t.Helper()
	provider.Register(dispatchClient, dispatchSecret, modelport.QueueScopes...)
	verifier := provider.Verifier(t, "dispatch-cli-", "dispatch-svc-")
	d := &standInDispatch{dispatches: map[string]*standInRun{}, byKey: map[string]string{}, judge: judgeEach(nil), kinds: standInKinds()}
	authorized := func(w http.ResponseWriter, r *http.Request) bool {
		token, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		caller, err := verifier.Verify(r.Context(), token)
		if !bearer || err != nil || slices.ContainsFunc(modelport.QueueScopes, func(s string) bool { return !slices.Contains(caller.Scopes, s) }) {
			writeDispatch(w, http.StatusUnauthorized, map[string]string{"error": "Unauthorized", "message": "no token", "code": "unauthorized"})
			return false
		}
		return true
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/dispatches/{$}", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		key := r.Header.Get("Idempotency-Key")
		var body struct {
			Agent  string         `json:"agent"`
			Inputs map[string]any `json:"inputs"`
			Model  string         `json:"model"`
			Effort string         `json:"effort"`
		}
		if key == "" || json.NewDecoder(r.Body).Decode(&body) != nil {
			writeDispatch(w, http.StatusBadRequest, map[string]string{"error": "Bad Request", "message": "a dispatch names its key and inputs", "code": "invalid_body"})
			return
		}
		d.mu.Lock()
		defer d.mu.Unlock()
		// A key names its dispatch only while the dispatch's run is unfinished,
		// so a call sent again after that starts another run.
		if id, ok := d.byKey[key]; ok {
			held := d.dispatches[id]
			d.settle(held)
			if held.finished.IsZero() {
				writeDispatch(w, http.StatusAccepted, d.view(held))
				return
			}
		}
		template, ok := d.kinds[body.Agent]
		if !ok {
			writeDispatch(w, http.StatusBadRequest, map[string]string{"error": "Bad Request", "message": "a dispatch names a kind the service holds", "code": "invalid_body"})
			return
		}
		if err := kindCopyOf(body.Agent).CheckInputs(body.Inputs); err != nil {
			writeDispatch(w, http.StatusBadRequest, map[string]string{"error": "Bad Request", "message": err.Error(), "code": "invalid_body"})
			return
		}
		quoted, _ := json.Marshal(body.Inputs)
		run := &standInRun{
			id: fmt.Sprintf("dispatch-%d", len(d.dispatches)+1), prompt: string(quoted), kind: body.Agent, version: template.PromptVersion,
			model: cmp.Or(body.Model, d.rowModel, standInRowModel(body.Agent)), effort: cmp.Or(body.Effort, standInRowEffort(body.Agent)),
		}
		d.dispatches[run.id], d.byKey[key] = run, run.id
		d.started = append(d.started, dispatchStart{Key: key, Agent: body.Agent, Model: body.Model, Effort: body.Effort})
		d.settle(run)
		writeDispatch(w, http.StatusAccepted, d.view(run))
	})
	mux.HandleFunc("GET /api/v1/dispatches/{id}/{$}", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		d.mu.Lock()
		defer d.mu.Unlock()
		d.reads++
		run, ok := d.dispatches[r.PathValue("id")]
		if !ok {
			writeDispatch(w, http.StatusNotFound, map[string]string{"error": "Not Found", "message": "no dispatch", "code": "dispatch_not_found"})
			return
		}
		d.settle(run)
		writeDispatch(w, http.StatusOK, d.view(run))
	})
	mux.HandleFunc("GET /api/v1/outside-text-answers/{id}", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		d.mu.Lock()
		defer d.mu.Unlock()
		run, ok := d.dispatches[r.PathValue("id")]
		if !ok || run.answer == nil {
			writeDispatch(w, http.StatusNotFound, map[string]string{"error": "Not Found", "message": "no answer", "code": "answer_not_found"})
			return
		}
		writeDispatch(w, http.StatusOK, run.answer)
	})
	mux.HandleFunc("GET /api/v1/agents/kinds/{kind}/template", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		d.mu.Lock()
		defer d.mu.Unlock()
		template, ok := d.kinds[r.PathValue("kind")]
		if d.kindsDown {
			writeDispatch(w, http.StatusServiceUnavailable, map[string]string{"error": "Service Unavailable", "message": "the library is not read yet", "code": "library_unread"})
			return
		}
		if !ok {
			writeDispatch(w, http.StatusNotFound, map[string]string{"error": "Not Found", "message": "no kind " + r.PathValue("kind"), "code": "kind_not_found"})
			return
		}
		writeDispatch(w, http.StatusOK, template)
	})
	d.Server = httptest.NewServer(mux)
	t.Cleanup(d.Close)
	return d
}

// settle finishes run where no hold stands, with its answer or the failure
// that fail names. The caller holds mu.
func (d *standInDispatch) settle(run *standInRun) {
	if !run.finished.IsZero() || d.hold != "" {
		return
	}
	run.finished = time.Now().UTC()
	run.answer = map[string]any{
		"run": "run-" + strings.TrimPrefix(run.id, "dispatch-"), "model": run.model, "effort": run.effort,
		"tokens": map[string]int{"input": 12, "cache_write": 3400, "cache_read": 0, "output": 180},
	}
	run.answer["prompt_version"] = run.version
	if d.fail != "" {
		run.answer["state"], run.answer["failure"], run.answer["failure_detail"] = modelport.Failed, d.fail, "claude exited 1"
		d.fail = ""
		return
	}
	answer := d.answer
	switch {
	case strings.HasPrefix(run.kind, store.KindCritiquePrefix):
		answer = d.critique
	case strings.HasPrefix(run.kind, store.KindModelReadPrefix):
		answer = d.read
	case run.kind == store.KindPromptProposal:
		answer = d.draft
	case strings.HasPrefix(run.kind, store.KindNotePrefix):
		answer = d.note
	case run.kind == store.KindComments:
		answer = d.comments
	case run.kind == store.KindScanJudge:
		answer = d.judge
	}
	run.answer["state"], run.answer["structured_output"] = modelport.Succeeded, answer(run.prompt)
}

// prompt is the JSON of the inputs of the dispatch that started under key.
func (d *standInDispatch) prompt(key string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if run, ok := d.dispatches[d.byKey[key]]; ok {
		return run.prompt
	}
	return ""
}

// view is run as the service answers a dispatch.
func (d *standInDispatch) view(run *standInRun) map[string]any {
	v := map[string]any{"id": run.id, "finished": run.finished, "dropped": []string{}}
	if run.finished.IsZero() {
		v["waiting"] = d.hold
	}
	return v
}

// set changes the stand-in under its lock.
func (d *standInDispatch) set(change func(d *standInDispatch)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	change(d)
}

// starts is every new dispatch so far.
func (d *standInDispatch) starts() []dispatchStart {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.started)
}

// readCount is how many times a dispatch was read.
func (d *standInDispatch) readCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.reads
}

func writeDispatch(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// models is a [model] table that dispatches to d.
func (d *standInDispatch) models(t *testing.T) modelConfig {
	t.Helper()
	t.Setenv(modelSecretEnv, dispatchSecret)
	var cfg modelConfig
	cfg.Adapter = modelport.AdapterQueue
	cfg.Queue.API, cfg.Queue.ClientID = d.URL, dispatchClient
	return cfg
}

// standInKinds are the templates of every kind that a model stage dispatches,
// at the library commits whose versions the store counts as the embedded
// prompts', each critique definition allowing every heading that its schema
// lists.
func standInKinds() map[string]modelport.KindTemplate {
	kinds := map[string]modelport.KindTemplate{
		store.KindQualityJudge: {
			Kind: store.KindQualityJudge, Row: store.KindQualityJudge, Source: "agent-prompts/ingestion-quality-judge/prompt.md",
			PromptVersion: qualitygate.JudgeBaseline, Inputs: qualitygate.Kind.Inputs, LibraryCommit: "09c93bc",
		},
	}
	for _, k := range []struct {
		kind, dir, baseline string
		copy                modelstage.KindCopy
	}{
		{store.KindScanJudge, "ingestion-scan-findings-judge", scanjudge.Baseline, scanjudge.Kind},
		{store.KindTopics, "ingestion-memo-split", topics.Baseline, topics.Kind},
		{store.KindContents, "ingestion-contents-pages-read", contents.Baseline, contents.Kind},
		{store.KindComments, "ingestion-comments-summarize", comments.Baseline, comments.Kind},
		{store.KindChapterDescriptions, "ingestion-chapters-describe", chapterdescriptions.Baseline, chapterdescriptions.Kind},
		{store.KindPromptProposal, "ingestion-quality-prompt-draft", promptproposal.Baseline, promptproposal.Kind},
	} {
		kinds[k.kind] = modelport.KindTemplate{
			Kind: k.kind, Row: k.kind, Source: "agent-prompts/" + k.dir + "/prompt.md", PromptVersion: k.baseline, Inputs: k.copy.Inputs, LibraryCommit: "1774607",
		}
	}
	for _, l := range []struct {
		row, dir string
		kinds    []store.LibraryKind
		copy     modelstage.KindCopy
	}{
		{"ingestion.note.draft", "note-draft-lens-definitions", note.Kinds, note.Kind},
		{"ingestion.suggestion.write", "suggestion-write-lens-definitions", modelread.Kinds, modelread.Kind},
	} {
		for _, k := range l.kinds {
			kinds[k.Name] = modelport.KindTemplate{
				Kind: k.Name, Row: l.row, Definition: k.Lens, Source: l.dir + "/" + k.Lens + "/prompt.md", PromptVersion: k.Baseline,
				Inputs: l.copy.Inputs, LibraryCommit: "1774607",
			}
		}
	}
	var schema struct {
		Properties struct {
			Sections struct {
				Items struct {
					Properties struct {
						Heading struct {
							Enum []string `json:"enum"`
						} `json:"heading"`
					} `json:"properties"`
				} `json:"items"`
			} `json:"sections"`
		} `json:"properties"`
	}
	_ = json.Unmarshal(critique.Kind.Schema, &schema)
	for kind, version := range critique.Baselines {
		definition := critique.DefinitionOf(kind)
		kinds[kind] = modelport.KindTemplate{
			Kind: kind, Row: "ingestion.item.critique", Definition: definition, Source: "critique-definitions/" + definition + "/prompt.md",
			PromptVersion: version, Inputs: critique.Kind.Inputs, Sections: schema.Properties.Sections.Items.Properties.Heading.Enum, LibraryCommit: "09c93bc",
		}
	}
	return kinds
}

// kindCopyOf is ingestion's copy of kind's answer schema and inputs.
func kindCopyOf(kind string) modelstage.KindCopy {
	switch {
	case strings.HasPrefix(kind, store.KindCritiquePrefix):
		return critique.Kind
	case strings.HasPrefix(kind, store.KindNotePrefix):
		return note.Kind
	case strings.HasPrefix(kind, store.KindModelReadPrefix):
		return modelread.Kind
	}
	return map[string]modelstage.KindCopy{
		store.KindQualityJudge: qualitygate.Kind, store.KindScanJudge: scanjudge.Kind, store.KindTopics: topics.Kind, store.KindContents: contents.Kind, store.KindComments: comments.Kind,
		store.KindChapterDescriptions: chapterdescriptions.Kind, store.KindPromptProposal: promptproposal.Kind,
	}[kind]
}

// standInRowModel and standInRowEffort are what the library's row or
// definition of kind names.
func standInRowModel(kind string) string {
	switch {
	case strings.HasPrefix(kind, store.KindCritiquePrefix):
		return "claude-opus-5-5"
	case slices.Contains([]string{store.KindTopics, store.KindContents, store.KindPromptProposal}, kind):
		return "sonnet"
	}
	return "haiku"
}

func standInRowEffort(kind string) string {
	if strings.HasPrefix(kind, store.KindCritiquePrefix) {
		return "high"
	}
	return "medium"
}

// qualityGate is the quality handler that a worker opens from models, and nil
// where it opens none.
func (p *pipeline) qualityGate(t *testing.T, models modelConfig) worker.Handler {
	t.Helper()
	return p.modelHandler(t, models, qualitygate.Capability)
}

// scanJudge is the scan judge's handler that a worker opens from models.
func (p *pipeline) scanJudge(t *testing.T, models modelConfig) worker.Handler {
	t.Helper()
	return p.modelHandler(t, models, scanjudge.Capability)
}

// judgeEach answers each finding that a scan judge's inputs quote as subject
// matter, except one quoted in an item whose key holds a key of aimed, which
// it answers as aimed at the reader.
func judgeEach(aimed map[string]bool) func(prompt string) map[string]any {
	return func(prompt string) map[string]any {
		var inputs struct {
			Key      string `json:"key"`
			Findings []struct {
				ID string `json:"id"`
			} `json:"findings"`
		}
		_ = json.Unmarshal([]byte(prompt), &inputs)
		verdict := store.JudgedSubjectMatter
		for key := range aimed {
			if strings.Contains(inputs.Key, key) {
				verdict = store.JudgedAimedAtReader
			}
		}
		findings := []map[string]any{}
		for _, f := range inputs.Findings {
			findings = append(findings, map[string]any{"id": f.ID, "verdict": verdict, "reason": "The stand-in judged it."})
		}
		return map[string]any{"findings": findings}
	}
}

// modelHandler is the handler of capability that a worker opens from models,
// and nil where it opens none.
func (p *pipeline) modelHandler(t *testing.T, models modelConfig, capability string) worker.Handler {
	t.Helper()
	return p.modelHandlerOver(t, models, nil, capability)
}

// modelHandlerOver is modelHandler with contexts as its lenses' context
// readers.
func (p *pipeline) modelHandlerOver(t *testing.T, models modelConfig, contexts lens.Readers, capability string) worker.Handler {
	t.Helper()
	handlers := workerHandlers(p.worker, nil, openedSources{}, openModelPort(t.Context(), models, p.provider.URL, quiet), nil, contexts, quiet)
	if _, dispatchesKinds := store.KindStageOf(capability); dispatchesKinds {
		p.refreshKinds(t, handlers)
	}
	i := slices.IndexFunc(handlers, func(h worker.Handler) bool { return h.Capability() == capability })
	if i < 0 {
		return nil
	}
	return handlers[i]
}

// refreshKinds runs one kinds-refresh through handlers' handler of it, as
// serve queues one at start, so the store holds each kind's template before a
// stage dispatches it. It runs none where handlers hold no such handler.
func (p *pipeline) refreshKinds(t *testing.T, handlers []worker.Handler) {
	t.Helper()
	i := slices.IndexFunc(handlers, func(h worker.Handler) bool { return h.Capability() == store.StageKindsRefresh })
	if i < 0 {
		return
	}
	if _, _, err := kindsrefresh.Queue(t.Context(), p.st); err != nil {
		t.Fatal(err)
	}
	p.run(t, handlers[i])
}

// answerBy answers the save whose permalink holds each key of answers with
// its answer, and passes any other.
func answerBy(answers map[string]map[string]any) func(prompt string) map[string]any {
	return func(prompt string) map[string]any {
		for id, a := range answers {
			if strings.Contains(prompt, "/comments/"+id+"/") {
				return a
			}
		}
		return judged(qualitygate.AnswerPass, 0.9, connectors.SidePersonal, 0.9)
	}
}

// judged is an answer holding to the quality judge's answer schema.
func judged(verdict string, sure float64, side string, sideSure float64) map[string]any {
	return map[string]any{
		"genre": "exploratory", "domains": []string{"software"}, "themes": []string{"a theme"}, "quality": 7,
		"idea": "The " + verdict + " idea in one line.", "verdict": verdict, "verdict_confidence": sure,
		"reason": "The opening decided " + verdict + ".", "side": side, "side_confidence": sideSure, "fit": nil,
		"category": "technical",
	}
}

// A save that no rule names waits at the quality gate. A worker whose config
// names no model adapter claims no quality task and starts no call, and the
// save names the setting it lacks. A worker with the queue adapter sends one
// dispatch of the quality judge's kind per save, naming no model or effort of
// its own, the save its rule placed first included, whose placement stands and waits on nothing. The
// connector's first fill holds the rest until it is released, and shows the
// first run's tokens. The gate holds a good save's confident fleet guess in
// review, sends a confident junk one to review as gate-would-drop with its
// idea and reason, because its family has earned no trust, and sends an
// unsure one to review.
func TestTheQualityGateJudgesEverySaveAfterItsRule(t *testing.T) {
	p := newGatedPipeline(t, mustAbs(t, "../examples/declarations"))
	stand := newStandInDispatch(t, p.provider)
	stand.answer = answerBy(map[string]map[string]any{
		"bb2": judged(qualitygate.AnswerPass, 0.9, connectors.SideFleet, 0.95),
		"cc3": judged(qualitygate.AnswerDrop, 0.95, connectors.SidePersonal, 0.4),
		"dd4": judged(qualitygate.AnswerUnsure, 0.5, "unsure", 0.3),
	})
	p.landExports(t, map[string][]byte{"first": redditExport(redditSave("t3_aa1", "Cooking"), redditSave("t3_bb2", "golang"),
		redditSave("t3_cc3", "funny"), redditSave("t3_dd4", "misc"))})
	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)

	if gate := p.qualityGate(t, modelConfig{}); gate != nil {
		t.Fatal("a worker whose config names no [model] adapter opened a quality handler")
	}
	reasons := map[string]int{}
	for _, key := range []string{"reddit/t3_bb2", "reddit/t3_cc3", "reddit/t3_dd4"} {
		w := p.shown(t, key).Waiting
		if w == nil {
			t.Errorf("with no worker running the gate %s shows no waiting", key)
			continue
		}
		reasons[w.Reason]++
	}
	if !maps.Equal(reasons, map[string]int{server.WaitingFirstFill: 3}) {
		t.Errorf("the saves waiting at the gate show %v, want the 3 behind the ruled save held by the first fill", reasons)
	}
	if shown := p.shown(t, "reddit/t3_aa1"); shown.Waiting != nil || shown.Item.Phase == "waiting" {
		t.Errorf("the ruled save is %s and shows waiting %s, want its placement waiting on nothing", shown.Item.Phase, jsonOf(shown.Waiting))
	}

	gate := p.qualityGate(t, stand.models(t))
	if ran := p.run(t, gate); ran != 1 {
		t.Fatalf("under the first fill the gate ran %d tasks, want the first alone", ran)
	}
	out, err := runCLI(t, "connectors", "show", "reddit-exports", "--json", "--config", p.config)
	var shown server.ConnectorView
	if err != nil || json.Unmarshal([]byte(out), &shown) != nil || shown.FirstFill == nil {
		t.Fatalf("connectors show printed %q, %v", out, err)
	}
	if f := shown.FirstFill; f.State != store.FirstFillHeld || f.Held != 3 || f.Tokens[store.StageQuality].CacheWrite != 3400 {
		t.Errorf("the held first fill shows %s, want 3 held and the first run's tokens at quality", jsonOf(f))
	}
	if _, err := runCLI(t, "connectors", "release", "reddit-exports", "--config", p.config); err != nil {
		t.Fatal(err)
	}
	if ran := p.run(t, gate); ran != 3 {
		t.Fatalf("after the release the gate ran %d tasks, want the 3 it held", ran)
	}

	starts := stand.starts()
	if len(starts) != 4 || slices.ContainsFunc(starts, func(s dispatchStart) bool {
		return s.Agent != store.KindQualityJudge
	}) {
		t.Errorf("the stand-in started %s, want 4 dispatches of %s, one per save", jsonOf(starts), store.KindQualityJudge)
	}
	if d, side, _ := p.decisions(t, "reddit/t3_aa1"); side.DecidedBy != "rule:cooking-subreddits" ||
		!slices.ContainsFunc(d, func(v server.DecisionView) bool { return v.Gate == store.GateQuality }) {
		t.Errorf("the Cooking save holds %s, want its rule's placement beside the gate's answer", jsonOf(d))
	}
	if _, side, _ := p.decisions(t, "reddit/t3_bb2"); side.Verdict != route.VerdictReview || !strings.HasPrefix(side.DecidedBy, "model:") ||
		side.Cause != route.CauseBelowFloor {
		t.Errorf("the passed save's fleet guess is %s by %s for %s, want review by the model's run for %s", side.Verdict, side.DecidedBy, side.Cause, route.CauseBelowFloor)
	}
	if phase := p.phase(t, "reddit/t3_cc3"); phase != "review" {
		t.Errorf("the junk save's phase is %s, want review", phase)
	}
	if _, side, _ := p.decisions(t, "reddit/t3_cc3"); side.Verdict != route.VerdictReview || side.Cause != route.CauseGateWouldDrop {
		t.Errorf("the junk save is %s for %s, want review for %s", side.Verdict, side.Cause, route.CauseGateWouldDrop)
	}
	if a, err := qualitygate.DecodeAnswer(p.shown(t, "reddit/t3_cc3").QualityAnswer); err != nil ||
		a.Idea != "The drop idea in one line." || a.Reason != "The opening decided drop." {
		t.Errorf("the junk save's gate answer holds idea %q and reason %q, %v, want the gate's own", a.Idea, a.Reason, err)
	}
	want := map[string]int{store.ReasonQualityReview: 1, route.CauseBelowFloor: 1, route.CauseGateWouldDrop: 1}
	if c := p.gated(t); !maps.Equal(c.review, want) {
		t.Errorf("the review queue holds %v, want the unsure save, the fleet guess and the junk save", c.review)
	}
}

// With every dispatch held, a save that a rule places is still parsed,
// scanned, placed and delivered while its own dispatch waits, and the save
// that waits on the gate holds no worker slot. connectors list counts it
// waiting, and items show names the dispatch and the service's note. A rule
// that a later set adds places the held save, which is delivered while its
// dispatch still waits. Once the runs answer, each gate's answer stands beside
// its rule's placement.
func TestAHeldDispatchHoldsUpOnlyItsOwnSave(t *testing.T) {
	p := newGatedPipeline(t, lifeSet(t, withLife))
	stand := newStandInDispatch(t, p.provider)
	stand.answer = answerBy(nil)
	stand.hold = "the model budget holds new runs"
	life := newStandInLife(t, p.provider)
	p.landExports(t, map[string][]byte{"first": redditExport(redditSave("t3_aa1", "Cooking"), redditSave("t3_bb2", "golang"))})
	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)
	gate := p.qualityGate(t, stand.models(t))
	if ran := p.run(t, gate, p.lifeDeliverer(t, life)); ran != 2 {
		t.Fatalf("the worker ran %d tasks, want the ruled save's dispatch and its delivery", ran)
	}
	if articles, _ := life.counts(); articles != 1 {
		t.Errorf("the stand-in life holds %d articles, want the ruled save's", articles)
	}
	if _, err := runCLI(t, "connectors", "release", "reddit-exports", "--config", p.config); err != nil {
		t.Fatal(err)
	}
	if ran := p.run(t, gate); ran != 1 {
		t.Fatalf("after the release the worker ran %d tasks, want the other save's dispatch", ran)
	}
	shown := p.shown(t, "reddit/t3_bb2")
	if w := shown.Waiting; shown.Item.Phase != "waiting" || w == nil || w.Reason != server.WaitingDispatched ||
		!strings.Contains(w.Message, "the model budget holds new runs") {
		t.Errorf("the held save is %s and shows waiting %s, want waiting on its dispatch with the service's note", shown.Item.Phase, jsonOf(w))
	}
	out, err := runCLI(t, "connectors", "list", "--json", "--config", p.config)
	var listed server.ConnectorsAnswer
	if err != nil || json.Unmarshal([]byte(out), &listed) != nil {
		t.Fatalf("connectors list printed %q, %v", out, err)
	}
	if i := slices.IndexFunc(listed.Connectors, func(c server.ConnectorView) bool { return c.Name == "reddit-exports" }); i < 0 || listed.Connectors[i].Waiting != 1 {
		t.Errorf("connectors list shows %s, want reddit-exports with 1 waiting", out)
	}
	if s := stand.starts(); len(s) != 2 || slices.ContainsFunc(s, func(d dispatchStart) bool {
		return d.Agent != store.KindQualityJudge
	}) {
		t.Errorf("the stand-in started %s, want one dispatch of %s per save", jsonOf(s), store.KindQualityJudge)
	}

	// A rule that a later set adds places the held save, which stops waiting
	// at the gate and is delivered while its dispatch waits.
	ruled := lifeSet(t, withLife)
	rules, err := os.ReadFile(filepath.Join(ruled, connectors.RoutingRulesFile))
	if err != nil {
		t.Fatal(err)
	}
	rules = append(rules, "  - name: golang-is-personal\n    match:\n      connector: reddit-exports\n      field: subreddit\n"+
		"      values: [golang]\n    destination: life-articles\n"...)
	if err := os.WriteFile(filepath.Join(ruled, connectors.RoutingRulesFile), rules, 0o600); err != nil {
		t.Fatal(err)
	}
	set, err := connectors.Read(ruled, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := connectors.Apply(t.Context(), p.st, set, "test-ruled", new("test"), "person:test", nil, route.AfterApply(quiet)); err != nil {
		t.Fatal(err)
	}
	p.run(t, p.lifeDeliverer(t, life))
	if shown := p.shown(t, "reddit/t3_bb2"); shown.Item.Phase != "delivered" || shown.Waiting != nil {
		t.Errorf("once a rule placed the held save it is %s and shows waiting %s, want delivered", shown.Item.Phase, jsonOf(shown.Waiting))
	}

	stand.set(func(d *standInDispatch) { d.hold = "" })
	p.advance(time.Minute)
	if ran := p.run(t, gate); ran != 2 {
		t.Fatalf("once the runs answered the worker ran %d tasks, want both saves' dispatches followed", ran)
	}
	for _, key := range []string{"reddit/t3_aa1", "reddit/t3_bb2"} {
		d, side, _ := p.decisions(t, key)
		if !strings.HasPrefix(side.DecidedBy, "rule:") || p.phase(t, key) != "delivered" ||
			!slices.ContainsFunc(d, func(v server.DecisionView) bool { return v.Gate == store.GateQuality }) {
			t.Errorf("after the gate answered %s it holds %s, want its rule's placement delivered beside the gate's answer", key, jsonOf(d))
		}
	}
}

// A dispatch is sent once under its key. A worker started again reads the run
// that the stored dispatch names, rather than sending another. `tasks retry`
// queues nothing new while that run waits, and once the run fails, it sends
// one new dispatch, whose answer places the save.
func TestAModelCallIsSentOnceAndAgainOnlyAfterItsRunFails(t *testing.T) {
	p := newGatedPipeline(t, lifeSet(t, withLife))
	stand := newStandInDispatch(t, p.provider)
	stand.answer = answerBy(nil)
	stand.hold = "queued behind other runs"
	key := "reddit/t3_bb2"
	p.landExports(t, map[string][]byte{"first": redditExport(redditSave("t3_bb2", "golang"))})
	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)
	models := stand.models(t)
	p.run(t, p.qualityGate(t, models))
	task := slices.IndexFunc(p.tasks(t), func(v server.TaskView) bool { return v.Stage == store.StageQuality })
	id := p.tasks(t)[task].ID

	if out, err := runCLI(t, "tasks", "retry", id, "--json", "--config", p.config); err != nil || !strings.Contains(out, `"state":"queued"`) {
		t.Errorf("tasks retry on a waiting task printed %q, %v, want it queued as it stands", out, err)
	} else {
		holdsTo(t, []byte(out), "task-retry.schema.json")
	}
	p.advance(time.Minute)
	if ran := p.run(t, p.qualityGate(t, models)); ran != 1 || len(stand.starts()) != 1 || stand.readCount() == 0 {
		t.Fatalf("a worker started again ran %d tasks and the stand-in saw %d dispatches and %d reads, want 1 task reading the first dispatch",
			ran, len(stand.starts()), stand.readCount())
	}

	stand.set(func(d *standInDispatch) { d.hold, d.fail = "", modelport.FailureClaudeFailed })
	p.advance(time.Minute)
	p.run(t, p.qualityGate(t, models))
	shown := p.shown(t, key)
	if i := slices.IndexFunc(shown.Outputs, func(o server.OutputView) bool { return o.Stage == store.StageQuality }); shown.Item.Phase != "failed" ||
		i < 0 || shown.Outputs[i].State != store.OutputFailed || !strings.HasPrefix(text(shown.Outputs[i].Error), modelport.FailureClaudeFailed) {
		t.Fatalf("after its run failed the save is %s with outputs %s, want failed with the run's failure", shown.Item.Phase, jsonOf(shown.Outputs))
	}
	if _, err := runCLI(t, "tasks", "retry", id, "--config", p.config); err != nil {
		t.Fatal(err)
	}
	p.run(t, p.qualityGate(t, models))
	if s := stand.starts(); len(s) != 2 || s[0].Key == s[1].Key {
		t.Errorf("after a retry the stand-in started %s, want a second dispatch under a new key", jsonOf(s))
	}
	if _, side, _ := p.decisions(t, key); side.Verdict != connectors.SidePersonal || !strings.HasPrefix(side.DecidedBy, "model:") {
		t.Errorf("after the retried run the save is %s by %s, want personal by the model's run", side.Verdict, side.DecidedBy)
	}
	if _, err := runCLI(t, "tasks", "retry", id, "--config", p.config); !errors.Is(err, goclikit.ErrUsage) {
		t.Errorf("tasks retry on a done task answered %v, want it refused as a usage error", err)
	}
}

// Where the fleet lens reads the owner's current work, the gate quotes it and keeps the fit to it
// that the model answers.
func TestTheQualityGateKeepsTheFitToTheCurrentWork(t *testing.T) {
	p := newGatedPipeline(t, mustAbs(t, "../examples/declarations"))
	slate := newStandInSlate(t, p.provider)
	stand := newStandInDispatch(t, p.provider)
	fitted := judged(qualitygate.AnswerUnsure, 0.5, connectors.SidePersonal, 0.6)
	fitted["fit"] = 8
	stand.answer = answerBy(map[string]map[string]any{"ff1": fitted})
	p.landExports(t, map[string][]byte{"first": redditExport(redditSave("t3_ff1", "golang"))})
	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)
	gate := p.modelHandlerOver(t, stand.models(t), p.lensReaders(t, slate.URL, quiet), qualitygate.Capability)
	p.run(t, gate)
	if _, err := runCLI(t, "connectors", "release", "reddit-exports", "--config", p.config); err != nil {
		t.Fatal(err)
	}
	p.run(t, gate)
	starts := stand.starts()
	if len(starts) != 1 || !strings.Contains(stand.prompt(starts[0].Key), currentWork) {
		t.Fatalf("the gate started %d runs, the first quoting %q, want one quoting the current work", len(starts), stand.prompt(starts[0].Key))
	}
	if n := p.count(t, `SELECT count(*) FROM outputs WHERE item_key = ? AND stage = ? AND fit = 8`, "reddit/t3_ff1", store.StageQuality); n != 1 {
		t.Errorf("the store keeps %d quality outputs with the fit of 8, want one", n)
	}
}

// A save parsed again at a new extractor version holds a gate answer over its
// older parse, which no longer counts. A quality replay then runs on that save
// alone, because the other save's answer read its reading parse. The gate's
// call over the new parse is a dispatch of its own, its answer names that
// parse, and a new decision follows it.
func TestAGateAnswerOverAnOlderParseIsDueAgain(t *testing.T) {
	p := newGatedPipeline(t, mustAbs(t, "../examples/declarations"))
	stand := newStandInDispatch(t, p.provider)
	stand.answer = answerBy(nil)
	key := "reddit/t3_bb2"
	p.landExports(t, map[string][]byte{"first": redditExport(redditSave("t3_aa1", "golang"), redditSave("t3_bb2", "golang"))})
	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)
	if _, err := runCLI(t, "connectors", "release", "reddit-exports", "--config", p.config); err != nil {
		t.Fatal(err)
	}
	gate := p.qualityGate(t, stand.models(t))
	if ran := p.run(t, gate); ran != 2 {
		t.Fatalf("the gate ran %d tasks, want one per save", ran)
	}
	due := func() int {
		t.Helper()
		out, err := runCLI(t, "items", "replay", "--stage", store.StageQuality, "--json", "--config", p.config)
		var answer server.ReplayAnswer
		if err != nil || json.Unmarshal([]byte(out), &answer) != nil {
			t.Fatalf("items replay --stage quality printed %q, %v", out, err)
		}
		return answer.Items
	}
	if n := due(); n != 0 {
		t.Fatalf("with each answer over its reading parse a quality replay would run on %d saves, want none", n)
	}

	if _, err := runCLI(t, "items", "replay", "--stage", store.StageParse, "--key", key, "--config", p.config); err != nil {
		t.Fatal(err)
	}
	v2 := extract.ThreadText
	v2.Version = "2"
	next, err := extract.NewRegistry(v2)
	if err != nil {
		t.Fatal(err)
	}
	p.parse(t, next)
	p.scanFindingNothing(t)
	if n := due(); n != 1 {
		t.Fatalf("once one save is parsed at version 2 a quality replay would run on %d saves, want that one", n)
	}
	if _, err := runCLI(t, "items", "replay", "--stage", store.StageQuality, "--yes", "--config", p.config); err != nil {
		t.Fatal(err)
	}
	answer := func() (state, read string) {
		t.Helper()
		var extractor, version string
		if err := p.st.Reader().QueryRowContext(t.Context(), `SELECT state, input_producer, input_version FROM outputs WHERE item_key = ? AND stage = ?`,
			key, store.StageQuality).Scan(&state, &extractor, &version); err != nil {
			t.Fatal(err)
		}
		return state, extractor + "@" + version
	}
	stand.fail = modelport.FailureClaudeFailed
	if ran := p.run(t, gate); ran != 1 {
		t.Fatalf("the replay ran %d gate tasks, want 1", ran)
	}
	if state, read := answer(); state != store.OutputDone || read != extract.ThreadText.Name+"@1" {
		t.Fatalf("after the gate's call over version 2 failed, the save's answer is %s over %s, want the done one over version 1", state, read)
	}
	if n := due(); n != 1 {
		t.Fatalf("after the gate's call over version 2 failed a quality replay would run on %d saves, want that one", n)
	}
	failed := slices.IndexFunc(p.tasks(t), func(v server.TaskView) bool { return v.Stage == store.StageQuality && v.State == "failed" })
	if failed < 0 {
		t.Fatalf("the store holds tasks %s, want the failed gate task", jsonOf(p.tasks(t)))
	}
	if _, err := runCLI(t, "tasks", "retry", p.tasks(t)[failed].ID, "--config", p.config); err != nil {
		t.Fatal(err)
	}
	if ran := p.run(t, gate); ran != 1 {
		t.Fatalf("the retry ran %d gate tasks, want 1", ran)
	}
	if s := stand.starts(); len(s) != 4 || s[2].Key == s[0].Key || s[2].Key == s[1].Key || s[3].Key == s[2].Key {
		t.Errorf("the stand-in started %s, want a dispatch over version 2 under a key of its own, and its retry under another", jsonOf(s))
	}
	if state, read := answer(); state != store.OutputDone || read != extract.ThreadText.Name+"@2" {
		t.Errorf("after the retry the save's answer is %s over %s, want done over version 2", state, read)
	}
	if all, _, _ := p.decisions(t, key); len(slices.DeleteFunc(all, func(d server.DecisionView) bool { return d.Gate != store.GateQuality })) != 2 {
		t.Errorf("the save holds decisions %s, want a gate decision on each answer", jsonOf(all))
	}
	if n := due(); n != 0 {
		t.Errorf("after the gate answered over version 2 a quality replay would run on %d saves, want none", n)
	}
}
