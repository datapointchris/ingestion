package cmd

import (
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/datapointchris/ingestion/critique"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/kindsrefresh"
	"github.com/datapointchris/ingestion/qualitygate"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

// serve's scheduler queues a kinds-refresh, which reads nothing while the
// daemon answers no template, so a quality replay refuses and counts nothing
// stale. Once the daemon answers, the refresh stores the quality judge's
// version, and the gate answers each save under it. A daemon that lists no
// critique kind holds a critique's task in a wait that spends no attempt,
// until a later refresh reads the critique kinds. That refresh stamps the
// unchanged judge's read and leaves its row as it was. A new version of the quality judge makes each answer due again. Once the
// daemon goes down for over an hour, a replay refuses again, naming the last
// read.
func TestAKindsRefreshStoresEachVersionThatTheDueChecksCountBy(t *testing.T) {
	ctx := t.Context()
	p := newGatedPipeline(t, mustAbs(t, "../examples/declarations"))
	stand := newStandInDispatch(t, p.provider)
	stand.answer = answerBy(map[string]map[string]any{"dd4": judged(qualitygate.AnswerUnsure, 0.5, "unsure", 0.3)})
	stand.critique = func(string) map[string]any {
		return map[string]any{
			"recommendation": "SKIM", "score": 6, "reason": "Solid in places.",
			"sections": []map[string]string{{"heading": "Summary", "text": "A summary."}}, "tags": []string{"a", "b", "c"},
		}
	}
	critiqueKinds := map[string]bool{}
	stand.set(func(d *standInDispatch) {
		d.kindsDown = true
		for kind := range d.kinds {
			if strings.HasPrefix(kind, store.KindCritiquePrefix) {
				critiqueKinds[kind] = true
				delete(d.kinds, kind)
			}
		}
	})
	models := stand.models(t)
	handlers := workerHandlers(p.worker, extract.Builtin(), nil, openedSources{}, openModelPort(ctx, models, p.provider.URL, quiet), nil, nil, quiet)
	handler := func(capability string) worker.Handler {
		t.Helper()
		i := slices.IndexFunc(handlers, func(h worker.Handler) bool { return h.Capability() == capability })
		if i < 0 {
			t.Fatalf("a worker on the queue adapter holds no %s handler", capability)
		}
		return handlers[i]
	}
	refresh, gate, critiques := handler(store.StageKindsRefresh), handler(qualitygate.Capability), handler(critique.Capability)
	scheduler := kindsrefresh.NewScheduler(p.st, quiet)
	replay := func(stage string) (server.ReplayAnswer, error) {
		t.Helper()
		out, err := runCLI(t, "items", "replay", "--stage", stage, "--json", "--config", p.config)
		var answer server.ReplayAnswer
		if err == nil {
			if err := json.Unmarshal([]byte(out), &answer); err != nil {
				t.Fatalf("items replay printed %q", out)
			}
		}
		return answer, err
	}
	judgeRead := func() store.KindTemplate {
		t.Helper()
		templates, err := p.st.KindTemplates(ctx)
		if err != nil {
			t.Fatal(err)
		}
		judge, _ := templates.Of(store.KindQualityJudge)
		return judge
	}

	if _, err := scheduler.Pass(ctx); err != nil {
		t.Fatal(err)
	}
	if ran := p.run(t, refresh); ran != 1 {
		t.Fatalf("the worker ran %d kinds-refreshes, want the one that serve queued", ran)
	}
	if _, err := replay(store.StageQuality); !refusedAsStale(err) {
		t.Fatalf("a quality replay before any template was read answered %v, want it refused as stale", err)
	}

	stand.set(func(d *standInDispatch) { d.kindsDown = false })
	p.advance(2 * time.Minute)
	p.run(t, refresh)
	first := judgeRead()
	if templates, _ := p.st.KindTemplates(ctx); first.PromptVersion != qualitygate.JudgeBaseline ||
		slices.ContainsFunc(templates.Rows, func(r store.KindTemplate) bool { return strings.HasPrefix(r.Kind, store.KindCritiquePrefix) }) {
		t.Fatalf("after the refresh the store holds %s, want the quality judge's version and no critique's", jsonOf(templates.Rows))
	}
	p.landExports(t, map[string][]byte{"first": redditExport(redditSave("t3_bb2", "golang"), redditSave("t3_dd4", "misc"))})
	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)
	p.run(t, gate)
	if _, err := runCLI(t, "connectors", "release", "reddit-exports", "--config", p.config); err != nil {
		t.Fatal(err)
	}
	p.run(t, gate)
	if answer, err := replay(store.StageQuality); err != nil || answer.Items != 0 {
		t.Fatalf("a quality replay over saves answered under the version in force answered %s, %v, want none due", jsonOf(answer), err)
	}

	review := "reddit/t3_dd4"
	if !inReview(t, p, review, store.ReasonQualityReview) {
		t.Fatalf("%s does not wait in review", review)
	}
	if _, err := reviewService(tuiOptions{config: p.config}).Critique(ctx, review); err != nil {
		t.Fatal(err)
	}
	p.run(t, critiques)
	i := slices.IndexFunc(p.tasks(t), func(v server.TaskView) bool { return v.Stage == store.StageCritique })
	if i < 0 || p.tasks(t)[i].State != store.TaskQueued || p.tasks(t)[i].Attempts != 0 || p.tasks(t)[i].WaitingSinceTS == nil {
		t.Fatalf("a critique whose kind the daemon lists none of is %s, want queued and waiting with no attempt spent", jsonOf(p.tasks(t)))
	}

	stand.set(func(d *standInDispatch) { d.kinds = standInKinds() })
	p.advance(kindsrefresh.Every)
	if _, err := scheduler.Pass(ctx); err != nil {
		t.Fatal(err)
	}
	p.run(t, refresh)
	if second := judgeRead(); second.ReadTS <= first.ReadTS || second.ChangedTS != first.ChangedTS {
		t.Errorf("a later refresh of the unchanged judge stamped its read %s and its change %s, want the read past %s and the change still %s",
			second.ReadTS, second.ChangedTS, first.ReadTS, first.ChangedTS)
	}
	if templates, _ := p.st.KindTemplates(ctx); len(templates.Rows) != len(standInKinds()) ||
		!slices.ContainsFunc(templates.Rows, func(r store.KindTemplate) bool { return critiqueKinds[r.Kind] }) {
		t.Errorf("after the later refresh the store holds %d templates, want each of the %d kinds' with the critique definitions'", len(templates.Rows), len(standInKinds()))
	}
	p.advance(2 * time.Minute)
	if ran := p.run(t, critiques); ran != 1 {
		t.Fatalf("once the store held the critique kinds the worker ran %d critiques, want the one that waited", ran)
	}

	stand.set(func(d *standInDispatch) {
		judge := d.kinds[store.KindQualityJudge]
		judge.PromptVersion = "sha256:" + strings.Repeat("e", 64)
		d.kinds[store.KindQualityJudge] = judge
	})
	p.advance(kindsrefresh.Every)
	if _, err := scheduler.Pass(ctx); err != nil {
		t.Fatal(err)
	}
	p.run(t, refresh)
	if answer, err := replay(store.StageQuality); err != nil || answer.Items != 2 {
		t.Errorf("a quality replay after the judge's version moved answered %s, %v, want both saves due", jsonOf(answer), err)
	}
	if answer, err := replay(store.StageCritique); err != nil || answer.Items != 0 {
		t.Errorf("a critique replay with its definitions' versions unmoved answered %s, %v, want none due", jsonOf(answer), err)
	}

	stand.set(func(d *standInDispatch) { d.kindsDown = true })
	p.advance(2 * time.Hour)
	if _, err := scheduler.Pass(ctx); err != nil {
		t.Fatal(err)
	}
	p.run(t, refresh)
	last := judgeRead().ReadTS
	for _, stage := range []string{store.StageQuality, store.StageCritique} {
		var refused *refusal
		if _, err := replay(stage); !refusedAsStale(err) || !errors.As(err, &refused) || !strings.Contains(refused.Message, last) {
			t.Errorf("a %s replay with the daemon down for two hours answered %v, want it refused as stale naming the read at %s", stage, err, last)
		}
	}
}

// refusedAsStale says err is the service's refusal of a replay whose kinds'
// versions are stale.
func refusedAsStale(err error) bool {
	var refused *refusal
	return errors.As(err, &refused) && refused.Code == server.CodeKindVersionsStale
}

// A note's draft and a model read each dispatch the kind of their read
// decision's lens, and each output keeps that kind's version as its lens's.
// A new version of one lens's kind makes only that lens's reads due, so a
// model read's replay counts the personal save and leaves the fleet ones.
func TestANewVersionOfOneLensKindMakesOnlyThatLensReadsDue(t *testing.T) {
	set := exampleSetWith(t, sideDefaults)
	connector := filepath.Join(set, "connectors", "reddit-exports.yml")
	declared, err := os.ReadFile(connector)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(connector, append(declared, "read_rule: model\n"...), 0o600); err != nil {
		t.Fatal(err)
	}
	p := newGatedPipeline(t, set)
	stand := newStandInDispatch(t, p.provider)
	stand.answer = answerBy(nil)
	stand.note = func(string) map[string]any { return drafted(0.9, "valve") }
	stand.read = func(string) map[string]any { return readAnswered("A post.", "") }
	p.landExports(t, map[string][]byte{"first": redditExport(
		redditSave("t3_bb2", "golang"), redditSave("t3_cc3", "golang"), redditSave("t3_dd4", "golang"),
	)})
	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)
	for key, place := range map[string][]string{
		"reddit/t3_bb2": {"work-inbox", "--note", "what would this change?"}, "reddit/t3_cc3": {"life-articles"}, "reddit/t3_dd4": {"work-inbox"},
	} {
		if _, err := runCLI(t, append([]string{"review", "place", key}, append(place, "--config", p.config)...)...); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := runCLI(t, "connectors", "release", "reddit-exports", "--config", p.config); err != nil {
		t.Fatal(err)
	}
	models := stand.models(t)
	drafter, reader := p.noteDrafter(t, models, nil), p.modelRead(t, models, nil)
	if ran := p.run(t, drafter, reader); ran != 4 {
		t.Fatalf("the worker ran %d tasks, want the fleet save's draft and the three model reads", ran)
	}
	kinds := map[string]int{}
	for _, s := range stand.starts() {
		kinds[s.Agent]++
	}
	fleetNote, fleetRead, personalRead := store.KindNotePrefix+"fleet", store.KindModelReadPrefix+"fleet", store.KindModelReadPrefix+"personal"
	if want := map[string]int{fleetNote: 1, fleetRead: 2, personalRead: 1}; !maps.Equal(kinds, want) {
		t.Fatalf("the stand-in started %v, want %v", kinds, want)
	}
	outputOf := func(key, stage string) server.OutputView {
		t.Helper()
		outputs := p.shown(t, key).Outputs
		i := slices.IndexFunc(outputs, func(o server.OutputView) bool { return o.Stage == stage && o.State == store.OutputDone })
		if i < 0 {
			t.Fatalf("%s holds no done %s output: %s", key, stage, jsonOf(outputs))
		}
		return outputs[i]
	}
	templates := standInKinds()
	for _, c := range []struct{ key, stage, lens, kind string }{
		{"reddit/t3_dd4", store.StageNote, "fleet", fleetNote},
		{"reddit/t3_dd4", store.StageModelRead, "fleet", fleetRead},
		{"reddit/t3_cc3", store.StageModelRead, "personal", personalRead},
	} {
		o, version := outputOf(c.key, c.stage), templates[c.kind].PromptVersion
		if text(o.Lens) != c.lens || text(o.LensVersion) != version || o.ProducerVersion != version {
			t.Errorf("%s's %s is at %s under lens %s %s, want %s under %s %s", c.key, c.stage, o.ProducerVersion, text(o.Lens), text(o.LensVersion), version, c.lens, version)
		}
		if want := standInRowModel(c.kind); text(o.AnsweredModel) != want {
			t.Errorf("%s's %s was answered by %q, want %q, the model that its kind's library row names", c.key, c.stage, text(o.AnsweredModel), want)
		}
	}
	due := func(key string) int {
		t.Helper()
		out, err := runCLI(t, "items", "replay", "--stage", store.StageModelRead, "--key", key, "--json", "--config", p.config)
		var answer server.ReplayAnswer
		if err != nil || json.Unmarshal([]byte(out), &answer) != nil {
			t.Fatalf("items replay --stage model-read --key %s printed %q, %v", key, out, err)
		}
		return answer.Items
	}
	if bb2, cc3, dd4 := due("reddit/t3_bb2"), due("reddit/t3_cc3"), due("reddit/t3_dd4"); bb2+cc3+dd4 != 0 {
		t.Fatalf("before any version moved, a model read's replay counts %d, %d and %d, want none", bb2, cc3, dd4)
	}

	stand.set(func(d *standInDispatch) {
		personal := d.kinds[personalRead]
		personal.PromptVersion = "sha256:" + strings.Repeat("e", 64)
		d.kinds[personalRead] = personal
	})
	p.advance(kindsrefresh.Every)
	p.refreshKinds(t, workerHandlers(p.worker, extract.Builtin(), nil, openedSources{}, openModelPort(t.Context(), models, p.provider.URL, quiet), nil, nil, quiet))
	if bb2, cc3, dd4 := due("reddit/t3_bb2"), due("reddit/t3_cc3"), due("reddit/t3_dd4"); bb2 != 0 || cc3 != 1 || dd4 != 0 {
		t.Errorf("after the personal lens's kind moved, a model read's replay counts %d, %d and %d, want only the personal save", bb2, cc3, dd4)
	}
}
