package cmd

import (
	"encoding/json"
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
// until a later refresh reads the critique kinds and moves the table's stamp.
// A new version of the quality judge makes each answer due again. Once the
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
	handlers := workerHandlers(p.worker, nil, openedSources{}, openModelPort(ctx, models, p.provider.URL, quiet), nil, nil, models, quiet)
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
	readTS := func() string {
		t.Helper()
		templates, err := p.st.KindTemplates(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return templates.NewestReadTS
	}

	if _, err := scheduler.Pass(ctx); err != nil {
		t.Fatal(err)
	}
	if ran := p.run(t, refresh); ran != 1 {
		t.Fatalf("the worker ran %d kinds-refreshes, want the one that serve queued", ran)
	}
	if _, err := replay(store.StageQuality); err == nil || !strings.Contains(err.Error(), "never read a version") {
		t.Fatalf("a quality replay before any template was read answered %v, want a refusal saying none was read", err)
	}

	stand.set(func(d *standInDispatch) { d.kindsDown = false })
	p.advance(2 * time.Minute)
	p.run(t, refresh)
	first := readTS()
	if templates, _ := p.st.KindTemplates(ctx); len(templates.Rows) != 1 || templates.Rows[0].PromptVersion != store.QualityJudgeVersionAt09c93bc {
		t.Fatalf("after the refresh the store holds %s, want the quality judge's version alone", jsonOf(templates.Rows))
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
	if second := readTS(); second <= first {
		t.Errorf("a later refresh left the table's newest read at %s, want it past %s", second, first)
	}
	if templates, _ := p.st.KindTemplates(ctx); len(templates.Rows) != 1+len(critiqueKinds) {
		t.Errorf("after the later refresh the store holds %d templates, want the quality judge's and %d critique definitions'", len(templates.Rows), len(critiqueKinds))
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
	for _, stage := range []string{store.StageQuality, store.StageCritique} {
		if _, err := replay(stage); err == nil || !strings.Contains(err.Error(), "over an hour ago") {
			t.Errorf("a %s replay with the daemon down for two hours answered %v, want a refusal naming the last read", stage, err)
		}
	}
}
