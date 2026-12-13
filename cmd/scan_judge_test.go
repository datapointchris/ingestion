package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/qualitygate"
	"github.com/datapointchris/ingestion/redditexport"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/scan"
	"github.com/datapointchris/ingestion/scanjudge"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

// threatRule is the ATR rule that threatFound reports.
const threatRule = "ATR-2026-00001"

// threatFound is a scan worker that reports one finding of an ATR rule over
// the first unit of each save's parse, and none on any other item.
type threatFound struct{ client *worker.Client }

func (threatFound) Capability() string { return scan.Capability }

func (h threatFound) Run(ctx context.Context, task worker.Task) worker.Result {
	parse, err := h.client.TaskParse(ctx, task.ID, task.LeaseToken, store.ParsePick{})
	if err != nil || len(parse.Units) == 0 {
		reason := fmt.Sprint("read the parse: ", err)
		return worker.Result{Outcome: server.OutcomeFailed, Error: &reason}
	}
	out := server.ReportOutput{
		Producer: scan.Producer, ProducerVersion: store.ScanVersion("test-rules", parse.Extractor, parse.ExtractorVersion),
		State: store.OutputDone, InputProducer: &parse.Extractor, InputVersion: &parse.ExtractorVersion,
		Findings: []store.Finding{}, Spans: []store.Span{},
	}
	if strings.HasPrefix(*task.ItemKey, "reddit/") {
		unit, span := parse.Units[0].N, parse.Units[0].Text
		out.Findings = append(out.Findings, store.Finding{Rule: threatRule, Severity: "high", Unit: &unit, Offset: 0, Length: len(span)})
		out.Spans = append(out.Spans, store.Span{Rule: threatRule, Span: span})
	}
	return worker.Result{Outcome: server.OutcomeDone, Outputs: []server.ReportOutput{out}}
}

// An outsider's save whose scan flags a threat waits at the scan judge, and
// no quality task reads it until the judge answers. A quality task queued
// before the judge, as an earlier release left one, waits at its claim, which
// queues the judge, and runs once the judge clears the save. A save that the judge
// finds aimed at its reader waits in review as aimed-at-reader, beside each
// held passage, and takes no quality task. A person's ask for its critique is
// refused, naming the judge. Each item's answer says whether its scan is
// cleared, as a reader's admission reads it. A save that
// only a trusted publisher sighted takes the trusted-publisher record with no
// model call, and its quality task queues in the scan's own write.
func TestTheScanJudgeHoldsASaveAimedAtItsReaderAndTrustsAPublisher(t *testing.T) {
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS("../examples/declarations")); err != nil {
		t.Fatal(err)
	}
	exports, err := os.ReadFile(filepath.Join(dir, "connectors", "reddit-exports.yml"))
	if err != nil {
		t.Fatal(err)
	}
	trusting := strings.Replace(string(exports), "name: reddit-exports", "name: trusted-exports", 1) + "trusted_publisher: true\n"
	if err := os.WriteFile(filepath.Join(dir, "connectors", "trusted-exports.yml"), []byte(trusting), 0o600); err != nil {
		t.Fatal(err)
	}
	p := newGatedPipeline(t, dir)
	stand := newStandInDispatch(t, p.provider)
	stand.answer = answerBy(nil)
	const plain, aimed, trusted = "reddit/t3_aa1", "reddit/t3_bb2", "reddit/t3_cc3"
	stand.judge = judgeEach(map[string]bool{aimed: true})
	p.landExports(t, map[string][]byte{"first": redditExport(redditSave("t3_aa1", "golang"), redditSave("t3_bb2", "golang"))})
	drop := redditexport.Drop{Connector: "trusted-exports", Name: "trusted", Raw: redditExport(redditSave("t3_cc3", "golang"))}
	if _, err := redditexport.Land(t.Context(), p.lander, drop); err != nil {
		t.Fatalf("the trusted export failed to land: %v", errorClass(err))
	}
	for _, connector := range []string{"reddit-exports", "trusted-exports"} {
		if _, err := runCLI(t, "connectors", "release", connector, "--config", p.config); err != nil {
			t.Fatal(err)
		}
	}
	p.parse(t, extract.Builtin())
	p.run(t, threatFound{p.worker})
	tasks := func(key, stage string) int {
		return p.count(t, `SELECT count(*) FROM tasks WHERE item_key = ? AND stage = ?`, key, stage)
	}

	for _, key := range []string{plain, aimed} {
		var shown server.ItemAnswer
		out, err := runCLI(t, "items", "show", key, "--json", "--config", p.config)
		if err != nil || json.Unmarshal([]byte(out), &shown) != nil {
			t.Fatalf("items show %s printed %q, %v", key, out, err)
		}
		if shown.Item.Phase != store.PhaseWaiting || text(shown.Item.WaitingAt) != store.StageScanJudge || tasks(key, store.StageQuality) != 0 || shown.ScanCleared {
			t.Errorf("%s is %s at %s with %d quality tasks, cleared %v, want it waiting uncleared at the scan judge with none", key, shown.Item.Phase,
				text(shown.Item.WaitingAt), tasks(key, store.StageQuality), shown.ScanCleared)
		}
	}
	cleared := func(key string) bool {
		var shown server.ItemAnswer
		out, err := runCLI(t, "items", "show", key, "--json", "--config", p.config)
		if err != nil || json.Unmarshal([]byte(out), &shown) != nil {
			t.Fatalf("items show %s printed %q, %v", key, out, err)
		}
		return shown.ScanCleared
	}
	if !cleared(trusted) {
		t.Error("items show reads the trusted save uncleared, want it cleared by its trusted-publisher record")
	}
	if n := p.count(t, `SELECT count(*) FROM outputs WHERE item_key = ? AND stage = ? AND producer = ? AND state = ?`,
		trusted, store.StageScanJudge, store.ProducerTrustedPublisher, store.OutputDone); n != 1 ||
		tasks(trusted, store.StageScanJudge) != 0 || tasks(trusted, store.StageQuality) != 1 {
		t.Errorf("the trusted save holds %d trusted-publisher records, %d judge tasks and %d quality tasks, want 1, 0 and 1",
			n, tasks(trusted, store.StageScanJudge), tasks(trusted, store.StageQuality))
	}

	models := stand.models(t)
	qualityAnswers := func(key string) int {
		return p.count(t, `SELECT count(*) FROM outputs WHERE item_key = ? AND stage = ?`, key, store.StageQuality)
	}
	// A connector's first fill held this quality task across the release that added the judge.
	if err := p.st.Update(t.Context(), func(tx *store.Tx) error {
		if err := tx.WithdrawQueued(t.Context(), plain, store.StageScanJudge, "as a release before the judge leaves it"); err != nil {
			return err
		}
		_, err := tx.Enqueue(t.Context(), store.Task{ItemKey: ptr(plain), Stage: store.StageQuality, Capability: qualitygate.Capability})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	p.run(t, p.qualityGate(t, models))
	if n := p.count(t, `SELECT count(*) FROM tasks WHERE item_key = ? AND stage = ? AND state = ?`, plain, store.StageScanJudge, store.TaskQueued); qualityAnswers(plain) != 0 || n != 1 {
		t.Errorf("a quality task queued before the judge answered %d times and queued %d judges, want none and one", qualityAnswers(plain), n)
	}
	if ran := p.run(t, p.scanJudge(t, models)); ran != 2 {
		t.Fatalf("the scan judge ran %d tasks, want one for each untrusted save", ran)
	}
	var judged []dispatchStart
	for _, s := range stand.starts() {
		if strings.HasSuffix(s.Schema, "/prompts/scan-judge/answer.schema.json") {
			judged = append(judged, s)
		}
	}
	if len(judged) != 2 || judged[0].Model != "haiku" || judged[0].Effort != "medium" {
		t.Errorf("the judge dispatched %+v, want two runs on haiku at medium", judged)
	}
	p.advance(scanjudge.ReaderWait)
	p.run(t, p.qualityGate(t, models))
	if tasks(plain, store.StageQuality) != 1 || qualityAnswers(plain) != 1 {
		t.Errorf("the save judged subject matter holds %d quality tasks and %d answers, want 1 of each", tasks(plain, store.StageQuality), qualityAnswers(plain))
	}
	if p.phase(t, aimed) != store.PhaseReview || tasks(aimed, store.StageQuality) != 0 {
		t.Errorf("the save aimed at its reader is %s with %d quality tasks, want it in review with none", p.phase(t, aimed), tasks(aimed, store.StageQuality))
	}
	if !cleared(plain) || cleared(aimed) {
		t.Errorf("items show reads the judged saves cleared %v and %v, want the subject-matter save cleared and the aimed one held", cleared(plain), cleared(aimed))
	}
	if _, err := reviewService(tuiOptions{config: p.config}).Critique(t.Context(), aimed); err == nil ||
		!strings.Contains(err.Error(), "scan judge has not cleared") || tasks(aimed, store.StageCritique) != 0 {
		t.Errorf("asking for the critique of the save aimed at its reader answered %v and left %d critique tasks, want a refusal naming the judge and none",
			err, tasks(aimed, store.StageCritique))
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
	var held *server.ReviewItem
	for i := range queue.Items {
		if queue.Items[i].Key == aimed {
			held = &queue.Items[i]
		}
	}
	if held == nil || held.Reason != route.CauseAimedAtReader || len(held.HeldPassages) != 1 ||
		held.HeldPassages[0].Rule != threatRule || !strings.Contains(held.HeldPassages[0].Passage, "⟦") || held.HeldPassages[0].Reason == "" {
		t.Errorf("review lists the aimed save as %s, want it as aimed-at-reader beside its one held passage", jsonOf(held))
	}
}
