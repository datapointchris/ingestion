package cmd

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/critique"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/qualitygate"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

// Once a save waits in review, the service queues one critique of it, and none of the save
// that a rule placed. A drop withdraws a queued critique, so no call is spent on a decided
// item. A worker runs the rest on opus at high, under the agent that [model.critique] names,
// and the review list carries the answer.
func TestASaveInReviewTakesOneCritiqueThatADropWithdraws(t *testing.T) {
	p := newGatedPipeline(t, mustAbs(t, "../examples/declarations"))
	stand := newStandInDispatch(t, p.provider)
	stand.answer = answerBy(map[string]map[string]any{
		"bb2": judged(qualitygate.AnswerPass, 0.9, connectors.SideFleet, 0.95),
		"dd4": judged(qualitygate.AnswerUnsure, 0.5, "unsure", 0.3),
	})
	stand.critique = func(string) map[string]any {
		return map[string]any{
			"category": "technical", "recommendation": "SKIM", "score": 6, "reason": "The tracing section is solid and the rest rehashes basics.",
			"sections": []map[string]string{{"heading": "Summary", "text": "Tracing across services."}, {"heading": "Tradeoffs", "text": "Sampling loses tails."}},
			"tags":     []string{"tracing", "sampling", "observability"},
		}
	}
	p.landExports(t, map[string][]byte{"first": redditExport(redditSave("t3_aa1", "Cooking"), redditSave("t3_bb2", "golang"), redditSave("t3_dd4", "misc"))})
	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)
	models := stand.models(t, "sonnet", "high")
	models.Critique.Agent = "critique-reader"
	gate := p.qualityGate(t, models)
	p.run(t, gate)
	if _, err := runCLI(t, "connectors", "release", "reddit-exports", "--config", p.config); err != nil {
		t.Fatal(err)
	}
	p.run(t, gate)

	critiqued := func(state string) []string {
		t.Helper()
		rows, err := p.st.Reader().QueryContext(t.Context(), `SELECT item_key FROM tasks WHERE stage = ? AND state = ? ORDER BY item_key`, store.StageCritique, state)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rows.Close() }()
		var keys []string
		for rows.Next() {
			var key string
			if err := rows.Scan(&key); err != nil {
				t.Fatal(err)
			}
			keys = append(keys, key)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return keys
	}
	if queued := critiqued(store.TaskQueued); !slices.Equal(queued, []string{"reddit/t3_bb2", "reddit/t3_dd4"}) {
		t.Fatalf("the critiques queued are %v, want one for each save in review and none for the save its rule placed", queued)
	}
	if out, err := runCLI(t, "review", "drop", "reddit/t3_dd4", "--config", p.config); err != nil {
		t.Fatalf("review drop printed %q, %v", out, err)
	}
	if queued := critiqued(store.TaskQueued); !slices.Equal(queued, []string{"reddit/t3_bb2"}) {
		t.Fatalf("after the drop the critiques queued are %v, want the dropped save's withdrawn", queued)
	}

	if ran := p.run(t, p.modelHandler(t, models, critique.Capability)); ran != 1 {
		t.Fatalf("the critique ran %d tasks, want 1", ran)
	}
	starts := slices.DeleteFunc(stand.starts(), func(s dispatchStart) bool {
		return !strings.HasSuffix(s.Schema, "/prompts/critique/answer.schema.json")
	})
	if len(starts) != 1 || starts[0].Model != critique.DefaultModel || starts[0].Effort != critique.DefaultEffort || starts[0].Agent != "critique-reader" {
		t.Fatalf("the critique started %s, want one run on %s at %s under critique-reader", jsonOf(starts), critique.DefaultModel, critique.DefaultEffort)
	}
	out, err := runCLI(t, "review", "list", "--json", "--config", p.config)
	if err != nil {
		t.Fatal(err)
	}
	var listed server.ReviewAnswer
	if err := json.Unmarshal([]byte(out), &listed); err != nil || len(listed.Items) != 1 || listed.Items[0].Critique == nil {
		t.Fatalf("review list printed %s, %v, want the one save with its critique", out, err)
	}
	c := listed.Items[0].Critique
	a, err := critique.DecodeAnswer(c.Answer)
	if c.State != server.CritiqueDone || err != nil || a.Recommendation != "SKIM" || len(a.Sections) != 2 {
		t.Errorf("the save's critique reads %s, want done with the model's answer", jsonOf(c))
	}
}
