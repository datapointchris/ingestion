package cmd

import (
	"encoding/json"
	"io"
	"slices"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/datapointchris/gotermboard"
	"github.com/datapointchris/gotermstyle"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/critique"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/qualitygate"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/views/review"
)

// No save takes a critique as it enters review. r on a save's card queues one, and a second r
// queues none. A drop withdraws a queued critique, so no call is spent on a decided item. A worker
// runs the rest as the critique definition that the gate's answer names, sending the item's
// inputs, the owner's current work among them, and no model of its own, and the card shows the
// answer.
func TestROnACardAsksForOneCritiqueThatADropWithdraws(t *testing.T) {
	p := newGatedPipeline(t, mustAbs(t, "../examples/declarations"))
	slate := newStandInSlate(t, p.provider)
	stand := newStandInDispatch(t, p.provider)
	stand.answer = answerBy(map[string]map[string]any{
		"bb2": judged(qualitygate.AnswerPass, 0.9, connectors.SideFleet, 0.95),
		"dd4": judged(qualitygate.AnswerUnsure, 0.5, "unsure", 0.3),
	})
	stand.critique = func(string) map[string]any {
		return map[string]any{
			"recommendation": "SKIM", "score": 6, "reason": "The tracing section is solid and the rest rehashes basics.",
			"sections": []map[string]string{{"heading": "Summary", "text": "Tracing across services."}, {"heading": "Tradeoffs", "text": "Sampling loses tails."}},
			"tags":     []string{"tracing", "sampling", "observability"},
		}
	}
	p.landExports(t, map[string][]byte{"first": redditExport(redditSave("t3_aa1", "Cooking"), redditSave("t3_bb2", "golang"), redditSave("t3_dd4", "misc"))})
	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)
	models := stand.models(t)
	gate := p.qualityGate(t, models)
	p.run(t, gate)
	if _, err := runCLI(t, "connectors", "release", "reddit-exports", "--config", p.config); err != nil {
		t.Fatal(err)
	}
	p.run(t, gate)
	if n := p.count(t, `SELECT count(*) FROM tasks WHERE stage = ?`, store.StageCritique); n != 0 {
		t.Fatalf("the saves entering review queued %d critiques, want none until a person asks", n)
	}

	queued := func() []string {
		t.Helper()
		rows, err := p.st.Reader().QueryContext(t.Context(), `SELECT item_key FROM tasks WHERE stage = ? AND state = ? ORDER BY item_key`, store.StageCritique, store.TaskQueued)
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
	board := reviewTab{review.NewBoard(t.Context(), reviewService(tuiOptions{config: p.config}), review.Outside{})}
	m := gotermboard.NewModel(board, gotermstyle.PaletteFor(io.Discard))
	m.Update(tea.WindowSizeMsg{Width: 200, Height: 60})
	if err := board.ReadAll(t.Context()); err != nil {
		t.Fatal(err)
	}
	m.Rebuild()
	first, other := m.Cursor(), "reddit/t3_dd4"
	if first == other {
		other = "reddit/t3_bb2"
	}
	runKey(t, m, letter('r'))
	runKey(t, m, letter('r'))
	if got := queued(); !slices.Equal(got, []string{first}) {
		t.Fatalf("two presses of r on %s queued critiques of %v, want one of it", first, got)
	}
	for range 4 {
		if m.Cursor() == other {
			break
		}
		runKey(t, m, letter('j'))
	}
	runKey(t, m, letter('r'))
	if got := queued(); len(got) != 2 {
		t.Fatalf("r on each save queued critiques of %v, want one of each", got)
	}
	if out, err := runCLI(t, "review", "drop", first, "--config", p.config); err != nil {
		t.Fatalf("review drop printed %q, %v", out, err)
	}
	if got := queued(); !slices.Equal(got, []string{other}) {
		t.Fatalf("after the drop of %s the critiques queued are %v, want its own withdrawn", first, got)
	}

	if ran := p.run(t, p.modelHandlerOver(t, models, p.lensReaders(t, slate.URL, quiet), critique.Capability)); ran != 1 {
		t.Fatalf("the critique ran %d tasks, want 1", ran)
	}
	starts := slices.DeleteFunc(stand.starts(), func(s dispatchStart) bool {
		return !strings.HasPrefix(s.Agent, store.KindCritiquePrefix)
	})
	if want := store.KindCritiquePrefix + qualitygate.CategoryInformational; len(starts) != 1 || starts[0].Agent != want || starts[0].Model != "" || starts[0].Effort != "" {
		t.Fatalf("the critique started %s, want one run of %s naming no model or effort", jsonOf(starts), want)
	}
	if !strings.Contains(stand.prompt(starts[0].Key), currentWork) {
		t.Errorf("the critique sent %s, want the owner's current work as its context", stand.prompt(starts[0].Key))
	}
	out, err := runCLI(t, "review", "list", "--json", "--config", p.config)
	if err != nil {
		t.Fatal(err)
	}
	var listed server.ReviewAnswer
	if err := json.Unmarshal([]byte(out), &listed); err != nil || len(listed.Items) != 1 || listed.Items[0].Critique == nil {
		t.Fatalf("review list printed %s, %v, want the one save with its critique", out, err)
	}
	if c := listed.Items[0].Critique; c.State != server.CritiqueDone {
		t.Errorf("the save's critique reads %s, want done", jsonOf(c))
	}
	t.Setenv("COLUMNS", "200")
	t.Setenv("LINES", "80")
	frame, err := runCLI(t, "tui", "--once", "--config", p.config)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(frame, "SKIM 6") || !strings.Contains(frame, "Tracing across services.") {
		t.Errorf("the card lacks the critique:\n%s", frame)
	}
}
