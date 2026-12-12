package cmd

import (
	"context"
	"encoding/json"
	"io"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/datapointchris/gotermboard"
	"github.com/datapointchris/gotermboard/floortest"
	"github.com/datapointchris/gotermstyle"
	"github.com/spf13/cobra"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/critique"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/gatetrust"
	"github.com/datapointchris/ingestion/landing"
	"github.com/datapointchris/ingestion/qualitygate"
	"github.com/datapointchris/ingestion/redditexport"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/scan"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/views/review"
	"github.com/datapointchris/ingestion/worker"
)

// hostileSave is a self post whose title, body and one comment carry terminal controls: OSC 52,
// which sets the clipboard, a CSI that clears the screen, and one that colors. Its body also opens
// on a markdown heading and holds a line ending in a backslash, each of which the reading pane must
// draw as typed.
func hostileSave(name, subreddit string) string {
	post := `{"kind":"t3","data":{"name":"` + name + `","author":"op","subreddit":"` + subreddit + `",` +
		`"title":"Hostile \u001b]52;c;ZWNobyBoaQ==\u0007title","selftext":"# not a heading\n\nline \u001b[2Jcleared\ndocker run \\\n  image","is_self":true,` +
		`"permalink":"/r/` + subreddit + `/comments/` + name[3:] + `/a_post/"}}`
	comment := `{"kind":"t1","data":{"author":"stranger","body":"a comment \u001b[31mred"}}`
	return `{"child":` + post + `,"thread":[{"data":{"children":[` + post + `]}},{"data":{"children":[` + comment + `]}}]}`
}

// findingOne is a scan worker that reports one finding on the first unit of each parse it reads.
type findingOne struct{ client *worker.Client }

func (findingOne) Capability() string { return scan.Capability }

func (h findingOne) Run(ctx context.Context, task worker.Task) worker.Result {
	parse, err := h.client.TaskParse(ctx, task.ID, task.LeaseToken, store.ParsePick{})
	if err != nil {
		reason := err.Error()
		return worker.Result{Outcome: server.OutcomeFailed, Error: &reason}
	}
	unit := 1
	return worker.Result{Outcome: server.OutcomeDone, Outputs: []server.ReportOutput{{
		Producer: scan.Producer, ProducerVersion: store.ScanVersion("test-rules", parse.Extractor, parse.ExtractorVersion),
		State: store.OutputDone, InputProducer: &parse.Extractor, InputVersion: &parse.ExtractorVersion,
		Findings: []store.Finding{{Rule: "test-instruction", Severity: "high", Unit: &unit, Offset: 0, Length: 7}},
		Spans:    []store.Span{{Rule: "test-instruction", Span: "Hostile"}},
	}}}
}

// runKey presses key on m and runs the command it starts, as Bubble Tea would, so a decision the
// key queues is sent before the test reads the store.
func runKey(t *testing.T, m *gotermboard.Model, key tea.KeyPressMsg) {
	t.Helper()
	_, cmd := m.Update(key)
	for cmd != nil {
		msg := cmd()
		cmd = nil
		if batch, ok := msg.(tea.BatchMsg); ok {
			for _, c := range batch {
				if c != nil {
					c()
				}
			}
		}
	}
	m.Rebuild()
}

func letter(r rune) tea.KeyPressMsg { return tea.KeyPressMsg{Code: r, Text: string(r)} }

// The review tab lists each item that waits on a person beside its critique's verdict, and reads
// the item under the cursor whole: the critique, the scan's finding, and its post and comment, with
// every terminal control a stranger wrote taken out and its markdown drawn as typed. A drop asks
// its rating and its cause and records both, and a note places on the destination its digit picks,
// each as the person's decision through the routes `ingestion review` calls.
func TestTheReviewTabShowsTheCritiqueAndDecidesByKey(t *testing.T) {
	p := newGatedPipeline(t, mustAbs(t, "../examples/declarations"))
	stand := newStandInDispatch(t, p.provider)
	stand.answer = answerBy(map[string]map[string]any{
		"bb2": judged(qualitygate.AnswerDrop, 0.65, connectors.SidePersonal, 0.58),
		"cc3": judged(qualitygate.AnswerUnsure, 0.4, "unsure", 0.3),
	})
	stand.critique = func(prompt string) map[string]any {
		recommendation, score := "SKIM", 5
		if strings.Contains(prompt, "/bb2/") {
			recommendation, score = "SKIP", 2
		}
		return map[string]any{
			"category": "argumentative", "recommendation": recommendation, "score": score, "reason": "The post asserts more than it shows.",
			"sections": []map[string]string{{"heading": "Where It Breaks", "text": "It never measures the claim."}},
			"tags":     []string{"containers", "claims", "go"},
		}
	}
	p.landExports(t, map[string][]byte{"first": redditExport(hostileSave("t3_bb2", "golang"), redditSave("t3_cc3", "rust"))})
	p.parse(t, extract.Builtin())
	p.run(t, findingOne{p.worker})
	models := stand.models(t, "", "")
	judge, gate := p.scanJudge(t, models), p.qualityGate(t, models)
	p.run(t, judge)
	p.run(t, gate)
	if _, err := runCLI(t, "connectors", "release", "reddit-exports", "--config", p.config); err != nil {
		t.Fatal(err)
	}
	p.run(t, judge)
	p.run(t, gate)
	for _, key := range []string{"reddit/t3_bb2", "reddit/t3_cc3"} {
		if _, err := reviewService(tuiOptions{config: p.config}).Critique(t.Context(), key); err != nil {
			t.Fatalf("asking for the critique of %s: %v", key, err)
		}
	}
	if ran := p.run(t, p.modelHandler(t, models, critique.Capability)); ran != 2 {
		t.Fatalf("the critique ran %d tasks, want one for each save asked about", ran)
	}

	out, err := runCLI(t, "tui", "--view", "review", "--json", "--config", p.config)
	if err != nil {
		t.Fatalf("tui --json failed: %v", err)
	}
	holdsTo(t, []byte(out), "tui-review.schema.json")
	var snap review.Snapshot
	if err := json.Unmarshal([]byte(out), &snap); err != nil {
		t.Fatal(err)
	}
	if len(snap.Items) != 2 || snap.Items[0].Item.Key != "reddit/t3_bb2" || snap.Items[0].Source != "r/golang" ||
		snap.Items[0].Group != "channel/r/golang" || snap.Items[0].Item.Reason != store.ReasonQualityReview ||
		snap.Items[0].Item.Critique == nil || snap.Items[0].Item.Critique.State != server.CritiqueDone {
		t.Fatalf("the snapshot lists %s, want both saves under the gate's review, the drop first in its channel r/golang with its critique", jsonOf(snap.Items))
	}
	if len(snap.NoteChoices) != 6 || slices.ContainsFunc(snap.NoteChoices, func(c review.NoteChoiceKey) bool { return text(c.Choice) == route.ChoiceSuggestion }) ||
		snap.NoteChoices[4].Key != "5" || text(snap.NoteChoices[4].Destination) != "reading-list" || text(snap.NoteChoices[5].Destination) != "dropped" {
		t.Errorf("the note's menu is %s, want the four personal placing choices keyed 1 to 4, then reading-list and dropped, which no choice reaches, and no suggestion, whose note is the fleet's", jsonOf(snap.NoteChoices))
	}
	keyed := map[string]string{}
	for _, c := range snap.Choices {
		keyed[c.Key] = c.Choice + " → " + orDash(c.Destination)
	}
	if want := map[string]string{
		"A": "articles → —", "L": "learning → learning-plan", "F": "suggestion → work-inbox", "W": "watch → watch",
		"P": "psyche → psyche", "E": "archive → —", "d": "drop → —",
	}; !maps.Equal(keyed, want) {
		t.Errorf("the snapshot keys the choices %v, want %v", keyed, want)
	}

	t.Setenv("COLUMNS", "200")
	t.Setenv("LINES", "80")
	frame, err := runCLI(t, "tui", "--once", "--config", p.config)
	if err != nil {
		t.Fatalf("tui --once failed: %v", err)
	}
	for _, control := range []string{"52;c;", "[2J", "[31m", "\a"} {
		if strings.Contains(frame, control) {
			t.Errorf("the frame draws the stranger's control %q:\n%s", control, frame)
		}
	}
	for _, want := range []string{
		"r/golang", "SKIP 2", "SKIM 5", "Hostile title", "It never measures the claim",
		"test-instruction high in unit 1: Hostile", "# not a heading", "a comment red",
		"docker run \\\n",
	} {
		if !strings.Contains(frame, want) {
			t.Errorf("the frame lacks %q:\n%s", want, frame)
		}
	}
	if strings.Contains(frame, `\\`) || strings.Contains(frame, `run \ image`) {
		t.Errorf("the frame draws a line's closing backslash twice, or joins the line after it:\n%s", frame)
	}

	board := reviewTab{review.NewBoard(t.Context(), reviewService(tuiOptions{config: p.config}), review.Outside{})}
	m := gotermboard.NewModel(board, gotermstyle.PaletteFor(io.Discard))
	m.Update(tea.WindowSizeMsg{Width: 200, Height: 60})
	if err := board.ReadAll(t.Context()); err != nil {
		t.Fatal(err)
	}
	m.Rebuild()
	if m.Cursor() != "reddit/t3_bb2" {
		t.Fatalf("the cursor starts on %q, want the first waiting save", m.Cursor())
	}
	runKey(t, m, letter('d'))
	runKey(t, m, letter('2'))
	m.Update(tea.PasteMsg{Content: "a container pitch"})
	runKey(t, m, tea.KeyPressMsg{Code: tea.KeyEnter})
	runKey(t, m, letter('s'))
	_, side, _ := p.decisions(t, "reddit/t3_bb2")
	if side.Destination != nil || side.DecidedBy != "person:person" || side.Cause != "subreddit" ||
		side.ClientID == nil || *side.ClientID != "ingestion-cli-test" {
		t.Errorf("after d 2 then s the hostile save holds %+v, want the person's drop for its subreddit", side)
	}
	if pr := side.Presented; pr == nil || pr.Sort != "newest" || pr.Grouping != store.GroupByChannel || pr.Rank < 1 || pr.Position != 1 || pr.Shown != 2 ||
		pr.Critique == nil || *pr.Critique != critique.RecommendSkip || pr.CritiqueScore == nil || *pr.CritiqueScore != 2 || pr.Quality != nil ||
		side.DecidedAfterMS == nil || *side.DecidedAfterMS < 0 {
		t.Errorf("the drop keeps presented %s after %v ms, want the first of two cards under newest and channel with the critique's skip",
			jsonOf(side.Presented), side.DecidedAfterMS)
	}
	var score int
	var reason, choice, mark string
	if err := p.st.Reader().QueryRowContext(t.Context(),
		`SELECT r.score, r.reason, r.choice, m.mark FROM ratings r JOIN marks m ON m.item_key = r.item_key WHERE r.item_key = ?`, "reddit/t3_bb2",
	).Scan(&score, &reason, &choice, &mark); err != nil || score != 2 || reason != "a container pitch" || choice != route.ChoiceDrop || mark != gatetrust.MarkLowQuality {
		t.Errorf("the drop's rating reads %d %q on %q with mark %q, %v, want 2 with its reason on the drop, marked low quality", score, reason, choice, mark, err)
	}

	if m.Cursor() != "reddit/t3_cc3" {
		t.Fatalf("after the drop the cursor is on %q, want the next waiting save", m.Cursor())
	}
	runKey(t, m, letter('n'))
	m.Update(tea.PasteMsg{Content: "why save this?"})
	runKey(t, m, tea.KeyPressMsg{Code: tea.KeyEnter})
	runKey(t, m, letter('5'))
	runKey(t, m, tea.KeyPressMsg{Code: tea.KeyEnter})
	if _, side, read := p.decisions(t, "reddit/t3_cc3"); side.Verdict != connectors.SidePersonal || text(side.Destination) != "reading-list" ||
		side.Note == nil || *side.Note != "why save this?" || read.Verdict != connectors.ReadAsIs ||
		side.Presented == nil || side.Presented.Position != 1 || side.Presented.Shown != 1 || side.DecidedAfterMS == nil || read.Presented != nil {
		t.Errorf("after n, a note and 5 the save holds %+v and read %+v, want the person's placement on reading-list, which no choice reaches, with the note and its card", side, read)
	}
	if left := board.Snapshot(time.Now()).Items; len(left) != 0 {
		t.Errorf("after both decisions the tab still lists %s", jsonOf(left))
	}
}

// ingestion tui's own tabs, with an unparsable save waiting in review, keep the keys every board
// shares.
func TestTheTUIMeetsTheFloor(t *testing.T) {
	p := newGatedPipeline(t, mustAbs(t, "../examples/declarations"))
	if _, err := p.lander.Land(t.Context(), landing.Arrival{
		Connector: "reddit-exports", Zone: store.Outside, MediaType: redditexport.MediaTypeSave, Body: strings.NewReader("not a save"),
	}); err != nil {
		t.Fatal(err)
	}
	p.parse(t, extract.Builtin())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	tabs, _, err := openTUITabs(t.Context(), tuiOptions{config: p.config}, gotermstyle.NewPalette(false))
	if err != nil {
		t.Fatal(err)
	}
	tabs.Update(tea.WindowSizeMsg{Width: onceDefaultWidth, Height: onceDefaultHeight})
	settle(tabs, tabs.Init())
	floortest.Check(t, tabs, floortest.Has{Views: true, List: true})
}

// Bare ingestion opens the board where a person holds the terminal, and prints its help anywhere
// else, so an agent or a script sees no change.
func TestBareCommandOpensTheBoardOnATerminalAndPrintsHelpWithout(t *testing.T) {
	heldTerminal, heldRun := onTerminal, tuiCmd.RunE
	t.Cleanup(func() { onTerminal, tuiCmd.RunE = heldTerminal, heldRun })
	for _, terminal := range []bool{true, false} {
		onTerminal = func() bool { return terminal }
		opened := false
		tuiCmd.RunE = func(*cobra.Command, []string) error {
			opened = true
			return nil
		}
		out, err := runCLI(t, []string{}...)
		if err != nil {
			t.Fatalf("bare ingestion with a terminal %t: %v", terminal, err)
		}
		if helped := strings.Contains(out, "ingestion takes in items from outside sources"); opened != terminal || helped == terminal {
			t.Errorf("bare ingestion with a terminal %t opened the board %t and printed its help %t", terminal, opened, helped)
		}
	}
}

// settle runs cmd and what the messages it yields start, a few rounds deep, feeding each message
// to model. Every read here is local, so a command still waiting after 500ms is a clock or a
// watch, and is dropped.
func settle(model tea.Model, cmd tea.Cmd) {
	pending := []tea.Cmd{cmd}
	for range 4 {
		var msgs []tea.Msg
		for len(pending) > 0 {
			results := make(chan tea.Msg, len(pending))
			for _, c := range pending {
				if c == nil {
					results <- nil
					continue
				}
				go func() { results <- c() }()
			}
			waiting, deadline := len(pending), time.After(500*time.Millisecond)
			pending = nil
		collect:
			for range waiting {
				select {
				case msg := <-results:
					if batch, ok := msg.(tea.BatchMsg); ok {
						pending = append(pending, batch...)
					} else if msg != nil {
						msgs = append(msgs, msg)
					}
				case <-deadline:
					break collect
				}
			}
		}
		if len(msgs) == 0 {
			return
		}
		for _, msg := range msgs {
			_, next := model.Update(msg)
			pending = append(pending, next)
		}
	}
}
