package scanjudge

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/scan"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

// PassageBytes is how much of the parse's joined text the kind's template
// quotes on each side of a flagged span.
const PassageBytes = 300

// NewHandler is the worker handler that runs the judge through port under
// modelstage's dispatch-once protocol. It reads each task's parse and the
// findings of the scan that its claim named through client, and names each
// rule by its title in titles, else by its id. The kind's library row names
// its model and effort. Each output's version names the rules of the scan it
// judged beside the kind's, so the judgment of a scan by new rules writes
// beside the old one.
func NewHandler(port modelport.Port, client *worker.Client, titles map[string]string, log *slog.Logger) worker.Handler {
	return modelstage.NewHandler(port, modelstage.Stage{
		Name: Capability, Producer: Producer,
		Inputs: func(ctx context.Context, task worker.Task) (map[string]any, error) {
			data, err := read(ctx, client, titles, task)
			return data.inputs(), err
		},
		KeepKind: func(ctx context.Context, task worker.Task, _ modelstage.Called, raw json.RawMessage, out *server.ReportOutput) ([]any, error) {
			return keep(ctx, client, titles, task, raw, out)
		},
		Version: func(task worker.Task, kindVersion string) string {
			return store.ScanJudgeVersion(kindVersion, deref(task.ScanRules))
		},
	}, modelstage.Settings{}, log)
}

// promptData is what the kind's template quotes: the item's key, media type
// and title, and each flagged passage. The library's renderer fills the code
// on the two markers that bound the item.
type promptData struct {
	Key, MediaType, Title string
	Findings              []Passage
}

// inputs is d as the kind's declared inputs name it.
func (d promptData) inputs() map[string]any {
	return map[string]any{"key": d.Key, "media_type": d.MediaType, "title": d.Title, "findings": d.Findings}
}

// Passage is one flagged span as the kind's template quotes it. ID names it in
// the answer, RuleID is the rule that flagged it and Rule how the template
// names that rule. Passage is the span, marked ⟦like this⟧, with the text
// around it on one line. The template reads no RuleID.
type Passage struct {
	ID      string `json:"id"`
	RuleID  string `json:"-"`
	Rule    string `json:"rule"`
	Passage string `json:"passage"`
}

// read is the task's item as the kind's template quotes it. It refuses an item
// whose scan holds no threat finding that its parse places, because a
// judgment of nothing would clear the item.
func read(ctx context.Context, client *worker.Client, titles map[string]string, task worker.Task) (promptData, error) {
	if task.ScanRules == nil {
		return promptData{}, fmt.Errorf("the claim of the %s task %s named no scan of the item's parse", task.Stage, task.ID)
	}
	parse, err := client.ScannedParse(ctx, task)
	if err != nil {
		return promptData{}, fmt.Errorf("read the scanned parse: %w", err)
	}
	passages := Passages(parse.Units, parse.Findings, titles)
	if len(passages) == 0 {
		return promptData{}, fmt.Errorf("%w: the scan by %s holds no threat finding inside its parse's text", modelport.ErrRefused, deref(task.ScanRules))
	}
	return promptData{Key: deref(task.ItemKey), MediaType: task.MediaType, Title: oneLine(deref(task.Title)), Findings: passages}, nil
}

// Passages are the threat findings among findings, each quoted in units'
// joined text, numbered f1, f2 in the findings' order. A finding that lists
// what the item suggests is left out, and so is one that its unit does not
// place. An identical rule, span and passage is quoted once.
func Passages(units []store.Unit, findings []server.ParseFinding, titles map[string]string) []Passage {
	text, starts := store.JoinUnits(units)
	unitStart := make(map[int]int, len(units))
	for i, u := range units {
		unitStart[u.N] = starts[i]
	}
	seen := map[[3]string]bool{}
	var out []Passage
	for _, f := range findings {
		if _, suggests := scan.Suggests(f.Rule); suggests || f.Unit == nil {
			continue
		}
		at, ok := unitStart[*f.Unit]
		start, end := at+f.Offset, at+f.Offset+f.Length
		if !ok || f.Offset < 0 || f.Length < 0 || end > len(text) {
			continue
		}
		shown := runeEnd(text, min(end, start+scan.SpanKept))
		span := oneLine(text[start:shown])
		if shown < end {
			span += "…"
		}
		before := text[runeStart(text, max(0, start-PassageBytes)):start]
		after := text[end:runeEnd(text, min(len(text), end+PassageBytes))]
		passage := strings.TrimSpace(oneLine(before) + " ⟦" + span + "⟧ " + oneLine(after))
		if seen[[3]string{f.Rule, span, passage}] {
			continue
		}
		seen[[3]string{f.Rule, span, passage}] = true
		out = append(out, Passage{ID: "f" + strconv.Itoa(len(out)+1), RuleID: f.Rule, Rule: cmp.Or(titles[f.Rule], f.Rule), Passage: passage})
	}
	return out
}

// keep checks the answer against the kind's schema, and keeps it with each
// passage's rule and text beside its verdict, and the rules of the scan it
// judged. It reads the same scan that the call quoted. So it fails an answer
// that leaves a passage out, names one twice, or names a passage that the
// template did not quote.
func keep(ctx context.Context, client *worker.Client, titles map[string]string, task worker.Task, raw json.RawMessage,
	out *server.ReportOutput,
) ([]any, error) {
	if err := Kind.Check(raw); err != nil {
		return nil, err
	}
	answer, err := store.DecodeScanJudgeAnswer(raw)
	if err != nil {
		return nil, err
	}
	data, err := read(ctx, client, titles, task)
	if errors.Is(err, modelport.ErrRefused) {
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", modelstage.ErrKeepAgain, err)
	}
	kept, err := match(answer, data.Findings)
	if err != nil {
		return nil, err
	}
	if out.Answer, err = json.Marshal(kept); err != nil {
		return nil, err
	}
	rules := *task.ScanRules
	out.RulesVersion = &rules
	return []any{"passages", len(kept.Findings), "aimed_at_reader", len(kept.AimedAtReader())}, nil
}

// match is answer with each verdict beside the rule and text of the passage
// it names, in the order the template quoted them.
func match(answer store.ScanJudgeAnswer, passages []Passage) (store.ScanJudgeAnswer, error) {
	byID := make(map[string]store.JudgedPassage, len(answer.Findings))
	for _, f := range answer.Findings {
		if _, twice := byID[f.ID]; twice {
			return answer, fmt.Errorf("the answer judges finding %s twice", f.ID)
		}
		byID[f.ID] = f
	}
	if len(byID) != len(passages) {
		return answer, fmt.Errorf("the answer judges %d findings, and the template quoted %d", len(byID), len(passages))
	}
	kept := store.ScanJudgeAnswer{Findings: make([]store.JudgedPassage, 0, len(passages))}
	for _, p := range passages {
		f, ok := byID[p.ID]
		if !ok {
			return answer, fmt.Errorf("the answer leaves out finding %s", p.ID)
		}
		f.Rule, f.Passage = p.RuleID, p.Passage
		kept.Findings = append(kept.Findings, f)
	}
	return kept, nil
}

// runeStart is i, moved forward to the start of a rune in text.
func runeStart(text string, i int) int {
	for i < len(text) && !utf8.RuneStart(text[i]) {
		i++
	}
	return i
}

// runeEnd is i, moved back to the start of a rune in text, so text[:i] ends
// on a whole rune.
func runeEnd(text string, i int) int {
	for i > 0 && i < len(text) && !utf8.RuneStart(text[i]) {
		i--
	}
	return i
}

// oneLine is s with each run of white space as one space.
func oneLine(s string) string { return strings.Join(strings.Fields(s), " ") }

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
