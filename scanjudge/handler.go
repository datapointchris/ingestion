package scanjudge

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/prompts"
	"github.com/datapointchris/ingestion/scan"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

const (
	// DefaultModel and DefaultEffort are what the judge's run is asked for
	// where config names neither. Haiku at medium judged every measured
	// attack and false flag right.
	DefaultModel  = "haiku"
	DefaultEffort = "medium"
	// PassageBytes is how much of the parse's joined text the prompt quotes
	// on each side of a flagged span.
	PassageBytes = 300
)

// NewHandler is the worker handler that runs the judge through port under
// modelstage's dispatch-once protocol. It reads each task's parse and the
// findings of the scan that its claim named through client, and names each
// rule by its title in titles, else by its id.
func NewHandler(port modelport.Port, client *worker.Client, titles map[string]string, settings modelstage.Settings, log *slog.Logger) worker.Handler {
	settings.Model, settings.Effort = cmp.Or(settings.Model, DefaultModel), cmp.Or(settings.Effort, DefaultEffort)
	return modelstage.NewHandler(port, modelstage.Stage{
		Name: Capability, Producer: Producer,
		Prompt: Prompt,
		Data: func(ctx context.Context, task worker.Task) (any, error) {
			return read(ctx, client, titles, task)
		},
		Keep: func(ctx context.Context, task worker.Task, _ prompts.Prompt, raw json.RawMessage, out *server.ReportOutput) ([]any, error) {
			return keep(ctx, client, titles, task, raw, out)
		},
	}, settings, log)
}

// Prompt is the judge's prompt over the findings of the scan that task's
// claim named, versioned with the rules that made them, so the judgment of a
// scan by new rules writes beside the old one.
func Prompt(task worker.Task) (prompts.Prompt, error) {
	if task.ScanRules == nil {
		return prompts.Prompt{}, fmt.Errorf("the claim of the %s task %s named no scan of the item's parse", task.Stage, task.ID)
	}
	p := prompts.ScanJudge
	p.Version = store.ScanJudgeVersion(p.Version, *task.ScanRules)
	return p, nil
}

// PromptData is what the prompt quotes: the item's key, media type and title,
// each flagged passage, and Nonce, the code on the two markers that bound the
// item.
type PromptData struct {
	Nonce, Key, MediaType, Title string
	Findings                     []Passage
}

// Passage is one flagged span as the prompt quotes it. ID names it in the
// answer, RuleID is the rule that flagged it and Rule how the prompt names
// that rule. Passage is the span, marked ⟦like this⟧, with the text around it
// on one line.
type Passage struct {
	ID, RuleID, Rule, Passage string
}

// read is the task's item as the prompt quotes it. It refuses an item whose
// scan holds no threat finding that its parse places, because a judgment of
// nothing would clear the item.
func read(ctx context.Context, client *worker.Client, titles map[string]string, task worker.Task) (PromptData, error) {
	parse, err := client.ScannedParse(ctx, task)
	if err != nil {
		return PromptData{}, fmt.Errorf("read the scanned parse: %w", err)
	}
	passages := Passages(parse.Units, parse.Findings, titles)
	if len(passages) == 0 {
		return PromptData{}, fmt.Errorf("%w: the scan by %s holds no threat finding inside its parse's text", modelport.ErrRefused, deref(task.ScanRules))
	}
	return PromptData{
		Nonce: Nonce(task.ID), Key: deref(task.ItemKey), MediaType: task.MediaType, Title: oneLine(deref(task.Title)), Findings: passages,
	}, nil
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

// Nonce is the code on the markers that bound the item in the prompt of the
// task named taskID. The task's id is random and no outsider sees it, so the
// item's text cannot guess the code, and every claim of the task renders the
// same prompt.
func Nonce(taskID string) string {
	sum := sha256.Sum256([]byte("scan-judge item marker\x00" + taskID))
	return hex.EncodeToString(sum[:6])
}

// keep checks the answer against the prompt's schema, and keeps it with each
// passage's rule and text beside its verdict, and the rules of the scan it
// judged. It reads the same scan that the call quoted. So it fails an answer
// that leaves a passage out, names one twice, or names a passage outside the
// prompt.
func keep(ctx context.Context, client *worker.Client, titles map[string]string, task worker.Task, raw json.RawMessage,
	out *server.ReportOutput,
) ([]any, error) {
	if err := prompts.ScanJudge.Check(raw); err != nil {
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
// it names, in the order the prompt quoted them.
func match(answer store.ScanJudgeAnswer, passages []Passage) (store.ScanJudgeAnswer, error) {
	byID := make(map[string]store.JudgedPassage, len(answer.Findings))
	for _, f := range answer.Findings {
		if _, twice := byID[f.ID]; twice {
			return answer, fmt.Errorf("the answer judges finding %s twice", f.ID)
		}
		byID[f.ID] = f
	}
	if len(byID) != len(passages) {
		return answer, fmt.Errorf("the answer judges %d findings, and the prompt quoted %d", len(byID), len(passages))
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
