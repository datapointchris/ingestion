// Package modelread is the model stage that reads an item whole under its
// read decision's lens, and answers the item's note with a summary, a
// suggestion sentence, or both. It dispatches the fleet library's kind
// ingestion.suggestion.write.<lens>, one definition for each lens, and Kind
// holds this build's copy of their answer schema and inputs.
//
// The read gate queues an item's model read in the write that appends a read
// decision whose verdict is model, unless the item holds a read that answers
// the decision's note. It withdraws a queued one where a later decision reads
// the item otherwise. The task carries that
// decision's lens and note. A worker holding a model port runs it through
// modelstage's dispatch-once protocol. No scanner reads the answer, because
// the scan judge cleared the text that the read quotes. The summary is kept
// on the output, and no delivery carries it.
package modelread

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"unicode/utf8"

	"github.com/datapointchris/ingestion/lens"
	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

const (
	// Capability is the capability of every model read's task.
	Capability = store.StageModelRead
	// Producer names the model read's outputs, whose version is the version
	// of the output's lens's kind.
	Producer = "model-read"
	// textRunes bounds the item's text that the template quotes. A week of
	// Claude Code's release notes alone runs past 130,000 characters.
	textRunes = 200_000
)

// Answer is the model's answer, as answer.schema.json holds it. Either may be
// nil, and never both.
type Answer struct {
	Summary    *string `json:"summary"`
	Suggestion *string `json:"suggestion"`
}

// errNothingAnswered is an answer holding neither a summary nor a suggestion.
var errNothingAnswered = errors.New("the model read's answer holds neither a summary nor a suggestion")

// ReadAnswer checks raw against the kind's answer schema, and decodes it. An
// answer holding neither a summary nor a suggestion fails as one that breaks
// the schema does.
func ReadAnswer(raw json.RawMessage) (Answer, error) {
	if err := Kind.Check(raw); err != nil {
		return Answer{}, err
	}
	var a Answer
	if err := json.Unmarshal(raw, &a); err != nil {
		return Answer{}, fmt.Errorf("decode the model read's answer: %w", err)
	}
	if a.Summary == nil && a.Suggestion == nil {
		return Answer{}, errNothingAnswered
	}
	return a, nil
}

// NewHandler is the worker handler that runs the model read through port
// under modelstage's dispatch-once protocol. It reads each task's parse
// through client and its lens's context through contexts. The claim names the
// kind of the read decision's lens, whose library definition names its model
// and effort.
func NewHandler(port modelport.Port, client *worker.Client, contexts lens.Readers, log *slog.Logger) worker.Handler {
	return modelstage.NewHandler(port, modelstage.Stage{
		Name: Capability, Producer: Producer,
		Inputs: func(ctx context.Context, task worker.Task) (map[string]any, error) {
			data, err := read(ctx, client, contexts, task, log)
			return data.inputs(), err
		},
		KeepKind: func(_ context.Context, _ worker.Task, _ modelstage.Called, raw json.RawMessage, _ *server.ReportOutput) ([]any, error) {
			return keep(raw)
		},
	}, modelstage.Settings{}, log)
}

// promptData is what the kind's template quotes of the item, its note, which
// a model drafted where Drafted is set, and its lens's context.
type promptData struct {
	MediaType, Title, URL, Text, Note, Context string
	Drafted, Truncated                         bool
	Shown, Total                               int
}

// inputs is d as the kind's declared inputs name it. The note and the context
// are each left out where empty, so the template says the item carries no
// note, or that no record of the owner's work was found.
func (d promptData) inputs() map[string]any {
	in := map[string]any{
		"title": d.Title, "url": d.URL, "media_type": d.MediaType, "text": d.Text,
		"truncated": d.Truncated, "shown": d.Shown, "total": d.Total, "drafted": d.Drafted,
	}
	if d.Note != "" {
		in["note"] = d.Note
	}
	if d.Context != "" {
		in["context"] = d.Context
	}
	return in
}

// read is the task's item as the kind's template quotes it: its title, the text of the
// reading parse that the claim named up to textRunes, its note, and its lens's context, which is
// empty where no reader is opened for the lens or none could be read, and
// logged on log.
func read(ctx context.Context, client *worker.Client, contexts lens.Readers, task worker.Task, log *slog.Logger) (promptData, error) {
	parse, err := client.QuotedParse(ctx, task)
	if err != nil {
		return promptData{}, fmt.Errorf("read the parse: %w", err)
	}
	context := contexts.Text(ctx, deref(task.Lens), log.With("task", task.ID))
	text, _ := store.JoinUnits(parse.Units)
	runes := []rune(text)
	data := promptData{
		MediaType: task.MediaType, Title: deref(task.Title), URL: deref(task.URL), Text: text, Note: strings.TrimSpace(deref(task.Answers())),
		Drafted: store.NoteDigest(task.Note) == nil && task.NoteDraft != nil, Context: context, Total: len(runes),
	}
	if len(runes) > textRunes {
		data.Text, data.Truncated, data.Shown = string(runes[:textRunes]), true, textRunes
	}
	return data, nil
}

// keep checks the answer against the kind's schema, and logs each field's
// length alone, because a model wrote both from outsider text.
func keep(raw json.RawMessage) ([]any, error) {
	a, err := ReadAnswer(raw)
	if err != nil {
		return nil, err
	}
	return []any{"summary_runes", runeCount(a.Summary), "suggestion_runes", runeCount(a.Suggestion)}, nil
}

// runeCount is the length of a field that may be null, which counts as 0.
func runeCount(s *string) int {
	if s == nil {
		return 0
	}
	return utf8.RuneCountInString(*s)
}

// Replayable is the read as a replay runs it again, such as with a new version
// of a lens's kind, over each item that route.ModelReadDue names. The replay first answers how many
// items it would run on and the median tokens by kind of the stage's newest
// stored runs, times that count, and queues only once a person confirms.
func Replayable(st *store.Store) server.Replayable {
	return server.Replayable{
		Capability: func(store.Item) (string, bool) { return Capability, true },
		Queue: func(ctx context.Context, tx *store.Tx, item store.Item) (bool, error) {
			templates, err := tx.KindTemplates(ctx)
			if err != nil {
				return false, err
			}
			side, _, err := tx.NewestDecision(ctx, item.Key, store.GateSide)
			if err != nil {
				return false, err
			}
			read, _, err := tx.NewestDecision(ctx, item.Key, store.GateRead)
			if err != nil {
				return false, err
			}
			outputs, err := tx.Outputs(ctx, item.Key)
			if err != nil {
				return false, err
			}
			_, open, err := tx.OpenTask(ctx, item.Key, store.StageModelRead)
			if err != nil || !route.ModelReadDue(templates, side, read, outputs, open) {
				return false, err
			}
			_, err = tx.Enqueue(ctx, store.Task{ItemKey: &item.Key, Stage: store.StageModelRead, Capability: Capability})
			return err == nil, err
		},
		Estimate: func(ctx context.Context, items []store.Item) (int, *store.Tokens, error) {
			templates, err := st.KindTemplates(ctx)
			if err != nil {
				return 0, nil, err
			}
			return modelstage.Estimate(ctx, st, store.StageModelRead, items, func(r store.ItemRecords, open bool) bool {
				side, _ := r.NewestDecision(store.GateSide)
				read, _ := r.NewestDecision(store.GateRead)
				return route.ModelReadDue(templates, side, read, r.Outputs, open)
			})
		},
	}
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
