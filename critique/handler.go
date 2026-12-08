package critique

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/datapointchris/ingestion/lens"
	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/prompts"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

const (
	// DefaultModel and DefaultEffort are what the critique's run is asked
	// for where config names neither.
	DefaultModel  = "claude-opus-5-5"
	DefaultEffort = "high"
	// textRunes bounds the item's text that the prompt quotes.
	textRunes = 240_000
)

// NewHandler is the worker handler that critiques each task's item through
// port under modelstage's dispatch-once protocol. It reads the parse that the
// claim named through client, and the fleet lens's context, the owner's
// current work, through contexts.
func NewHandler(port modelport.Port, client *worker.Client, contexts lens.Readers, settings modelstage.Settings, log *slog.Logger) worker.Handler {
	settings.Model, settings.Effort = cmp.Or(settings.Model, DefaultModel), cmp.Or(settings.Effort, DefaultEffort)
	return modelstage.NewHandler(port, modelstage.Stage{
		Name: Capability, Producer: Producer,
		Prompt: func(worker.Task) (prompts.Prompt, error) { return prompts.Critique, nil },
		Data: func(ctx context.Context, task worker.Task) (any, error) {
			return read(ctx, client, contexts, task, log)
		},
		Keep: func(ctx context.Context, task worker.Task, _ prompts.Prompt, raw json.RawMessage, out *server.ReportOutput) ([]any, error) {
			return keep(ctx, client, task, raw, out)
		},
	}, settings, log)
}

// promptData is what the prompt quotes of the item, and the owner's current
// work.
type promptData struct {
	MediaType, Title, URL, Text, Context string
	Truncated                            bool
	Shown, Total                         int
}

// read is the task's item as the prompt quotes it: its title, and the text of
// the reading parse that the claim named up to textRunes, beside the fleet
// lens's context, which is empty where no reader is opened or none could be
// read.
func read(ctx context.Context, client *worker.Client, contexts lens.Readers, task worker.Task, log *slog.Logger) (promptData, error) {
	parse, err := client.QuotedParse(ctx, task)
	if err != nil {
		return promptData{}, fmt.Errorf("read the parse: %w", err)
	}
	text, read := cut(parse.Units)
	data := promptData{
		MediaType: task.MediaType, Title: deref(task.Title), URL: deref(task.URL), Text: text, Total: read.Total,
		Context: contexts.Text(ctx, route.LensFleet, log.With("task", task.ID)),
	}
	if read.Shown < read.Total {
		data.Truncated, data.Shown = true, read.Shown
	}
	return data, nil
}

// cut is the text of units that the prompt quotes, at most textRunes of it,
// and how much of the whole that is.
func cut(units []store.Unit) (string, Read) {
	text, _ := store.JoinUnits(units)
	runes := []rune(text)
	if len(runes) <= textRunes {
		return text, Read{Shown: len(runes), Total: len(runes)}
	}
	return string(runes[:textRunes]), Read{Shown: textRunes, Total: len(runes)}
}

// keep checks the answer and logs its category, recommendation and score,
// which ingestion's enums and a number hold, never the model's text. Where
// the prompt quoted only the opening of the parse, the kept answer says how
// much it read, so the card can say so.
func keep(ctx context.Context, client *worker.Client, task worker.Task, raw json.RawMessage, out *server.ReportOutput) ([]any, error) {
	a, err := ReadAnswer(raw)
	if err != nil {
		return nil, err
	}
	parse, err := client.QuotedParse(ctx, task)
	if err != nil {
		return nil, fmt.Errorf("read the parse that the critique read: %w: %w", modelstage.ErrKeepAgain, err)
	}
	logged := []any{"category", a.Category, "recommendation", a.Recommendation, "score", a.Score, "sections", len(a.Sections)}
	if _, read := cut(parse.Units); read.Shown < read.Total {
		a.Read = &read
		if out.Answer, err = json.Marshal(a); err != nil {
			return nil, fmt.Errorf("encode the critique's answer: %w", err)
		}
		logged = append(logged, "shown", read.Shown, "total", read.Total)
	}
	return logged, nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
