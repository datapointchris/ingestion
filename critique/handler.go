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
	// for where config names neither. Opus at high caught what opus at xhigh
	// caught on the talks it was measured on, at under half the output.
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
		Keep: keep,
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
	text, _ := store.JoinUnits(parse.Units)
	runes := []rune(text)
	data := promptData{
		MediaType: task.MediaType, Title: deref(task.Title), URL: deref(task.URL), Text: text, Total: len(runes),
		Context: contexts.Text(ctx, route.LensFleet, log.With("task", task.ID)),
	}
	if len(runes) > textRunes {
		data.Text, data.Truncated, data.Shown = string(runes[:textRunes]), true, textRunes
	}
	return data, nil
}

// keep checks the answer and logs its category, recommendation and score,
// which ingestion's enums and a number hold, never the model's text.
func keep(_ context.Context, _ worker.Task, _ prompts.Prompt, raw json.RawMessage, _ *server.ReportOutput) ([]any, error) {
	a, err := ReadAnswer(raw)
	if err != nil {
		return nil, err
	}
	return []any{"category", a.Category, "recommendation", a.Recommendation, "score", a.Score, "sections", len(a.Sections)}, nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
