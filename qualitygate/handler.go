package qualitygate

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/lens"
	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

const (
	// openingRunes bounds the item's opening that the prompt quotes.
	openingRunes = 2000
	// FitLens is the lens whose context the fit weighs an item against. A
	// model read takes its side as its lens, and the fleet side's lens holds
	// the owner's work under way.
	FitLens = connectors.SideFleet
)

// NewHandler is the worker handler that runs the gate through port under
// modelstage's dispatch-once protocol, reading each task's parse through
// client and FitLens's context through contexts. The kind's library row names
// its model and effort.
func NewHandler(port modelport.Port, client *worker.Client, contexts lens.Readers, log *slog.Logger) worker.Handler {
	return newHandler(Capability, port, client, contexts, log)
}

// NewArmHandler is the worker handler that runs the arm's tasks the same way.
// Each asks for the model that its task names.
func NewArmHandler(port modelport.Port, client *worker.Client, contexts lens.Readers, log *slog.Logger) worker.Handler {
	return newHandler(ArmCapability, port, client, contexts, log)
}

func newHandler(stage string, port modelport.Port, client *worker.Client, contexts lens.Readers, log *slog.Logger) worker.Handler {
	if log == nil {
		log = slog.Default()
	}
	return modelstage.NewHandler(port, modelstage.Stage{
		Name: stage, Producer: Producer,
		Inputs: func(ctx context.Context, task worker.Task) (map[string]any, error) {
			data, err := opening(ctx, client, contexts, task, log)
			return data.inputs(), err
		},
		KeepKind: keep,
	}, modelstage.Settings{}, log)
}

// promptData is what the kind's template quotes of the item, and the owner's
// current work, which is empty where no reader is opened for FitLens.
type promptData struct {
	MediaType, Title, URL, Opening, Context string
	Truncated                               bool
	Shown, Total                            int
}

// inputs is data as the kind's declared inputs name it. The context is left
// out where it is empty, so the template says that no record of the owner's
// work was found.
func (d promptData) inputs() map[string]any {
	in := map[string]any{
		"title": d.Title, "url": d.URL, "media_type": d.MediaType, "opening": d.Opening,
		"truncated": d.Truncated, "shown": d.Shown, "total": d.Total,
	}
	if d.Context != "" {
		in["context"] = d.Context
	}
	return in
}

// opening is the task's item as the prompt quotes it: its title, the opening
// of the reading parse that the claim named, and FitLens's context, which a
// read that fails leaves as the last read or empty, logged on log.
func opening(ctx context.Context, client *worker.Client, contexts lens.Readers, task worker.Task, log *slog.Logger) (promptData, error) {
	parse, err := client.QuotedParse(ctx, task)
	if err != nil {
		return promptData{}, fmt.Errorf("read the parse: %w", err)
	}
	text, _ := store.JoinUnits(parse.Units)
	runes := []rune(text)
	data := promptData{
		MediaType: task.MediaType, Title: deref(task.Title), URL: deref(task.URL), Opening: text, Total: len(runes),
		Context: contexts.Text(ctx, FitLens, log.With("task", task.ID)),
	}
	if len(runes) > openingRunes {
		data.Opening, data.Truncated, data.Shown = string(runes[:openingRunes]), true, openingRunes
	}
	return data, nil
}

// keep keeps the answer's quality, fit and side guess in the output's own
// columns, and logs them with the verdict.
func keep(_ context.Context, _ worker.Task, _ modelstage.Called, raw json.RawMessage, out *server.ReportOutput) ([]any, error) {
	answer, err := ReadAnswer(raw)
	if err != nil {
		return nil, err
	}
	out.Quality, out.Fit, out.SideGuess, out.SideConfidence = &answer.Quality, answer.Fit, &answer.Side, &answer.SideConfidence
	fit := "none"
	if answer.Fit != nil {
		fit = fmt.Sprint(*answer.Fit)
	}
	return []any{"verdict", answer.Verdict, "quality", answer.Quality, "category", answer.Category, "fit", fit, "side", answer.Side, "side_confidence", answer.SideConfidence}, nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
