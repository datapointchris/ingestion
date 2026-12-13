// Package note is the model stage that drafts a model read's note where no
// person wrote one: questions for the read to answer, why the item was likely
// saved, how it bears on the owner's current work, a
// summary and a one-line idea, with how sure the draft is. It reads the item's
// title, URL and the opening of its reading parse under the read decision's
// lens, beside that lens's context where a reader is opened for it. It
// dispatches the fleet library's kind ingestion.note.draft.<lens>, one
// definition for each lens, and Kind holds this build's copy of their answer
// schema and inputs.
//
// The read gate queues the draft where a read by a model carries no note, and
// serve's route.AfterDraft decides the read from it once it ends. A draft is a
// model's answer over outsider text, so it stays on the note's output and
// never reaches a decision's note.
package note

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"

	"github.com/datapointchris/ingestion/lens"
	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

const (
	// Capability is the capability of every note task.
	Capability = store.StageNote
	// Producer names the note's outputs, whose version is the version of the
	// output's lens's kind.
	Producer = "note"
	// openingRunes bounds the item's opening that the template quotes.
	openingRunes = 2000
)

// Answer is the model's answer, as answer.schema.json holds it.
type Answer struct {
	route.Draft
	Relation string `json:"relation"`
	Summary  string `json:"summary"`
	Idea     string `json:"idea"`
}

// ReadAnswer checks raw against the kind's answer schema, and decodes it.
func ReadAnswer(raw json.RawMessage) (Answer, error) {
	if err := Kind.Check(raw); err != nil {
		return Answer{}, err
	}
	return DecodeAnswer(raw)
}

// DecodeAnswer decodes a stored answer without checking it against this
// build's schema, which its run's schema checked when it arrived.
func DecodeAnswer(raw json.RawMessage) (Answer, error) {
	var a Answer
	if err := json.Unmarshal(raw, &a); err != nil {
		return Answer{}, fmt.Errorf("decode the note's draft: %w", err)
	}
	return a, nil
}

// NewHandler is the worker handler that drafts each note through port under
// modelstage's dispatch-once protocol. It reads each task's parse through
// client, and its lens's context through contexts. The claim names the kind
// of the read decision's lens, whose library definition names its model and
// effort.
func NewHandler(port modelport.Port, client *worker.Client, contexts lens.Readers, log *slog.Logger) worker.Handler {
	return modelstage.NewHandler(port, modelstage.Stage{
		Name: Capability, Producer: Producer,
		Inputs: func(ctx context.Context, task worker.Task) (map[string]any, error) {
			data, err := opening(ctx, client, contexts, task, log)
			return data.inputs(), err
		},
		KeepKind: keep,
	}, modelstage.Settings{}, log)
}

// promptData is what the kind's template quotes of the item, and the lens's
// context.
type promptData struct {
	MediaType, Title, URL, Opening, Context string
	Truncated                               bool
	Shown, Total                            int
}

// inputs is d as the kind's declared inputs name it. The context is left out
// where it is empty, so the template says that no record of the owner's work
// was found.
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

// opening is the task's item as the kind's template quotes it: its title, the opening
// of its reading parse, and its lens's context, which is empty where no
// reader is opened for the lens or none could be read, and logged on log.
func opening(ctx context.Context, client *worker.Client, contexts lens.Readers, task worker.Task, log *slog.Logger) (promptData, error) {
	parse, err := client.QuotedParse(ctx, task)
	if err != nil {
		return promptData{}, fmt.Errorf("read the parse: %w", err)
	}
	context := contexts.Text(ctx, deref(task.Lens), log.With("task", task.ID))
	text, _ := store.JoinUnits(parse.Units)
	runes := []rune(text)
	data := promptData{
		MediaType: task.MediaType, Title: deref(task.Title), URL: deref(task.URL), Opening: text, Context: context, Total: len(runes),
	}
	if len(runes) > openingRunes {
		data.Opening, data.Truncated, data.Shown = string(runes[:openingRunes]), true, openingRunes
	}
	return data, nil
}

// keep checks the answer against the kind's schema, and logs its counts and
// confidence alone, because a model wrote every field from outsider text.
func keep(_ context.Context, _ worker.Task, _ modelstage.Called, raw json.RawMessage, _ *server.ReportOutput) ([]any, error) {
	a, err := ReadAnswer(raw)
	if err != nil {
		return nil, err
	}
	return []any{"questions", len(a.Questions), "confidence", a.Confidence, "summary_runes", len([]rune(strings.TrimSpace(a.Summary)))}, nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
