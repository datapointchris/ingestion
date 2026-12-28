package topics

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

// NewHandler is the worker handler that runs the stage through port under
// modelstage's dispatch-once protocol, reading each task's parse through
// client. The kind's library row names its model and effort. It keeps an
// answer only where its topics cover that parse, as Answer.Covers decides,
// and fails any other answer. It keeps each guess as the model gave it. A
// later claim may read another label set than the one that the dispatch
// offered, so no claim can check a guess against the prompt's labels.
func NewHandler(port modelport.Port, client *worker.Client, log *slog.Logger) worker.Handler {
	return modelstage.NewHandler(port, modelstage.Stage{
		Name: Capability, Producer: Producer,
		Inputs: func(ctx context.Context, task worker.Task) (map[string]any, error) {
			parse, err := client.QuotedParse(ctx, task)
			if err != nil {
				return nil, fmt.Errorf("read the parse: %w", err)
			}
			return map[string]any{
				"segments": Quote(parse.Extractor, parse.Units), "labels": Offer(task.Labels), "examples": Examples(task.Examples),
			}, nil
		},
		Keep: func(ctx context.Context, task worker.Task, _ modelstage.Called, raw json.RawMessage, _ *server.ReportOutput) ([]any, error) {
			answer, err := ReadAnswer(raw)
			if err != nil {
				return nil, err
			}
			parse, err := client.QuotedParse(ctx, task)
			if err != nil {
				return nil, fmt.Errorf("read the parse that the topics split: %w: %w", modelstage.ErrKeepAgain, err)
			}
			if err := answer.Covers(len(parse.Units)); err != nil {
				return nil, fmt.Errorf("the topics do not hold each unit once, in order: %w", err)
			}
			return []any{"topics", len(answer.Topics), "units", len(parse.Units)}, nil
		},
	}, log)
}

// Segment is one unit of a capture's parse, as the kind's template quotes it:
// its span of the recording, empty for a typed note, and its text. The
// template numbers each from 1.
type Segment struct {
	Span string `json:"span"`
	Text string `json:"text"`
}

// Quote is each segment that the kind's template quotes of the capture whose
// parse by producer is units. A unit's label is its span only where
// producer's labels are spans, as a memo's transcript's are. A typed note's
// labels are its headings, which each unit's text already opens on, so its
// segments quote no span.
func Quote(producer string, units []store.Unit) []Segment {
	spans := extract.LabelMeaningOf(producer) == extract.LabelIsSpan
	segments := make([]Segment, len(units))
	for i, u := range units {
		segments[i] = Segment{Text: u.Text}
		if spans && u.Label != nil {
			segments[i].Span = *u.Label
		}
	}
	return segments
}

// Label is one capture label as the kind's template quotes it: the name that
// a guess answers, and what the owner sorts under it.
type Label struct {
	Name string `json:"name"`
	Help string `json:"help"`
}

// Offer is each label of labels that the kind's template quotes, in order,
// and empty where labels holds none.
func Offer(labels []server.CaptureLabelView) []Label {
	offered := make([]Label, len(labels))
	for i, l := range labels {
		offered[i] = Label{Name: l.Name, Help: l.Help}
	}
	return offered
}

// Example is one topic that the owner sorted before, as the kind's template
// quotes it: the label that the owner gave it and its text.
type Example struct {
	Label string `json:"label"`
	Text  string `json:"text"`
}

// Examples is each sorted part that the claim handed the task, as the kind's
// template quotes it, the most like the capture first, and empty where the
// claim found none.
func Examples(parts []store.SortedPart) []Example {
	examples := make([]Example, len(parts))
	for i, p := range parts {
		examples[i] = Example{Label: p.Label, Text: p.Text}
	}
	return examples
}
