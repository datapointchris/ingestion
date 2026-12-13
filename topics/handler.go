package topics

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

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
// and fails it otherwise.
func NewHandler(port modelport.Port, client *worker.Client, log *slog.Logger) worker.Handler {
	return modelstage.NewHandler(port, modelstage.Stage{
		Name: Capability, Producer: Producer,
		Inputs: func(ctx context.Context, task worker.Task) (map[string]any, error) {
			parse, err := client.QuotedParse(ctx, task)
			if err != nil {
				return nil, fmt.Errorf("read the parse: %w", err)
			}
			return map[string]any{"segments": Quote(parse.Units)}, nil
		},
		KeepKind: func(ctx context.Context, task worker.Task, _ modelstage.Called, raw json.RawMessage, _ *server.ReportOutput) ([]any, error) {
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
	}, modelstage.Settings{}, log)
}

// Segment is one unit of a memo's parse, as the kind's template quotes it:
// its span of the recording and its text. The template numbers each from 1.
type Segment struct {
	Span string `json:"span"`
	Text string `json:"text"`
}

// Quote is each segment that the kind's template quotes of the memo whose
// parse is units.
func Quote(units []store.Unit) []Segment {
	segments := make([]Segment, len(units))
	for i, u := range units {
		segments[i] = Segment{Text: u.Text}
		if u.Label != nil {
			segments[i].Span = *u.Label
		}
	}
	return segments
}
