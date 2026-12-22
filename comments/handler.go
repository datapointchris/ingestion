package comments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/worker"
)

// clipRunes bounds each comment that the template quotes, so the prompt stays
// a size that a small model reads whole however many comments ypl answers.
const clipRunes = 400

// NewHandler is the worker handler that reads each task's item's comments
// through the reader that readers opens for its media type, and asks port
// what they say under modelstage's dispatch-once protocol. The kind's library
// row names its model and effort. A worker opens it only where it holds a
// model port and a reader.
func NewHandler(port modelport.Port, readers Readers, log *slog.Logger) worker.Handler {
	return modelstage.NewHandler(port, modelstage.Stage{
		Name: Capability, Producer: Producer,
		Inputs: func(ctx context.Context, task worker.Task) (map[string]any, error) {
			data, err := quoted(ctx, readers, task)
			return data.inputs(), err
		},
		Keep: keep,
	}, log)
}

// promptData is what the kind's template quotes: the item's title and URL,
// and each comment, which the template numbers from 1.
type promptData struct {
	Title, URL string
	Comments   []quotedThread
	Clipped    bool
	ClipRunes  int
}

type quotedThread struct {
	Text  string `json:"text"`
	Likes int64  `json:"likes"`
}

// inputs is d as the kind's declared inputs name it.
func (d promptData) inputs() map[string]any {
	return map[string]any{"title": d.Title, "url": d.URL, "comments": d.Comments, "clipped": d.Clipped, "clip_runes": d.ClipRunes}
}

// quoted reads the task's item's comments and quotes them. An item whose
// comments are off or empty fails its task, marked modelport.ErrRefused, so
// no model is asked about nothing, and the card says why. So does an item that
// the source refuses for good, and one whose read the source failed on
// readAttempts claims. Any other failed read tries again after a backoff.
func quoted(ctx context.Context, readers Readers, task worker.Task) (promptData, error) {
	reader, ok := readers[task.MediaType]
	if !ok {
		return promptData{}, fmt.Errorf("%w: this worker reads the comments of no %s", modelport.ErrRefused, task.MediaType)
	}
	read, err := reader.Comments(ctx, deref(task.ItemKey))
	if err != nil {
		if task.Attempts >= readAttempts && !errors.Is(err, ErrSourceWaits) && !errors.Is(err, modelport.ErrRefused) {
			err = fmt.Errorf("%w after %d claims: %w", modelport.ErrRefused, task.Attempts, err)
		}
		return promptData{}, fmt.Errorf("read the item's comments: %w", err)
	}
	switch {
	case read.Disabled:
		return promptData{}, fmt.Errorf("%w: the item's owner turned its comments off", modelport.ErrRefused)
	case len(read.Threads) == 0:
		return promptData{}, fmt.Errorf("%w: the item holds no comments yet", modelport.ErrRefused)
	}
	data := promptData{Title: deref(task.Title), URL: deref(task.URL), ClipRunes: clipRunes}
	for _, t := range read.Threads {
		text := []rune(strings.Join(strings.Fields(t.Text), " "))
		if len(text) > clipRunes {
			text, data.Clipped = text[:clipRunes], true
		}
		data.Comments = append(data.Comments, quotedThread{Text: string(text), Likes: t.Likes})
	}
	return data, nil
}

// keep checks the answer against its schema, and logs its tone and counts
// alone, because a model wrote every other field over strangers' text.
func keep(_ context.Context, _ worker.Task, _ modelstage.Called, raw json.RawMessage, _ *server.ReportOutput) ([]any, error) {
	a, err := ReadAnswer(raw)
	if err != nil {
		return nil, err
	}
	return []any{"tone", a.Tone, "praise", len(a.Praise), "criticism", len(a.Criticism)}, nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
