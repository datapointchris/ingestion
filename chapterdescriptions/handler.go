package chapterdescriptions

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/prompts"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

const (
	// DefaultModel and DefaultEffort are what the stage's run is asked for
	// where config names neither. A dispatch service may refuse an effort
	// below medium.
	DefaultModel  = "haiku"
	DefaultEffort = "medium"
	// openingPages is how many of a chapter's first PDF pages the prompt
	// quotes, where the book's chapters fit under quotedPagesMost.
	openingPages = 3
	// quotedPagesMost bounds the pages that one call quotes. A book with more
	// chapters than it allows at openingPages each quotes fewer pages of each,
	// and at least one.
	quotedPagesMost = 150
	// pageRunes bounds one quoted page, so a page of extracted noise cannot
	// crowd out the rest.
	pageRunes = 4000
	// headingsMost bounds the headings quoted of one chapter.
	headingsMost = 40
)

// NewHandler is the worker handler that runs the stage through port under
// modelstage's dispatch-once protocol, reading each task's parse through
// client.
func NewHandler(port modelport.Port, client *worker.Client, settings modelstage.Settings, log *slog.Logger) worker.Handler {
	settings.Model, settings.Effort = cmp.Or(settings.Model, DefaultModel), cmp.Or(settings.Effort, DefaultEffort)
	return modelstage.NewHandler(port, modelstage.Stage{
		Name: Capability, Producer: Producer,
		Prompt: func(worker.Task) (prompts.Prompt, error) { return prompts.ChapterDescriptions, nil },
		Data: func(ctx context.Context, task worker.Task) (any, error) {
			if len(task.Chapters) == 0 {
				return nil, fmt.Errorf("%w: the book's newest sections name no chapter to describe", modelport.ErrRefused)
			}
			parse, err := client.QuotedParse(ctx, task)
			if err != nil {
				return nil, fmt.Errorf("read the parse: %w", err)
			}
			title := ""
			if task.Title != nil {
				title = *task.Title
			}
			return Quote(title, task.Chapters, parse.Units), nil
		},
		Keep: func(_ context.Context, task worker.Task, _ prompts.Prompt, raw json.RawMessage, _ *server.ReportOutput) ([]any, error) {
			answer, err := ReadAnswer(raw)
			if err != nil {
				return nil, err
			}
			missing, err := answer.Covers(task.Chapters)
			if err != nil {
				return nil, err
			}
			return []any{"chapters", len(task.Chapters), "described", len(answer.Chapters), "left_out", missing}, nil
		},
	}, settings, log)
}

// PromptData is what the prompt quotes of a book.
type PromptData struct {
	Book     string
	Chapters []QuotedChapter
}

// QuotedChapter is one chapter as the prompt quotes it.
type QuotedChapter struct {
	Number   int
	Title    string
	Headings []string
	Pages    []QuotedPage
}

// QuotedPage is one page that the prompt quotes, by its PDF page.
type QuotedPage struct {
	Page int
	Text string
}

// Quote is what the prompt quotes of the book called title whose positional
// parse is units: each chapter's number, title and headings, and its first
// pages, openingPages of each where the chapters fit under quotedPagesMost.
func Quote(title string, chapters []store.ChapterOutline, units []store.Unit) PromptData {
	each := max(1, min(openingPages, quotedPagesMost/max(1, len(chapters))))
	data := PromptData{Book: title}
	for _, c := range chapters {
		q := QuotedChapter{Number: c.Number, Title: c.Title, Headings: c.Headings[:min(len(c.Headings), headingsMost)]}
		for n := c.PDFPageStart; n <= min(c.PDFPageEnd, c.PDFPageStart+each-1, len(units)); n++ {
			if n >= 1 {
				q.Pages = append(q.Pages, QuotedPage{Page: n, Text: cut(units[n-1].Text, pageRunes)})
			}
		}
		data.Chapters = append(data.Chapters, q)
	}
	return data
}

// cut is text up to its first most runes.
func cut(text string, most int) string {
	runes := []rune(text)
	if len(runes) <= most {
		return text
	}
	return string(runes[:most])
}
