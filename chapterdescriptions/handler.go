package chapterdescriptions

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"unicode/utf8"

	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

const (
	// openingPages is how many of a chapter's first PDF pages the template
	// quotes at most.
	openingPages = 3
	// pageRunes bounds one quoted page, so a page of extracted noise cannot
	// crowd out the rest.
	pageRunes = 4000
	// quotedRunesMost bounds the page text of one call, about 80k tokens. Each
	// chapter takes an even share of it, so a book of many chapters quotes
	// less of each, and the call stays inside the model's window.
	quotedRunesMost = 300_000
	// headingsMost bounds the headings quoted of one chapter, and
	// headingsAllMost those of one call, shared evenly in the same way.
	headingsMost    = 40
	headingsAllMost = 2000
)

// NewHandler is the worker handler that runs the stage through port under
// modelstage's dispatch-once protocol, reading each task's parse through
// client. The kind's library row names its model and effort.
func NewHandler(port modelport.Port, client *worker.Client, log *slog.Logger) worker.Handler {
	return modelstage.NewHandler(port, modelstage.Stage{
		Name: Capability, Producer: Producer,
		Inputs: func(ctx context.Context, task worker.Task) (map[string]any, error) {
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
			return Quote(title, task.Chapters, parse.Units).inputs(), nil
		},
		KeepKind: func(_ context.Context, task worker.Task, _ modelstage.Called, raw json.RawMessage, _ *server.ReportOutput) ([]any, error) {
			answer, err := ReadAnswer(raw)
			if err != nil {
				return nil, err
			}
			left, stray := answer.Covers(task.Chapters)
			if len(left) > 0 {
				return nil, fmt.Errorf("the answer leaves %d of the %d chapters undescribed, starting with chapter %d",
					len(left), len(task.Chapters), left[0])
			}
			return []any{"chapters", len(task.Chapters), "stray", stray}, nil
		},
	}, modelstage.Settings{}, log)
}

// Quoted is what the kind's template quotes of a book.
type Quoted struct {
	Book     string
	Chapters []QuotedChapter
}

// inputs is q as the kind's declared inputs name it.
func (q Quoted) inputs() map[string]any {
	return map[string]any{"book": q.Book, "chapters": q.Chapters}
}

// QuotedChapter is one chapter as the kind's template quotes it.
type QuotedChapter struct {
	ID       string       `json:"id"`
	Title    string       `json:"title"`
	Headings []string     `json:"headings"`
	Pages    []QuotedPage `json:"pages"`
}

// QuotedPage is one page that the kind's template quotes, by its PDF page.
type QuotedPage struct {
	Page int    `json:"page"`
	Text string `json:"text"`
}

// Quote is what the kind's template quotes of the book called title whose
// positional parse is units. It quotes each chapter's number, title and
// headings, and the start of its first openingPages pages. Each chapter's
// pages share an even part of quotedRunesMost, and its headings an even part
// of headingsAllMost.
func Quote(title string, chapters []store.ChapterOutline, units []store.Unit) Quoted {
	n := max(1, len(chapters))
	runes, headings := min(openingPages*pageRunes, quotedRunesMost/n), max(1, min(headingsMost, headingsAllMost/n))
	data := Quoted{Book: title, Chapters: []QuotedChapter{}}
	for _, c := range chapters {
		q := QuotedChapter{ID: ChapterID(c.Number), Title: c.Title, Headings: c.Headings[:min(len(c.Headings), headings)], Pages: []QuotedPage{}}
		left := runes
		for page := max(1, c.PDFPageStart); page <= min(c.PDFPageEnd, c.PDFPageStart+openingPages-1, len(units)) && left > 0; page++ {
			text := cut(units[page-1].Text, min(pageRunes, left))
			left -= utf8.RuneCountInString(text)
			q.Pages = append(q.Pages, QuotedPage{Page: page, Text: text})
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
