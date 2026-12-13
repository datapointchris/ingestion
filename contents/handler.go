package contents

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"regexp"
	"strings"

	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

const (
	// frontPages is how many PDF pages at a book's front are read for its
	// contents pages, and quoted where none looks like one. A run of
	// contents pages that reaches its last page is read on past it.
	frontPages = 30
	// numberedShare and numberedLeast are the least share and count of a
	// page's lines ending in a number that make it look like a contents
	// page.
	numberedShare = 0.3
	numberedLeast = 3
)

// endsInNumber is a line that ends in a digit, as a contents entry's page
// number does.
var endsInNumber = regexp.MustCompile(`\d\s*$`)

// NewHandler is the worker handler that runs the stage through port under
// modelstage's dispatch-once protocol, reading each task's parse through
// client. The kind's library row names its model and effort.
func NewHandler(port modelport.Port, client *worker.Client, log *slog.Logger) worker.Handler {
	return modelstage.NewHandler(port, modelstage.Stage{
		Name: Capability, Producer: Producer,
		Inputs: func(ctx context.Context, task worker.Task) (map[string]any, error) {
			parse, err := client.QuotedParse(ctx, task)
			if err != nil {
				return nil, fmt.Errorf("read the parse: %w", err)
			}
			return Quote(deref(task.Title), parse.Units).inputs(), nil
		},
		KeepKind: func(_ context.Context, _ worker.Task, _ modelstage.Called, raw json.RawMessage, _ *server.ReportOutput) ([]any, error) {
			answer, err := ReadAnswer(raw)
			if err != nil {
				return nil, err
			}
			return []any{"entries", len(answer.Entries)}, nil
		},
	}, modelstage.Settings{}, log)
}

// Quoted is what the kind's template quotes of a book.
type Quoted struct {
	Title string
	Pages int
	// ContentsPages says the quoted pages look like contents pages, and
	// false that they are the book's first Shown pages.
	ContentsPages bool
	Shown         int
	Quoted        []QuotedPage
}

// QuotedPage is one page that the kind's template quotes, by its PDF page.
type QuotedPage struct {
	Page int    `json:"page"`
	Text string `json:"text"`
}

// inputs is q as the kind's declared inputs name it.
func (q Quoted) inputs() map[string]any {
	return map[string]any{
		"title": q.Title, "pdf_pages": q.Pages, "contents_pages": q.ContentsPages, "shown": q.Shown, "quoted_pages": q.Quoted,
	}
}

// Quote is what the kind's template quotes of the book called title whose
// positional parse is units: its contents pages, or its first frontPages pages
// where none looks like one.
func Quote(title string, units []store.Unit) Quoted {
	data := Quoted{Title: title, Pages: len(units)}
	pages := ContentsPages(units)
	data.ContentsPages = len(pages) > 0
	if !data.ContentsPages {
		for n := 1; n <= min(frontPages, len(units)); n++ {
			pages = append(pages, n)
		}
	}
	data.Quoted = []QuotedPage{}
	for _, n := range pages {
		data.Quoted = append(data.Quoted, QuotedPage{Page: n, Text: units[n-1].Text})
	}
	data.Shown = len(pages)
	return data
}

// ContentsPages are the PDF pages of units that look like contents pages:
// at least numberedLeast of their lines, and numberedShare of them, end in a
// number. It reads the first frontPages pages, and each page after them that
// follows one it kept.
func ContentsPages(units []store.Unit) []int {
	var pages []int
	for i := range units {
		if i >= frontPages && (len(pages) == 0 || pages[len(pages)-1] != i) {
			break
		}
		lines, numbered := 0, 0
		for line := range strings.SplitSeq(units[i].Text, "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			lines++
			if endsInNumber.MatchString(line) {
				numbered++
			}
		}
		if numbered >= numberedLeast && float64(numbered) >= numberedShare*float64(lines) {
			pages = append(pages, i+1)
		}
	}
	return pages
}
