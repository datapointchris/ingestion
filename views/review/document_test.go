package review

import (
	"slices"
	"strings"
	"testing"

	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/extension"
	"github.com/yuin/goldmark/text"

	"github.com/datapointchris/ingestion/critique"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

// A critique's section draws its own headings and code as markdown, nested under the section's
// heading, where the prompt asks for code and tables.
func TestACritiqueSectionDrawsItsMarkdown(t *testing.T) {
	it := item{critique: &critique.Answer{Recommendation: "READ", Score: 8, Category: "technical", Sections: []critique.Section{{
		Heading: "The Actual Lesson",
		Text:    "### 1. A session is a log\n\nEach step records its intent.\n\n```ts\nconst key = `${id}/${seq}`;\n```",
	}}}}

	got := drawnFrom(t, critiqueSection(it))
	if want := []string{"The critique: READ, 8 of 10", "The Actual Lesson", "1. A session is a log"}; !slices.Equal(got.headings, want) {
		t.Errorf("the critique draws headings %q, want %q", got.headings, want)
	}
	if want := [][2]string{{"ts", "const key = `${id}/${seq}`;"}}; !slices.Equal(got.fences, want) {
		t.Errorf("the critique draws fences %q, want %q", got.fences, want)
	}
	if section := critiqueSection(it); !strings.Contains(section, "\n#### 1. A session is a log\n") {
		t.Errorf("the section's own heading is not nested at level 4 in:\n%s", section)
	}
}

// drawnBlocks is what source draws as under GFM, as gotermboard parses it: each heading's words,
// each fenced block's info and code, each list's item count, and each code span's words outside a
// fence.
type drawnBlocks struct {
	headings, markers []string
	fences            [][2]string
	lists             []int
}

func drawnFrom(t *testing.T, source string) drawnBlocks {
	t.Helper()
	src := []byte(source)
	words := func(n ast.Node) string {
		var b strings.Builder
		_ = ast.Walk(n, func(c ast.Node, entering bool) (ast.WalkStatus, error) {
			if s, ok := c.(*ast.Text); ok && entering {
				b.Write(s.Segment.Value(src))
			}
			return ast.WalkContinue, nil
		})
		return b.String()
	}
	var d drawnBlocks
	_ = ast.Walk(goldmark.New(goldmark.WithExtensions(extension.GFM)).Parser().Parse(text.NewReader(src)),
		func(n ast.Node, entering bool) (ast.WalkStatus, error) {
			if !entering {
				return ast.WalkContinue, nil
			}
			switch v := n.(type) {
			case *ast.Heading:
				d.headings = append(d.headings, words(v))
			case *ast.CodeSpan:
				d.markers = append(d.markers, words(v))
			case *ast.List:
				d.lists = append(d.lists, v.ChildCount())
			case *ast.FencedCodeBlock:
				var code strings.Builder
				lines := v.Lines()
				for i := range lines.Len() {
					segment := lines.At(i)
					code.Write(segment.Value(src))
				}
				d.fences = append(d.fences, [2]string{string(v.Language(src)), strings.TrimSuffix(code.String(), "\n")})
			}
			return ast.WalkContinue, nil
		})
	return d
}

func labeled(labels ...string) []store.Unit {
	units := make([]store.Unit, len(labels))
	for i, l := range labels {
		units[i] = store.Unit{N: i + 1, Text: "Words of unit " + strings.Repeat("i", i+1) + "."}
		if l != "" {
			units[i].Label = &l
		}
	}
	return units
}

// A web page's card reads as the page does. Its heading draws as a heading, and each paragraph,
// list item and table row flows under it with no heading of its own. Its code draws as one fenced
// block, which a run of backticks in the code cannot close. A scan finding names its unit by the
// marker that opens the unit in the text. A PDF's pages, which its extractor labels by their
// printed labels, open a heading each, and a memo's spans open their text.
func TestACardDrawsEachUnitAsItsExtractorLabelsIt(t *testing.T) {
	code := "run(\"```\")\n````\n    return bed"
	page := labeled("heading 2", "paragraph", "list item", "list item", "table row", "table row", "code python", "quote", "paragraph")
	page[0].Text, page[6].Text = "Watering", code
	rules, unit := "r1", 7
	parse := server.ParseAnswer{
		Extractor: extract.ArticleTrafilatura.Name, Units: page, RulesVersion: &rules,
		Findings: []server.ParseFinding{{Finding: store.Finding{Rule: "r_command", Severity: "high", Unit: &unit}, Span: "run"}},
	}

	got := drawnFrom(t, unitsText(parse))
	if want := []string{"1 Watering"}; !slices.Equal(got.headings, want) {
		t.Errorf("the page draws headings %q, want %q", got.headings, want)
	}
	if want := [][2]string{{"python", code}}; !slices.Equal(got.fences, want) {
		t.Errorf("the page draws fences %q, want %q", got.fences, want)
	}
	if want := []int{2}; !slices.Equal(got.lists, want) {
		t.Errorf("the page draws lists of %v items, want %v", got.lists, want)
	}
	if want := []string{"1", "2", "3", "4", "5", "6", "7", "8", "9"}; !slices.Equal(got.markers, want) {
		t.Errorf("the page's units open with markers %q, want %q", got.markers, want)
	}
	if found := drawnFrom(t, findingsSection(parse)).markers; !slices.Equal(found, []string{"7"}) {
		t.Errorf("the finding names markers %q, want the code's 7", found)
	}

	pdf := drawnFrom(t, unitsText(server.ParseAnswer{Extractor: extract.PDFText.Name, Units: labeled("xii", "")}))
	if want := []string{"1 · xii", "2"}; !slices.Equal(pdf.headings, want) {
		t.Errorf("a PDF draws headings %q, want one a page %q", pdf.headings, want)
	}
	memo := drawnFrom(t, unitsText(server.ParseAnswer{Extractor: extract.AudioWhisper.Name, Units: labeled("00:00–00:04", "00:04–00:09")}))
	if len(memo.headings) != 0 || !slices.Equal(memo.markers, []string{"1", "2"}) {
		t.Errorf("a memo draws headings %q and markers %q, want none and one a span", memo.headings, memo.markers)
	}
}
