package extract

import (
	"context"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

// MediaTypeMarkdown is a markdown document's media type.
const MediaTypeMarkdown = "text/markdown"

// MarkdownSections parses a markdown document into one unit per ATX heading:
// the heading's line and every line below it up to the next heading, labeled
// by the heading's text. The text before the first heading is one unit with
// no label. A line inside a fenced code block is code, so a shell comment
// there opens no section. Each unit keeps its heading's line, so the parse's
// text reads as the document does.
var MarkdownSections = Extractor{
	Name: "markdown-sections", Version: "1", MediaType: MediaTypeMarkdown,
	Extract: func(_ context.Context, body io.Reader) (Read, error) {
		raw, err := io.ReadAll(body)
		if err != nil {
			return Read{}, err
		}
		if !utf8.Valid(raw) {
			return Read{}, fmt.Errorf("the document is not UTF-8")
		}
		return Read{Units: markdownSections(strings.ReplaceAll(string(raw), "\r\n", "\n"))}, nil
	},
}

func markdownSections(doc string) []Unit {
	var units []Unit
	var label *string
	var section []string
	flush := func() {
		if text := strings.TrimSpace(strings.Join(section, "\n")); text != "" {
			units = append(units, Unit{Label: label, Text: text})
		}
	}
	fence := ""
	for line := range strings.SplitSeq(doc, "\n") {
		if fence == "" {
			if heading, ok := atxHeading(line); ok {
				flush()
				label, section = nil, nil
				if heading != "" {
					label = &heading
				}
			}
		}
		fence = fenced(line, fence)
		section = append(section, line)
	}
	flush()
	return units
}

// atxHeading is line's text where line is an ATX heading, as CommonMark reads
// one: up to three spaces, one to six #, then a space or the line's end, with
// any closing run of # dropped.
func atxHeading(line string) (string, bool) {
	rest := strings.TrimLeft(line, " ")
	if len(line)-len(rest) > 3 {
		return "", false
	}
	text := strings.TrimLeft(rest, "#")
	if level := len(rest) - len(text); level < 1 || level > 6 {
		return "", false
	}
	if text != "" && text[0] != ' ' && text[0] != '\t' {
		return "", false
	}
	text = strings.TrimSpace(text)
	if closed := strings.TrimRight(text, "#"); closed == "" || strings.HasSuffix(closed, " ") || strings.HasSuffix(closed, "\t") {
		text = strings.TrimSpace(closed)
	}
	return text, true
}

// fenced is the fence that holds the line after line: open, the run of
// backticks or tildes that opened a code block, and "" outside one.
func fenced(line, open string) string {
	rest := strings.TrimLeft(line, " ")
	if len(line)-len(rest) > 3 {
		return open
	}
	for _, mark := range []string{"`", "~"} {
		run := rest[:len(rest)-len(strings.TrimLeft(rest, mark))]
		switch {
		case len(run) < 3:
		case open == "" && (mark == "~" || !strings.Contains(rest[len(run):], "`")):
			return run
		case open != "" && open[0] == run[0] && len(run) >= len(open) && strings.TrimSpace(rest[len(run):]) == "":
			return ""
		}
	}
	return open
}
