package anthropic

import (
	"bytes"
	"context"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/datapointchris/ingestion/itemkey"
)

// docsSite is one site whose docs a poll reads.
type docsSite struct {
	// series names the site's entry in a cursor.
	series string
	title  string
	// index is the site's llms-full.txt.
	index string
	// site is who published the pages, the host that serves them.
	site string
	// passOver names each page by its URL that the poll leaves out, because
	// the week's item holds it from another index.
	passOver []string
}

// docsSites are the sites that a poll reads. docs.claude.com's index
// redirects to platform.claude.com's, which serves its pages. The code site's
// changelog page changes with every release and runs past a megabyte. The
// week's item holds the same notes from CHANGELOG.md, so the poll passes it
// over.
var docsSites = []docsSite{
	{
		series: "claude-code-docs", title: "Claude Code docs", site: "code.claude.com",
		index:    "https://code.claude.com/docs/llms-full.txt",
		passOver: []string{"https://code.claude.com/docs/en/changelog"},
	},
	{
		series: "claude-platform-docs", title: "Claude Developer Platform docs", site: "platform.claude.com",
		index: "https://docs.claude.com/llms-full.txt",
	},
}

// docsIndexBytes bounds one site's llms-full.txt, which holds every page of
// its docs in one file, far past publicweb.MaxPageBytes.
const docsIndexBytes = 128 << 20

// docsTypes are the media types that a docs index may answer as.
var docsTypes = []string{"text/plain", "text/markdown"}

// frontMatterLines bounds how far a page's front matter runs before its
// closing line.
const frontMatterLines = 200

// What a read of the docs counts, by the name its log line counts it under.
const (
	// countBaselinePages is a page that a site's first read recorded.
	countBaselinePages = "baseline_pages"
	countPageNew       = "page_new"
	// countPageChanged is a page whose text differs from the last read's.
	countPageChanged = "page_changed"
	// countPageLeft is a page that the last read held and this one does not.
	// It lands nothing.
	countPageLeft = "page_left"
	// countPageRepeated is a second copy of a page in one index, which the
	// poll passes over.
	countPageRepeated = "page_repeated"
	// countPagePassedOver is a page that its site's passOver names.
	countPagePassedOver = "page_passed_over"
)

// docsSiteCursor is one docs site's position.
type docsSiteCursor struct {
	// Week is the ISO week of the poll that last read the site.
	Week string `json:"week"`
	// Pages holds each page that the site's index held at that read, as the
	// id of its URL and the id of its text, as encodePairs writes them.
	Pages string `json:"pages"`
	// Gone holds each page that left the index the same way, so a page that
	// returns unchanged lands nothing.
	Gone string `json:"gone,omitempty"`
}

// docsPage is one page of a site's index.
type docsPage struct {
	url, title string
	// text is the page as the index holds it, from its opening line to the
	// next page's.
	text []byte
	// fronted says that the page opens on front matter, and heading is where
	// its "# " title line sits in text below it, nil where it holds none.
	fronted bool
	heading []int
}

// splitDocs splits an llms-full.txt into its pages, in the index's order,
// and counts each repeated copy of a page, which it passes over. A page opens
// in one of two layouts:
//
//   - its "# " title, with a "Source: <url>" line under it, as Claude Code's
//     docs write each page
//   - front matter, a "---" line, a "title:" line and a "url:" line, closed
//     by "---", with the page's "# " title below it, as the Claude Developer
//     Platform's docs write each page
//
// Whatever comes before the first page, such as the index's own title, is no
// page. Neither is what withoutScaffolding cuts from a page's end.
func splitDocs(body []byte) (pages []docsPage, repeated int) {
	var starts []int
	for i := 0; i <= len(body); {
		starts = append(starts, i)
		next := bytes.IndexByte(body[i:], '\n')
		if next < 0 {
			break
		}
		i += next + 1
	}
	line := func(i int) []byte {
		end := len(body)
		if i+1 < len(starts) {
			end = starts[i+1] - 1
		}
		return bytes.TrimRight(body[starts[i]:end], "\r")
	}
	n := len(starts)
	// An opening's line is its first, and last its last, which no cut of
	// scaffolding reaches.
	type opening struct {
		line, last, heading int
		page                docsPage
	}
	var openings []opening
	for i := 0; i < n; i++ {
		l := line(i)
		switch {
		case bytes.HasPrefix(l, []byte("# ")) && i+1 < n && bytes.HasPrefix(line(i+1), []byte("Source: ")):
			openings = append(openings, opening{line: i, last: i + 1, heading: -1, page: docsPage{
				url: string(bytes.TrimSpace(line(i + 1)[len("Source: "):])), title: string(bytes.TrimSpace(l[2:])),
			}})
			i++
		case isRule(l) && i+1 < n && bytes.HasPrefix(line(i+1), []byte("title: ")):
			url, title, closing := "", "", -1
			for j := i + 1; j < n && j <= i+frontMatterLines; j++ {
				lj := line(j)
				if isRule(lj) {
					closing = j
					break
				}
				if v, ok := bytes.CutPrefix(lj, []byte("url: ")); ok {
					url = unquote(v)
				}
				if v, ok := bytes.CutPrefix(lj, []byte("title: ")); ok && title == "" {
					title = unquote(v)
				}
			}
			if closing < 0 || url == "" {
				continue
			}
			o := opening{line: i, last: closing, heading: -1, page: docsPage{url: url, title: title, fronted: true}}
			k := closing + 1
			for k < n && len(bytes.TrimSpace(line(k))) == 0 {
				k++
			}
			if k < n && bytes.HasPrefix(line(k), []byte("# ")) {
				o.heading, o.last, o.page.title = k, k, string(bytes.TrimSpace(line(k)[2:]))
			}
			openings = append(openings, o)
			i = closing
		}
	}
	seen := map[string]bool{}
	for x, o := range openings {
		end := len(body)
		if x+1 < len(openings) {
			end = starts[openings[x+1].line]
		}
		from := starts[o.line]
		p := o.page
		p.text = withoutScaffolding(body[from:end], starts[o.last]-from+len(line(o.last)), x == len(openings)-1)
		if o.heading >= 0 {
			p.heading = []int{starts[o.heading] - from, starts[o.heading] - from + len(line(o.heading))}
		}
		if seen[p.url] {
			repeated++
			continue
		}
		seen[p.url] = true
		pages = append(pages, p)
	}
	return pages, repeated
}

// withoutScaffolding is a page's text without what the index writes after
// the page rather than in it. Those are the headings of the index's next
// section, which run up to the next page's opening, and on the last page
// the index's footer: a "---" line followed by "Name: value" lines alone,
// such as the time the index was generated. floor is where the page's
// opening ends, and nothing at or before it is cut.
func withoutScaffolding(text []byte, floor int, last bool) []byte {
	text = bytes.TrimRight(text, " \t\r\n")
	if last {
		footer := false
		for end := len(text); end > floor; {
			start := bytes.LastIndexByte(text[:end], '\n') + 1
			if start <= floor {
				break
			}
			l := bytes.TrimRight(text[start:end], "\r")
			if isRule(l) {
				if footer {
					text = bytes.TrimRight(text[:start], " \t\r\n")
				}
				break
			}
			if len(bytes.TrimSpace(l)) > 0 {
				if !footerLine.Match(l) {
					break
				}
				footer = true
			}
			end = start - 1
		}
	}
	for {
		start := bytes.LastIndexByte(text, '\n') + 1
		if start <= floor || !isHeading(bytes.TrimRight(text[start:], "\r")) {
			return text
		}
		text = bytes.TrimRight(text[:start], " \t\r\n")
	}
}

// footerLine is a line of an index's footer, such as "Total pages included: 965".
var footerLine = regexp.MustCompile(`^[A-Z][A-Za-z ]*: \S`)

// isHeading says that line is an ATX heading and nothing else.
func isHeading(line []byte) bool {
	hashes := len(line) - len(bytes.TrimLeft(line, "#"))
	return hashes >= 1 && hashes <= 6 && (hashes == len(line) || line[hashes] == ' ' || line[hashes] == '\t')
}

func isRule(line []byte) bool { return string(bytes.TrimSpace(line)) == "---" }

// unquote is a front matter value, without the quotes that YAML may wrap it
// in.
func unquote(v []byte) string {
	s := strings.TrimSpace(string(v))
	if u, err := strconv.Unquote(s); err == nil && strings.HasPrefix(s, `"`) {
		return u
	}
	if len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'' {
		return strings.ReplaceAll(s[1:len(s)-1], "''", "'")
	}
	return s
}

// body is the page as a week's item quotes it, under a heading of the
// page's title. A page that opens on its "# " title and "Source:" line loses
// those two lines. One that opens on front matter keeps the front matter and
// loses its title line.
func (p docsPage) body() string {
	switch {
	case !p.fronted:
		_, rest, _ := strings.Cut(string(p.text), "\n")
		_, rest, _ = strings.Cut(rest, "\n")
		return strings.TrimSpace(rest)
	case p.heading == nil:
		return strings.TrimSpace(string(p.text))
	}
	front := bytes.TrimRight(p.text[:p.heading[0]], " \t\r\n")
	rest := bytes.TrimLeft(p.text[p.heading[1]:], "\r\n")
	return strings.TrimSpace(string(front) + "\n\n" + string(rest))
}

// readDocsSite reads site's index and answers the site's next position. Where
// known says that last holds an earlier read, it also answers each page that
// is new since that read, and how many pages changed their text. A page that
// left the index counts as neither, and so does one that returns unchanged.
func (p Poller) readDocsSite(ctx context.Context, site docsSite, last docsSiteCursor, known bool, now time.Time, counts map[string]int,
) (next docsSiteCursor, added []docsPage, changed int, err error) {
	body, err := p.read(ctx, site.index, docsIndexBytes, docsTypes...)
	if err != nil {
		return docsSiteCursor{}, nil, 0, fmt.Errorf("%s: %w", site.site, err)
	}
	pages, repeated := splitDocs(body)
	if len(pages) == 0 {
		return docsSiteCursor{}, nil, 0, fmt.Errorf("%s: %s holds no page in either layout that the poll reads", site.site, site.index)
	}
	counts[countPageRepeated] += repeated
	pages = slices.DeleteFunc(pages, func(pg docsPage) bool {
		passed := slices.Contains(site.passOver, pg.url)
		if passed {
			counts[countPagePassedOver]++
		}
		return passed
	})
	current := make(map[id]id, len(pages))
	for _, pg := range pages {
		current[idOf([]byte(pg.url))] = idOf(pg.text)
	}
	week := itemkey.ISOWeek(now)
	if !known {
		counts[countBaselinePages] += len(pages)
		return docsSiteCursor{Week: week, Pages: encodePairs(current)}, nil, 0, nil
	}
	held, err := decodePairs(last.Pages)
	if err != nil {
		return docsSiteCursor{}, nil, 0, fmt.Errorf("%s: %w", site.site, err)
	}
	gone := map[id]id{}
	if last.Gone != "" {
		if gone, err = decodePairs(last.Gone); err != nil {
			return docsSiteCursor{}, nil, 0, fmt.Errorf("%s: %w", site.site, err)
		}
	}
	for _, pg := range pages {
		page := idOf([]byte(pg.url))
		was, ok := held[page]
		if !ok {
			was, ok = gone[page]
		}
		delete(gone, page)
		switch {
		case !ok:
			added = append(added, pg)
		case was != current[page]:
			changed++
		}
	}
	for page, text := range held {
		if _, ok := current[page]; !ok {
			gone[page] = text
			counts[countPageLeft]++
		}
	}
	counts[countPageNew] += len(added)
	counts[countPageChanged] += changed
	next = docsSiteCursor{Week: week, Pages: encodePairs(current)}
	if len(gone) > 0 {
		next.Gone = encodePairs(gone)
	}
	return next, added, changed, nil
}

// newPage is a docs page that is new to its site's index.
type newPage struct {
	site docsSite
	page docsPage
}

// writeNewPages writes the section of a week's item that holds each new docs
// page's opening, up to bound characters, under its title.
func writeNewPages(b *strings.Builder, pages []newPage, bound int) {
	fmt.Fprintf(b, "\n## New docs pages\n\nEach page's opening, up to %d characters. The rest is at the page's URL.\n", bound)
	for _, n := range pages {
		fmt.Fprintf(b, "\n### %s\n\n%s, %s\n\n%s\n", n.page.title, n.site.title, n.page.url, opening(n.page.body(), bound))
	}
}
