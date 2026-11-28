package anthropic

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/polling"
	"github.com/datapointchris/ingestion/server"
)

// docsSite is one site whose docs a docs connector reads.
type docsSite struct {
	// series names a week of the site's pages in its item's key, and the
	// site's entry in a cursor.
	series string
	title  string
	// index is the site's llms-full.txt, and home the page its docs open on.
	index, home string
	// site is who published the pages, the host that serves them.
	site string
	// passOver names each page by its URL that the poll leaves out, because another index lands it.
	passOver []string
}

// docsSites are the sites that a docs connector reads. docs.claude.com's
// index redirects to platform.claude.com's, which serves its pages. The code
// site's changelog page changes with every release and runs past a megabyte.
// The releases index lands the same notes from CHANGELOG.md, so the docs poll
// passes it over.
var docsSites = []docsSite{
	{
		series: "claude-code-docs", title: "Claude Code docs", site: "code.claude.com",
		index: "https://code.claude.com/docs/llms-full.txt", home: "https://code.claude.com/docs",
		passOver: []string{"https://code.claude.com/docs/en/changelog"},
	},
	{
		series: "claude-platform-docs", title: "Claude Developer Platform docs", site: "platform.claude.com",
		index: "https://docs.claude.com/llms-full.txt", home: "https://docs.claude.com",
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

// What a docs poll counts, by the name its log line counts it under.
const (
	// countBaselinePages is a page that a site's first read recorded.
	countBaselinePages = "baseline_pages"
	// countWeekOpen is a site whose week has not ended, so the poll read
	// nothing of it.
	countWeekOpen = "site_week_open"
	countPageNew  = "page_new"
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

// docsCursor is a docs connector's position, one entry per site by its
// series.
type docsCursor struct {
	Sites map[string]docsSiteCursor `json:"sites"`
}

type docsSiteCursor struct {
	// Week is the ISO week of the poll that last read the site, its first or
	// the one that landed its last item. The next item lands on the first
	// poll after that week ends.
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

// itemText is the page as a week's item holds it: whole, opening on a "# "
// title line, so markdown-sections reads each page from its title. A page
// that opens on front matter holds its title line first and its front matter
// below it. One that holds no title line takes one from its front matter's
// title.
func (p docsPage) itemText() []byte {
	switch {
	case !p.fronted:
		return p.text
	case p.heading == nil:
		return bytes.Join([][]byte{[]byte("# " + p.title), p.text}, []byte("\n\n"))
	}
	head := p.text[p.heading[0]:p.heading[1]]
	front := bytes.TrimRight(p.text[:p.heading[0]], " \t\r\n")
	rest := bytes.TrimLeft(p.text[p.heading[1]:], "\r\n")
	return bytes.Join([][]byte{head, front, rest}, []byte("\n\n"))
}

// pollDocs reads each site whose week has ended since its last read. A
// site's first read records the id of each page's URL and text and lands
// nothing. Each later read lands one item for the week that ended, holding
// each page that is new or whose text changed, whole. A page that left the
// index lands nothing. A site whose read is refused waits for the next poll,
// and the poll fails only where every site it read was refused.
func (p Poller) pollDocs(ctx context.Context, poll polling.Poll) polling.Outcome {
	var was docsCursor
	if _, err := readCursor(poll, &was); err != nil {
		return failed(err)
	}
	now := p.now()
	week := itemkey.ISOWeek(now)
	out := polling.Outcome{Counts: map[string]int{}}
	position := docsCursor{Sites: map[string]docsSiteCursor{}}
	for series, c := range was.Sites {
		position.Sites[series] = c
	}
	var refused []string
	due := 0
	for _, site := range docsSites {
		last, known := was.Sites[site.series]
		if known && last.Week >= week {
			out.Counts[countWeekOpen]++
			continue
		}
		due++
		next, arrival, err := p.readDocsSite(ctx, poll.Keep, site, last, known, now, out.Counts)
		if err != nil {
			refused = append(refused, err.Error())
			continue
		}
		position.Sites[site.series] = next
		if arrival != nil {
			out.Arrivals = append(out.Arrivals, *arrival)
		}
	}
	if due > 0 && len(refused) == due {
		return failed(fmt.Errorf("%s", strings.Join(refused, "; ")))
	}
	for _, r := range refused {
		out.Warnings = append(out.Warnings, r+", so its week waits for the next poll")
	}
	return withCursor(out, poll.Cursor, position)
}

// readDocsSite reads site's index and answers the site's next position. Where
// known says that last holds an earlier read, it also answers the item of the
// week before now's, where a page is new or its text differs from last's.
func (p Poller) readDocsSite(ctx context.Context, keep func(context.Context, []byte, string) (string, error),
	site docsSite, last docsSiteCursor, known bool, now time.Time, counts map[string]int,
) (docsSiteCursor, *server.ReportArrival, error) {
	body, err := p.read(ctx, site.index, docsIndexBytes, docsTypes...)
	if err != nil {
		return docsSiteCursor{}, nil, fmt.Errorf("%s: %w", site.site, err)
	}
	pages, repeated := splitDocs(body)
	if len(pages) == 0 {
		return docsSiteCursor{}, nil, fmt.Errorf("%s: %s holds no page in either layout that the poll reads", site.site, site.index)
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
		return docsSiteCursor{Week: week, Pages: encodePairs(current)}, nil, nil
	}
	held, err := decodePairs(last.Pages)
	if err != nil {
		return docsSiteCursor{}, nil, fmt.Errorf("%s: %w", site.site, err)
	}
	gone := map[id]id{}
	if last.Gone != "" {
		if gone, err = decodePairs(last.Gone); err != nil {
			return docsSiteCursor{}, nil, fmt.Errorf("%s: %w", site.site, err)
		}
	}
	var added, changed []docsPage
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
			changed = append(changed, pg)
		}
	}
	for page, text := range held {
		if _, ok := current[page]; !ok {
			gone[page] = text
			counts[countPageLeft]++
		}
	}
	counts[countPageNew] += len(added)
	counts[countPageChanged] += len(changed)
	next := docsSiteCursor{Week: week, Pages: encodePairs(current)}
	if len(gone) > 0 {
		next.Gone = encodePairs(gone)
	}
	if len(added)+len(changed) == 0 {
		return next, nil, nil
	}
	arrival, err := keepDocsWeek(ctx, keep, site, lastEnded(now), last.Week, added, changed)
	if err != nil {
		return docsSiteCursor{}, nil, fmt.Errorf("%s: %w", site.site, err)
	}
	return next, &arrival, nil
}

// keepDocsWeek keeps the item of week for site, which lists each page of
// added and changed since the read in the week since, then holds each whole,
// and answers its arrival. The pages run smallest first. So when a reader
// quotes the item up to a bound, as the model read does, it reads the most
// pages whole.
func keepDocsWeek(ctx context.Context, keep func(context.Context, []byte, string) (string, error),
	site docsSite, week, since string, added, changed []docsPage,
) (server.ReportArrival, error) {
	key, err := itemkey.FromWeek(site.series, week)
	if err != nil {
		return server.ReportArrival{}, err
	}
	type listed struct {
		kind string
		page docsPage
	}
	var pages []listed
	for _, pg := range added {
		pages = append(pages, listed{"New", pg})
	}
	for _, pg := range changed {
		pages = append(pages, listed{"Changed", pg})
	}
	slices.SortStableFunc(pages, func(a, b listed) int { return cmp.Compare(len(a.page.text), len(b.page.text)) })
	span := week
	if since < week {
		span = since + " to " + week
	}
	title := fmt.Sprintf("%s: %d %s new or changed in %s", site.title, len(pages), plural(len(pages), "page", "pages"), span)
	var b bytes.Buffer
	fmt.Fprintf(&b, "# %s\n\nRead from %s. Each page below is whole, as the index holds it, smallest first.\n\n", title, site.index)
	for _, l := range pages {
		fmt.Fprintf(&b, "- %s: %s, %s\n", l.kind, l.page.title, l.page.url)
	}
	for _, l := range pages {
		b.WriteString("\n")
		b.Write(l.page.itemText())
		b.WriteString("\n")
	}
	sum, err := keep(ctx, b.Bytes(), extract.MediaTypeMarkdown+"; charset=utf-8")
	if err != nil {
		return server.ReportArrival{}, err
	}
	return server.ReportArrival{
		Key: key, URL: site.home, MediaType: extract.MediaTypeMarkdown, Title: title, BlobSHA256: &sum,
		Fields: map[string]string{
			FieldIndex: IndexDocs, FieldSite: site.site, FieldWeek: week, FieldSince: since,
			FieldPagesNew: strconv.Itoa(len(added)), FieldPagesChanged: strconv.Itoa(len(changed)),
		},
	}, nil
}
