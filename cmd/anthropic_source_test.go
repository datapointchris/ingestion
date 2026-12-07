package cmd

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/datapointchris/ingestion/anthropic"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/polling"
	"github.com/datapointchris/ingestion/publicweb"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

// The URLs that the anthropic source reads, each served from its fixture.
const (
	anthropicReleases        = "https://github.com/anthropics/claude-code/releases.atom"
	anthropicChangelog       = "https://raw.githubusercontent.com/anthropics/claude-code/main/CHANGELOG.md"
	anthropicCodeDocs        = "https://code.claude.com/docs/llms-full.txt"
	anthropicPlatformDocs    = "https://platform.claude.com/llms-full.txt"
	anthropicAnthropicPosts  = "https://www.anthropic.com/sitemap.xml"
	anthropicClaudePosts     = "https://claude.com/sitemap.xml"
	anthropicDocsRedirecting = "https://docs.claude.com/llms-full.txt"
)

// standInAnthropic answers each index that the anthropic source reads from
// its fixture under anthropic/testdata, which the test edits as the index
// would change, and each post's page. docs.claude.com's index redirects to
// platform.claude.com's, as the real one does.
type standInAnthropic struct {
	mu     sync.Mutex
	server *httptest.Server
	// bodies are what each URL answers, by the URL.
	bodies map[string]string
}

func newStandInAnthropic(t *testing.T) *standInAnthropic {
	t.Helper()
	s := &standInAnthropic{bodies: map[string]string{}}
	for link, file := range map[string]string{
		anthropicReleases: "releases.atom", anthropicChangelog: "CHANGELOG.md", anthropicCodeDocs: "code-claude-com-llms-full.txt",
		anthropicPlatformDocs: "platform-claude-com-llms-full.txt", anthropicAnthropicPosts: "anthropic-com-sitemap.xml",
		anthropicClaudePosts: "claude-com-sitemap.xml",
	} {
		raw, err := os.ReadFile(filepath.Join("..", "anthropic", "testdata", file))
		if err != nil {
			t.Fatal(err)
		}
		s.bodies[link] = string(raw)
	}
	s.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		link := "https://" + r.Host + r.URL.Path
		if link == anthropicDocsRedirecting {
			http.Redirect(w, r, anthropicPlatformDocs, http.StatusMovedPermanently)
			return
		}
		body, ok := s.bodies[link]
		switch {
		case strings.HasSuffix(link, ".atom"):
			w.Header().Set("Content-Type", "application/atom+xml; charset=utf-8")
		case strings.HasSuffix(link, ".txt"), strings.HasSuffix(link, ".md"):
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		case strings.HasSuffix(link, ".xml"):
			w.Header().Set("Content-Type", "application/xml")
		case strings.Contains(link, "/news/") || strings.Contains(link, "/research/") || strings.Contains(link, "/resources/"):
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			body, ok = fmt.Sprintf("<!doctype html><html><head><title>Test post %s | Test site</title></head><body><article>\n"+
				"<p>Page text of %s.</p>\n</article></body></html>", r.URL.Path, r.URL.Path), true
		}
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = fmt.Fprint(w, body)
	}))
	t.Cleanup(s.server.Close)
	return s
}

// reader is a page reader whose every GET of an https URL reaches the
// stand-in, under the URL's own host.
func (s *standInAnthropic) reader() publicweb.Reader {
	to, _ := url.Parse(s.server.URL)
	return publicweb.NewReader(&http.Client{Timeout: 10 * time.Second, Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		routed := r.Clone(r.Context())
		routed.URL.Scheme, routed.URL.Host, routed.Host = "http", to.Host, r.URL.Host
		return http.DefaultTransport.RoundTrip(routed)
	})})
}

// edit replaces old with new in what link answers, where it holds old.
func (s *standInAnthropic) edit(t *testing.T, link, old, new string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !strings.Contains(s.bodies[link], old) {
		t.Fatalf("%s holds no %q", link, old)
	}
	s.bodies[link] = strings.ReplaceAll(s.bodies[link], old, new)
}

// addRelease puts a release of tag at the head of the feed, made at at, and
// its notes at the head of the changelog.
func (s *standInAnthropic) addRelease(t *testing.T, tag string, at time.Time) {
	t.Helper()
	entry := fmt.Sprintf(`  <entry>
    <id>tag:github.com,2008:Repository/100000001/%[1]s</id>
    <updated>%[2]s</updated>
    <link rel="alternate" type="text/html" href="https://github.com/anthropics/claude-code/releases/tag/%[1]s"/>
    <title>%[1]s</title>
    <content type="html">&lt;p&gt;Stand-in note of %[1]s.&lt;/p&gt;</content>
  </entry>
  <entry>`, tag, at.UTC().Format(time.RFC3339))
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bodies[anthropicReleases] = strings.Replace(s.bodies[anthropicReleases], "  <entry>", entry, 1)
	notes := fmt.Sprintf("## %s\n\n- Stand-in change of %s\n\n## ", strings.TrimPrefix(tag, "v"), tag)
	s.bodies[anthropicChangelog] = strings.Replace(s.bodies[anthropicChangelog], "## ", notes, 1)
}

// addPost puts link in sitemap, as the site's newest URL.
func (s *standInAnthropic) addPost(sitemap, link string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bodies[sitemap] = strings.Replace(s.bodies[sitemap], "</urlset>", "<url>\n<loc>"+link+"</loc>\n</url>\n</urlset>", 1)
}

// weeklyNote is the anthropic connector's read_note in the tests.
const weeklyNote = "Which of these updates bear on how the software is built or run, and what would each change?"

// newAnthropicPipeline is a pipeline under one anthropic connector, polled
// daily, tagged to a fleet destination and read by a model under its
// read_note. Its stand-in for article-trafilatura writes one unit for each
// line that holds a paragraph. Its parse of markdown runs markdown-sections
// itself.
func newAnthropicPipeline(t *testing.T) (*pipeline, *extract.Registry, extract.Extractor) {
	t.Helper()
	dir := t.TempDir()
	program := filepath.Join(dir, "article-trafilatura")
	script := "#!/bin/sh\n" + `sed -n 's|.*<p>\([^<]*\)</p>.*|{"text": "\1"}|p'` + "\n"
	if err := os.WriteFile(program, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	article := extract.Program(extract.ArticleTrafilatura.Name, extract.ArticleTrafilatura.Version, extract.MediaTypeHTML, program)
	extractors, err := extract.NewRegistry(extract.MarkdownSections)
	if err != nil {
		t.Fatal(err)
	}
	p := newPipeline(t, extractors, afterStage(quiet))
	if err := os.MkdirAll(filepath.Join(dir, "set", "connectors"), 0o755); err != nil {
		t.Fatal(err)
	}
	for file, body := range map[string]string{
		filepath.Join("connectors", "anthropic-weekly.yml"): "name: anthropic-weekly\nmode: poll\nsource: anthropic\nzone: outside\n" +
			"schedule: \"@daily\"\ntags: [fleet-relate]\nread_rule: model\nread_note: \"" + weeklyNote + "\"\n",
		"destinations.yml": "destinations:\n  - name: fleet-inbox\n    side: fleet\n    tags: [fleet-relate]\n    default_for_side: true\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, "set", file), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	p.apply(t, filepath.Join(dir, "set"))
	return p, extractors, article
}

// An anthropic connector's first poll records every index and lands nothing.
// Through the week, a release, a news post, a guide, a new docs page and a
// changed one land nothing. The first poll after the week ends lands one
// item for the week. It holds the release's notes from the changelog, each
// new post's main text and the new page's opening. It counts the changed
// pages and leaves their text out, and a release made after the week waits.
// A change to the platform index's footer or to a nav heading between its
// pages is no change. Neither a guide's chapter nor a /marketplace/ URL is a
// post. The item parses into one unit per heading, and a shell comment in a
// code block opens none. The connector's tag places the item on the fleet
// side, and its read takes the connector's read_note, so no model drafts a
// note. A poll with nothing new lands nothing.
func TestAnAnthropicPollRecordsEachIndexThenLandsEachEndedWeekAsOneItem(t *testing.T) {
	stand := newStandInAnthropic(t)
	now := time.Date(2026, 11, 25, 12, 0, 0, 0, time.UTC)
	p, extractors, article := newAnthropicPipeline(t)
	poll := &recording{Handler: polling.Handler(anthropic.Source,
		anthropic.NewPoller(stand.reader(), anthropic.ArticleText(article), func() time.Time { return now }), p.worker, quiet)}
	pollOnce := func() []string {
		t.Helper()
		p.runConnector(t, "anthropic-weekly")
		p.run(t, poll)
		return poll.landedKeys(t)
	}
	if handlers := openSources(t.Context(), fileConfig{}, p.provider.URL, p.worker, quiet).handlers; !slices.ContainsFunc(handlers,
		func(h worker.Handler) bool {
			return h.Capability() == store.PollCapability(anthropic.Source)
		}) {
		t.Error("a worker whose config holds no [source.anthropic] table holds no poll:anthropic handler")
	}

	if got := pollOnce(); len(got) != 0 {
		t.Fatalf("the first poll reported %v, want nothing", got)
	}

	stand.addRelease(t, "v9.0.4", time.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC))
	stand.edit(t, anthropicCodeDocs, "Text of the second test page.", "Text of the second test page, changed.")
	stand.edit(t, anthropicCodeDocs, "# Third test page\nSource: https://code.claude.com/docs/en/third-test-page\n\nText of the third test page.\n\n", "")
	stand.edit(t, anthropicCodeDocs, "# Changelog\n", "# Fourth test page\nSource: https://code.claude.com/docs/en/fourth-test-page\n\n"+
		"Text of the fourth test page.\n\n```bash\n# a shell comment, which opens no section\necho test\n```\n\n# Changelog\n")
	stand.edit(t, anthropicCodeDocs, "Text of the stand-in changelog.", "Text of the stand-in changelog, changed.")
	stand.edit(t, anthropicPlatformDocs, "Text of the second platform page,", "Changed text of the second platform page,")
	stand.edit(t, anthropicPlatformDocs, "Last generated: 2026-11-25T00:00:00.000Z", "Last generated: 2026-11-26T00:00:00.000Z")
	stand.edit(t, anthropicPlatformDocs, "### Test first steps", "### Test first steps, renamed")
	news := "https://www.anthropic.com/news/second-test-post"
	guide := "https://claude.com/resources/guides/second-test-guide"
	listing := "https://claude.com/marketplace/another-listing"
	stand.addPost(anthropicAnthropicPosts, news)
	stand.addPost(anthropicClaudePosts, guide)
	stand.addPost(anthropicClaudePosts, guide+"/first-chapter")
	stand.addPost(anthropicClaudePosts, listing)
	now = time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	if got := pollOnce(); len(got) != 0 {
		t.Fatalf("the poll before the week ends reported %v, want nothing", got)
	}

	now = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	stand.addRelease(t, "v9.0.5", time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC))
	key := "week/anthropic-2026-W48"
	if got := pollOnce(); !slices.Equal(got, []string{key}) {
		t.Fatalf("the poll after the week ends reported %v, want the week's one item", got)
	}
	week := p.item(t, key)
	text := p.blobText(t, week.Item.BlobSHA256)
	fields := week.Sightings[0].Fields
	if week.Item.MediaType != extract.MediaTypeMarkdown || week.Item.Zone != store.Outside || week.Item.Title == nil || *week.Item.Title != "Anthropic, 2026-W48" ||
		fields[anthropic.FieldReleases] != "v9.0.4" || fields[anthropic.FieldPosts] != "2" || fields[anthropic.FieldPagesNew] != "1" ||
		fields[anthropic.FieldPagesChanged] != "2" || fields[anthropic.FieldSince] != "2026-W48" {
		t.Errorf("the week's item is %s, want the release, two posts, one new page and two changed pages of 2026-W48", jsonOf(week))
	}
	for _, want := range []string{
		"- Stand-in change of v9.0.4", "Page text of /news/second-test-post.",
		"Page text of /resources/guides/second-test-guide.", "Text of the fourth test page.", "2 docs pages changed too",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the week's item holds no %q: %s", want, text)
		}
	}
	for _, unwanted := range []string{
		"v9.0.3", "v9.0.5", "second test page, changed", "Changed text of the second platform page",
		"stand-in changelog", "first-chapter", "another-listing",
	} {
		if strings.Contains(text, unwanted) {
			t.Errorf("the week's item holds %q: %s", unwanted, text)
		}
	}

	if n := p.run(t, extractors.Handlers(p.worker, stand.reader(), quiet)...); n != 1 {
		t.Fatalf("ran %d parses, want the week's one", n)
	}
	var labels []string
	for _, u := range p.readParse(t, key, "").Units {
		labels = append(labels, *u.Label)
	}
	if want := []string{
		"Anthropic, 2026-W48", "Posts", "Test post /news/second-test-post", "Test post /resources/guides/second-test-guide",
		"New docs pages", "Fourth test page", "Claude Code releases", "v9.0.4",
	}; !slices.Equal(labels, want) {
		t.Errorf("the week's item parsed into units labeled %q, want one per heading: %q", labels, want)
	}

	if n := p.scanFindingNothing(t); n != 1 {
		t.Fatalf("ran %d scans, want the week's one", n)
	}
	_, side, read := p.decisions(t, key)
	if side.Verdict != "fleet" || side.Cause != "tags" || read.Verdict != "model" || read.Note == nil || *read.Note != weeklyNote {
		t.Errorf("the week's item is placed %s and read %s, want the fleet side by its tag and a model read of the connector's note", jsonOf(side), jsonOf(read))
	}
	var stages []string
	for _, task := range p.tasks(t) {
		if task.ItemKey != nil && *task.ItemKey == key {
			stages = append(stages, task.Stage)
		}
	}
	if !slices.Contains(stages, store.StageModelRead) || slices.Contains(stages, store.StageNote) {
		t.Errorf("the week's item queued %v, want a model read and no note", stages)
	}

	if got := pollOnce(); len(got) != 0 {
		t.Errorf("the poll with nothing new reported %v, want nothing", got)
	}
}
