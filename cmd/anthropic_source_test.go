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
	"github.com/datapointchris/ingestion/itemkey"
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

// newAnthropicPipeline is a pipeline under the three anthropic connectors,
// polled daily. Its parse of a page runs a stand-in for article-trafilatura
// that writes one unit for each line that holds a paragraph, and fetches the
// page of an item that holds no bytes. Its parse of markdown runs
// markdown-sections itself.
func newAnthropicPipeline(t *testing.T) (*pipeline, *extract.Registry) {
	t.Helper()
	dir := t.TempDir()
	program := filepath.Join(dir, "article-trafilatura")
	script := "#!/bin/sh\n" + `sed -n 's|.*<p>\([^<]*\)</p>.*|{"text": "\1"}|p'` + "\n"
	if err := os.WriteFile(program, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	article := extract.Program(extract.ArticleTrafilatura.Name, extract.ArticleTrafilatura.Version, extract.MediaTypeHTML, program)
	article.FetchesPage = true
	extractors, err := extract.NewRegistry(article, extract.MarkdownSections)
	if err != nil {
		t.Fatal(err)
	}
	p := newPipeline(t, extractors, afterStage(quiet))
	if err := os.MkdirAll(filepath.Join(dir, "set", "connectors"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, index := range []string{anthropic.IndexReleases, anthropic.IndexDocs, anthropic.IndexPosts} {
		declaration := fmt.Sprintf("name: anthropic-%s\nmode: poll\nsource: anthropic\nzone: outside\nschedule: \"@daily\"\n"+
			"source_parameters:\n  index: %s\n", index, index)
		if err := os.WriteFile(filepath.Join(dir, "set", "connectors", "anthropic-"+index+".yml"), []byte(declaration), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	p.apply(t, filepath.Join(dir, "set"))
	return p, extractors
}

// Each anthropic connector's first poll records its index and lands nothing.
// A release made after it waits until its ISO week ends, and the first poll
// after lands one item for the week, holding that release's notes from the
// changelog. A docs page that changes joins its site's item of the week,
// whole, and a page that leaves the index lands nothing. So does a change to
// the platform index's footer or to a nav heading between its pages. Each
// week's item parses into one unit per heading, and a shell comment in a
// code block opens none. A new URL under anthropic.com's /news/ lands at
// once, under its canonical URL's key, and its parse GETs the page. A new
// claude.com guide lands once, and neither its chapter nor a /marketplace/
// URL lands. A poll with nothing new lands nothing.
func TestAnAnthropicPollRecordsEachIndexThenLandsEachEndedWeekAndEachNewPost(t *testing.T) {
	stand := newStandInAnthropic(t)
	now := time.Date(2026, 11, 25, 12, 0, 0, 0, time.UTC)
	p, extractors := newAnthropicPipeline(t)
	poll := &recording{Handler: polling.Handler(anthropic.Source,
		anthropic.NewPoller(stand.reader(), extract.Builtin(), func() time.Time { return now }), p.worker, quiet)}
	pollAll := func() []string {
		t.Helper()
		keys := []string{}
		for _, index := range []string{anthropic.IndexReleases, anthropic.IndexDocs, anthropic.IndexPosts} {
			p.runConnector(t, "anthropic-"+index)
			p.run(t, poll)
			keys = append(keys, poll.landedKeys(t)...)
		}
		return keys
	}
	if handlers := openSources(t.Context(), fileConfig{}, p.provider.URL, p.worker, quiet).handlers; !slices.ContainsFunc(handlers,
		func(h worker.Handler) bool {
			return h.Capability() == store.PollCapability(anthropic.Source)
		}) {
		t.Error("a worker whose config holds no [source.anthropic] table holds no poll:anthropic handler")
	}

	if got := pollAll(); len(got) != 0 {
		t.Fatalf("the first polls reported %v, want nothing", got)
	}

	stand.addRelease(t, "v9.0.4", time.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC))
	stand.edit(t, anthropicCodeDocs, "Text of the second test page.", "Text of the second test page, changed.")
	stand.edit(t, anthropicCodeDocs, "# Third test page\nSource: https://code.claude.com/docs/en/third-test-page\n\nText of the third test page.\n\n", "")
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
	newsKey, _ := itemkey.FromURL(news)
	guideKey, _ := itemkey.FromURL(guide)
	now = time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	if got := pollAll(); !slices.Equal(got, []string{newsKey, guideKey}) {
		t.Fatalf("the polls before the week ends reported %v, want the new post and the new guide alone", got)
	}

	now = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	stand.addRelease(t, "v9.0.5", time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC))
	releases, codeDocs, platformDocs := "week/claude-code-releases-2026-W48", "week/claude-code-docs-2026-W48", "week/claude-platform-docs-2026-W48"
	if got := pollAll(); !slices.Equal(got, []string{releases, codeDocs, platformDocs}) {
		t.Fatalf("the polls after the week ends reported %v, want its releases' item and each site's docs item", got)
	}
	week := p.item(t, releases)
	notes := p.blobText(t, week.Item.BlobSHA256)
	if week.Item.MediaType != extract.MediaTypeMarkdown || week.Item.Zone != store.Outside || week.Sightings[0].Fields[anthropic.FieldReleases] != "v9.0.4" ||
		!strings.Contains(notes, "- Stand-in change of v9.0.4") || strings.Contains(notes, "v9.0.3") || strings.Contains(notes, "v9.0.5") {
		t.Errorf("the week's releases item is %s holding %q, want v9.0.4's notes alone", jsonOf(week), notes)
	}
	docs := p.item(t, codeDocs)
	text := p.blobText(t, docs.Item.BlobSHA256)
	if docs.Item.MediaType != extract.MediaTypeMarkdown || docs.Sightings[0].Fields[anthropic.FieldPagesChanged] != "1" ||
		docs.Sightings[0].Fields[anthropic.FieldPagesNew] != "0" || !strings.Contains(text, "Text of the second test page, changed.") ||
		strings.Contains(text, "third test page") || strings.Contains(text, "first test page") || strings.Contains(text, "changelog") {
		t.Errorf("the week's docs item is %s holding %q, want the changed page alone, with the changelog passed over", jsonOf(docs), text)
	}

	if n := p.run(t, extractors.Handlers(p.worker, stand.reader(), quiet)...); n != 5 {
		t.Fatalf("ran %d parses, want one for each landed item", n)
	}
	for key, want := range map[string][]string{
		releases:     {"Claude Code releases, 2026-W48", "v9.0.4"},
		codeDocs:     {"Claude Code docs: 1 page new or changed in 2026-W48", "Second test page", "A section of the second page"},
		platformDocs: {"Claude Developer Platform docs: 1 page new or changed in 2026-W48", "Second platform page", "A section of the second platform page"},
	} {
		var labels []string
		for _, u := range p.readParse(t, key, "").Units {
			labels = append(labels, *u.Label)
		}
		if !slices.Equal(labels, want) {
			t.Errorf("%s parsed into units labeled %q, want one per heading: %q", key, labels, want)
		}
	}
	post := p.item(t, newsKey)
	if parse := p.readParse(t, newsKey, ""); len(parse.Units) != 1 || parse.Units[0].Text != "Page text of /news/second-test-post." ||
		*post.Item.URL != news || post.Item.Title == nil || post.Item.Zone != store.Outside || post.Sightings[0].Fields[anthropic.FieldSection] != "news" {
		t.Errorf("the new post is %s and parsed as %s, want its page's one paragraph and title", jsonOf(post), jsonOf(parse))
	}
	if n := p.count(t, `SELECT count(*) FROM items WHERE url = ?`, listing); n != 0 {
		t.Errorf("the new marketplace listing landed %d items, want none", n)
	}

	if got := pollAll(); len(got) != 0 {
		t.Errorf("the polls with nothing new reported %v, want nothing", got)
	}
}
