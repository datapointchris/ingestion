package anthropic

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/polling"
	"github.com/datapointchris/ingestion/publicweb"
)

// realReadsEnv names a directory of one full read of each index, under the
// names that realReadFiles gives, with a second read of each docs index in
// its again directory. The test that measures them reads it, and skips
// without it.
const realReadsEnv = "INGESTION_ANTHROPIC_READS_DIR"

// realReadFiles names the file that holds each index's read, and the media
// type that the index answers as.
var realReadFiles = map[string][2]string{
	releasesFeed:          {"releases.atom", "application/atom+xml; charset=utf-8"},
	docsSites[0].index:    {"code-claude-com-llms-full.txt", "text/plain; charset=utf-8"},
	docsSites[1].index:    {"platform-claude-com-llms-full.txt", "text/plain; charset=utf-8"},
	postsSites[0].sitemap: {"anthropic-com-sitemap.xml", "application/xml"},
	postsSites[1].sitemap: {"claude-com-sitemap.xml", "application/xml"},
}

// readsFrom is a transport that answers each index's GET with its file
// under dir, and refuses every other GET.
func readsFrom(dir string) http.RoundTripper {
	return roundTrip(func(r *http.Request) (*http.Response, error) {
		file, ok := realReadFiles[r.URL.String()]
		if !ok {
			return nil, errors.New("the test reads its stored indexes alone")
		}
		body, err := os.ReadFile(filepath.Join(dir, file[0]))
		if err != nil {
			return nil, err
		}
		return &http.Response{
			StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {file[1]}}, Request: r,
			Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body)),
		}, nil
	})
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func keepNothing(_ context.Context, body []byte, _ string) (string, error) {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]), nil
}

// Over full reads of the five indexes, each first poll records its index and
// lands nothing, and a poll a week later over a second read of each docs
// index lands nothing, because every page's text hashed the same. It reports
// counts, sizes and cursor sizes alone.
func TestEachIndexsFullReadRecordsAtItsBaselineAndASecondReadChangesNoPage(t *testing.T) {
	dir := os.Getenv(realReadsEnv)
	if dir == "" {
		t.Skip("set " + realReadsEnv + " to a directory of full reads of the indexes")
	}
	start := time.Now()
	now := start
	clock := func() time.Time { return now }
	poller := func(dir string) Poller {
		return NewPoller(publicweb.NewReader(&http.Client{Transport: readsFrom(dir)}), extract.Builtin(), clock)
	}
	connector := func(index string) connectors.Connector {
		return connectors.Connector{Name: "anthropic-" + index, SourceParameters: map[string]string{ParameterIndex: index}}
	}

	for _, index := range []string{IndexReleases, IndexDocs, IndexPosts} {
		now = start
		first := poller(dir).Poll(t.Context(), polling.Poll{Connector: connector(index), Keep: keepNothing})
		if first.Error != nil || first.Cursor == nil || len(first.Arrivals) != 0 {
			t.Fatalf("the %s baseline ended %v with %d arrivals", index, first.Error, len(first.Arrivals))
		}
		t.Logf("%s baseline: counts %v, cursor %d bytes, warnings %d", index, first.Counts, len(*first.Cursor), len(first.Warnings))
		again := filepath.Join(dir, "again")
		if index != IndexDocs {
			again = dir
		}
		now = start.AddDate(0, 0, 7)
		later := poller(again).Poll(t.Context(), polling.Poll{Connector: connector(index), Cursor: first.Cursor, Keep: keepNothing})
		if later.Error != nil || len(later.Arrivals) != 0 || later.Counts[countPageChanged] != 0 || later.Counts[countPageNew] != 0 {
			t.Errorf("the %s poll a week later ended %v with %d arrivals and counts %v, want nothing new", index, later.Error, len(later.Arrivals), later.Counts)
		}
		size := 0
		if later.Cursor != nil {
			size = len(*later.Cursor)
		}
		t.Logf("%s a week later: counts %v, cursor moved %v, %d bytes", index, later.Counts, later.Cursor != nil, size)
	}

	body, _ := os.ReadFile(filepath.Join(dir, realReadFiles[releasesFeed][0]))
	releases, err := parseReleases(body, start)
	if err != nil {
		t.Fatal(err)
	}
	weeks := map[string]int{}
	for _, r := range releases {
		weeks[itemkey.ISOWeek(r.at)]++
	}
	t.Logf("releases.atom: %d bytes, %d releases, by ISO week %v", len(body), len(releases), weeks)
	for _, site := range docsSites {
		for _, read := range []string{dir, filepath.Join(dir, "again")} {
			body, _ := os.ReadFile(filepath.Join(read, realReadFiles[site.index][0]))
			pages, repeated := splitDocs(body)
			fronted, biggest := 0, 0
			for _, p := range pages {
				if p.fronted {
					fronted++
				}
				biggest = max(biggest, len(p.text))
			}
			t.Logf("%s from %s: %d bytes, %d pages, %d of them opening on front matter, %d repeated, largest page %d bytes",
				site.site, filepath.Base(read), len(body), len(pages), fronted, repeated, biggest)
		}
	}
	for _, site := range postsSites {
		body, _ := os.ReadFile(filepath.Join(dir, realReadFiles[site.sitemap][0]))
		posts, err := sitemapPosts(body, site)
		if err != nil {
			t.Fatal(err)
		}
		bySection := map[string]int{}
		for _, p := range posts {
			bySection[p.section]++
		}
		sections := make([]string, 0, len(bySection))
		for s := range bySection {
			sections = append(sections, s)
		}
		sort.Strings(sections)
		var counts []string
		for _, s := range sections {
			counts = append(counts, s+" "+strconv.Itoa(bySection[s]))
		}
		t.Logf("%s: %d bytes, %d posts: %s", site.host, len(body), len(posts), strings.Join(counts, ", "))
	}
}
