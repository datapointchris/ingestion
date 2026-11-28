package anthropic

import (
	"bytes"
	"cmp"
	"context"
	"encoding/xml"
	"fmt"
	"html"
	"slices"
	"strings"
	"time"

	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/polling"
	"github.com/datapointchris/ingestion/server"
)

// The release feed, and the page that lists every release.
const (
	releasesFeed = "https://github.com/anthropics/claude-code/releases.atom"
	releasesPage = "https://github.com/anthropics/claude-code/releases"
	// releasesSite is the repository that publishes the releases.
	releasesSite = "github.com/anthropics/claude-code"
	// releasesSeries names a week of releases in its item's key.
	releasesSeries = "claude-code-releases"
	releasesTitle  = "Claude Code releases"
)

// feedTypes are the media types that a release feed may answer as.
var feedTypes = []string{"application/atom+xml", "application/xml", "text/xml"}

// readKept bounds the release tags in a cursor, newest last. The feed holds
// its ten newest, so a tag older than readKept left the feed long before.
const readKept = 50

// What a release poll counts, by the name its log line counts it under.
const (
	// countBaseline is a release that the first poll recorded.
	countBaseline = "baseline"
	// countNewRelease is a release that a poll read for the first time.
	countNewRelease = "new_release"
	// countWeekLanded is a week of releases whose item the poll reported.
	countWeekLanded = "week_landed"
)

// releasesCursor is a releases connector's position.
type releasesCursor struct {
	// Open is the ISO week of the poll that wrote the cursor. Every earlier
	// week that held a release has landed, so a release first read later
	// joins this week or a later one.
	Open string `json:"open"`
	// Read is the tag of each release that a poll read, oldest first.
	Read []string `json:"read"`
	// Pending is each release read after the baseline whose week has not
	// landed, oldest first.
	Pending []pendingRelease `json:"pending,omitempty"`
}

type pendingRelease struct {
	Tag  string `json:"tag"`
	Week string `json:"week"`
}

// atomFeed is the release feed as GitHub writes it: an Atom feed of its
// newest releases, newest first.
type atomFeed struct {
	Entries []atomEntry `xml:"entry"`
}

type atomEntry struct {
	// ID is tag:github.com,2008:Repository/<id>/<tag>.
	ID      string `xml:"id"`
	Title   string `xml:"title"`
	Updated string `xml:"updated"`
	Links   []struct {
		Rel  string `xml:"rel,attr"`
		Href string `xml:"href,attr"`
	} `xml:"link"`
	// Content is the release's notes as HTML.
	Content string `xml:"content"`
}

// release is one entry of the feed as a poll reads it.
type release struct {
	tag, title, link, notes string
	at                      time.Time
}

// parseReleases reads the feed's releases, oldest first. An entry with no
// time reads as made at now.
func parseReleases(body []byte, now time.Time) ([]release, error) {
	var f atomFeed
	if err := xml.NewDecoder(bytes.NewReader(body)).Decode(&f); err != nil {
		return nil, fmt.Errorf("the release feed is not an Atom feed: %w", err)
	}
	var out []release
	for _, e := range f.Entries {
		id := strings.TrimSpace(e.ID)
		tag := id[strings.LastIndex(id, "/")+1:]
		if tag == "" {
			continue
		}
		r := release{tag: tag, title: strings.TrimSpace(e.Title), notes: e.Content, at: now}
		if at, err := time.Parse(time.RFC3339, strings.TrimSpace(e.Updated)); err == nil {
			r.at = at.UTC()
		}
		for _, l := range e.Links {
			if l.Rel == "alternate" || l.Rel == "" {
				r.link = l.Href
				break
			}
		}
		out = append(out, r)
	}
	slices.SortStableFunc(out, func(a, b release) int { return a.at.Compare(b.at) })
	return out, nil
}

// pollReleases reads the release feed. The first poll records each release
// that it holds and lands nothing. Each later poll records each new release
// under its ISO week, and lands one item for each week before its own that
// holds one, with each release's notes that the feed still holds.
func (p Poller) pollReleases(ctx context.Context, poll polling.Poll) polling.Outcome {
	var was releasesCursor
	held, err := readCursor(poll, &was)
	if err != nil {
		return failed(err)
	}
	body, err := p.read(ctx, releasesFeed, 0, feedTypes...)
	if err != nil {
		return failed(err)
	}
	now := p.now()
	releases, err := parseReleases(body, now)
	if err != nil {
		return failed(err)
	}
	week := itemkey.ISOWeek(now)
	if !held {
		position := releasesCursor{Open: week}
		for _, r := range releases {
			position.Read = append(position.Read, r.tag)
		}
		return withCursor(polling.Outcome{Counts: map[string]int{countBaseline: len(releases)}}, nil, position)
	}
	out := polling.Outcome{Counts: map[string]int{}}
	read := map[string]bool{}
	for _, tag := range was.Read {
		read[tag] = true
	}
	switch {
	case len(releases) == 0:
		out.Warnings = append(out.Warnings, "the release feed holds no release")
	case len(was.Read) > 0 && !slices.ContainsFunc(releases, func(r release) bool { return read[r.tag] }):
		out.Warnings = append(out.Warnings, fmt.Sprintf("the release feed's oldest entry, %s, is newer than every release that a poll read, "+
			"so a release between them may never land", releases[0].tag))
	}
	position := releasesCursor{Open: week, Read: was.Read, Pending: was.Pending}
	for _, r := range releases {
		if read[r.tag] {
			continue
		}
		read[r.tag] = true
		position.Read = append(position.Read, r.tag)
		position.Pending = append(position.Pending, pendingRelease{Tag: r.tag, Week: max(itemkey.ISOWeek(r.at), was.Open)})
		out.Counts[countNewRelease]++
	}
	position.Read = position.Read[max(0, len(position.Read)-readKept):]
	inFeed := map[string]release{}
	for _, r := range releases {
		inFeed[r.tag] = r
	}
	for _, w := range weeksBefore(position.Pending, week) {
		var notes []release
		var lost []string
		for _, pr := range position.Pending {
			if pr.Week != w {
				continue
			}
			if r, ok := inFeed[pr.Tag]; ok {
				notes = append(notes, r)
			} else {
				lost = append(lost, pr.Tag)
			}
		}
		if len(lost) > 0 {
			out.Warnings = append(out.Warnings, fmt.Sprintf("the release feed no longer holds %s, so the item of %s lands without its notes",
				strings.Join(lost, ", "), w))
		}
		if len(notes) == 0 {
			continue
		}
		a, err := keepReleaseWeek(ctx, poll.Keep, w, notes, lost)
		if err != nil {
			return failed(err)
		}
		out.Arrivals = append(out.Arrivals, a)
		out.Counts[countWeekLanded]++
	}
	var waiting []pendingRelease
	for _, pr := range position.Pending {
		if pr.Week >= week {
			waiting = append(waiting, pr)
		}
	}
	position.Pending = waiting
	return withCursor(out, poll.Cursor, position)
}

// weeksBefore are the weeks of pending before week, oldest first.
func weeksBefore(pending []pendingRelease, week string) []string {
	var out []string
	for _, pr := range pending {
		if pr.Week < week && !slices.Contains(out, pr.Week) {
			out = append(out, pr.Week)
		}
	}
	slices.Sort(out)
	return out
}

// keepReleaseWeek keeps the item of week, which holds the notes of releases,
// oldest first, and says which of the week's releases left the feed before
// it, and answers its arrival.
func keepReleaseWeek(ctx context.Context, keep func(context.Context, []byte, string) (string, error),
	week string, releases []release, lost []string,
) (server.ReportArrival, error) {
	key, err := itemkey.FromWeek(releasesSeries, week)
	if err != nil {
		return server.ReportArrival{}, err
	}
	title := fmt.Sprintf("%s, %s", releasesTitle, week)
	var b strings.Builder
	fmt.Fprintf(&b, "<!doctype html>\n<html><head><meta charset=\"utf-8\"><title>%s</title></head><body>\n<article>\n<h1>%s</h1>\n",
		html.EscapeString(title), html.EscapeString(title))
	var tags []string
	for _, r := range releases {
		tags = append(tags, r.tag)
	}
	fmt.Fprintf(&b, "<p>%d %s in %s: %s.</p>\n", len(releases), plural(len(releases), "release", "releases"), week, html.EscapeString(strings.Join(tags, ", ")))
	for _, r := range releases {
		version := cmp.Or(r.title, r.tag)
		fmt.Fprintf(&b, "<section>\n<h2>%s</h2>\n<p>Released %s.", html.EscapeString(version), r.at.Format(time.RFC3339))
		if r.link != "" {
			fmt.Fprintf(&b, " <a href=\"%s\">%s</a>", html.EscapeString(r.link), html.EscapeString(r.link))
		}
		b.WriteString("</p>\n" + r.notes + "\n</section>\n")
	}
	if len(lost) > 0 {
		fmt.Fprintf(&b, "<p>The feed no longer held %s when this item landed, so its notes are not here.</p>\n", html.EscapeString(strings.Join(lost, ", ")))
	}
	b.WriteString("</article></body></html>\n")
	sum, err := keep(ctx, []byte(b.String()), "text/html; charset=utf-8")
	if err != nil {
		return server.ReportArrival{}, err
	}
	newest := releases[len(releases)-1].at.Format(time.RFC3339)
	fields := map[string]string{
		FieldIndex: IndexReleases, FieldSite: releasesSite, FieldWeek: week, FieldReleases: strings.Join(tags, " "),
	}
	if len(lost) > 0 {
		fields[FieldReleasesLost] = strings.Join(lost, " ")
	}
	return server.ReportArrival{
		Key: key, URL: releasesPage, MediaType: extract.MediaTypeHTML, Title: title, Fields: fields, SourceTS: &newest, BlobSHA256: &sum,
	}, nil
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}
