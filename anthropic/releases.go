package anthropic

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/polling"
	"github.com/datapointchris/ingestion/server"
)

// The release feed, which names each release and when it was made, the
// changelog, which holds each release's notes under its version, and the
// page that lists every release.
const (
	releasesFeed      = "https://github.com/anthropics/claude-code/releases.atom"
	releasesChangelog = "https://raw.githubusercontent.com/anthropics/claude-code/main/CHANGELOG.md"
	releasesPage      = "https://github.com/anthropics/claude-code/releases"
	// releasesSite is the repository that publishes the releases.
	releasesSite = "github.com/anthropics/claude-code"
	// releasesSeries names a week of releases in its item's key.
	releasesSeries = "claude-code-releases"
	releasesTitle  = "Claude Code releases"
)

// feedTypes are the media types that a release feed may answer as, and
// changelogTypes those that the changelog may.
var (
	feedTypes      = []string{"application/atom+xml", "application/xml", "text/xml"}
	changelogTypes = []string{"text/plain", "text/markdown"}
)

// readKept bounds the release tags in a cursor, newest last. The feed holds
// only its newest releases, so readKept reaches well past any tag that the
// feed can still hold.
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
	// At is when the feed says the release was made, in RFC 3339.
	At string `json:"at"`
}

// atomFeed is the release feed as GitHub writes it: an Atom feed of its
// newest releases, newest first.
type atomFeed struct {
	Entries []struct {
		// ID is tag:github.com,2008:Repository/<id>/<tag>.
		ID      string `xml:"id"`
		Updated string `xml:"updated"`
	} `xml:"entry"`
}

// release is one entry of the feed as a poll reads it.
type release struct {
	tag string
	at  time.Time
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
		r := release{tag: tag, at: now}
		if at, err := time.Parse(time.RFC3339, strings.TrimSpace(e.Updated)); err == nil {
			r.at = at.UTC()
		}
		out = append(out, r)
	}
	slices.SortStableFunc(out, func(a, b release) int { return a.at.Compare(b.at) })
	return out, nil
}

// changelogNotes reads the changelog's notes of each version, by the version
// that its "## " heading names, such as 2.1.330.
func changelogNotes(body []byte) map[string]string {
	out := map[string]string{}
	version := ""
	var notes []string
	flush := func() {
		if version != "" {
			out[version] = strings.TrimSpace(strings.Join(notes, "\n"))
		}
	}
	for line := range strings.SplitSeq(strings.ReplaceAll(string(body), "\r\n", "\n"), "\n") {
		if heading, ok := strings.CutPrefix(line, "## "); ok {
			flush()
			version, notes = strings.TrimSpace(heading), nil
			continue
		}
		if strings.HasPrefix(line, "# ") {
			flush()
			version, notes = "", nil
			continue
		}
		notes = append(notes, line)
	}
	flush()
	return out
}

// pollReleases reads the release feed. The first poll records each release
// that it holds and lands nothing, and a first feed that holds none fails, so
// that no baseline is empty. Each later poll records each new release under
// its ISO week. Once a week has ended, the poll reads the changelog and lands
// one item for the week, holding each of its releases' notes.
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
		if len(releases) == 0 {
			return failed(errors.New("the release feed holds no release, so the first poll records no baseline and waits for a feed that holds one"))
		}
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
		position.Pending = append(position.Pending, pendingRelease{
			Tag: r.tag, Week: max(itemkey.ISOWeek(r.at), was.Open), At: r.at.Format(time.RFC3339),
		})
		out.Counts[countNewRelease]++
	}
	position.Read = position.Read[max(0, len(position.Read)-readKept):]
	ended := lastEnded(now)
	var due []string
	for _, pr := range position.Pending {
		if pr.Week <= ended && !slices.Contains(due, pr.Week) {
			due = append(due, pr.Week)
		}
	}
	if len(due) == 0 {
		return withCursor(out, poll.Cursor, position)
	}
	slices.Sort(due)
	log, err := p.read(ctx, releasesChangelog, 0, changelogTypes...)
	if err != nil {
		out.Warnings = append(out.Warnings, fmt.Sprintf("%s, so the releases of %s wait for the next poll", err, strings.Join(due, ", ")))
		return withCursor(out, poll.Cursor, position)
	}
	notes := changelogNotes(log)
	for _, w := range due {
		var made []pendingRelease
		for _, pr := range position.Pending {
			if pr.Week == w {
				made = append(made, pr)
			}
		}
		a, lost, err := keepReleaseWeek(ctx, poll.Keep, w, made, notes)
		if err != nil {
			return failed(err)
		}
		if len(lost) > 0 {
			out.Warnings = append(out.Warnings, fmt.Sprintf("the changelog holds no notes of %s, so the item of %s names them without their notes",
				strings.Join(lost, ", "), w))
		}
		out.Arrivals = append(out.Arrivals, a)
		out.Counts[countWeekLanded]++
	}
	position.Pending = slices.DeleteFunc(position.Pending, func(pr pendingRelease) bool { return pr.Week <= ended })
	return withCursor(out, poll.Cursor, position)
}

// keepReleaseWeek keeps the item of week, which holds the notes of each
// release made in it, oldest first, as the changelog holds them under the
// release's version. It answers the item's arrival, and the tag of each
// release whose notes the changelog does not hold, which the item names
// without its notes.
func keepReleaseWeek(ctx context.Context, keep func(context.Context, []byte, string) (string, error),
	week string, made []pendingRelease, notes map[string]string,
) (server.ReportArrival, []string, error) {
	key, err := itemkey.FromWeek(releasesSeries, week)
	if err != nil {
		return server.ReportArrival{}, nil, err
	}
	title := fmt.Sprintf("%s, %s", releasesTitle, week)
	var tags, lost []string
	for _, pr := range made {
		tags = append(tags, pr.Tag)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# %s\n\n%d %s made in %s, oldest first: %s. Each one's notes are as %s holds them.\n",
		title, len(made), plural(len(made), "release", "releases"), week, strings.Join(tags, ", "), releasesChangelog)
	for _, pr := range made {
		fmt.Fprintf(&b, "\n## %s\n\nReleased %s: %s/tag/%s\n\n", pr.Tag, pr.At, releasesPage, pr.Tag)
		if n, ok := notes[strings.TrimPrefix(pr.Tag, "v")]; ok {
			b.WriteString(n + "\n")
		} else {
			lost = append(lost, pr.Tag)
			b.WriteString("The changelog held no notes of this release when this week's item landed.\n")
		}
	}
	sum, err := keep(ctx, []byte(b.String()), extract.MediaTypeMarkdown+"; charset=utf-8")
	if err != nil {
		return server.ReportArrival{}, nil, err
	}
	newest := made[len(made)-1].At
	fields := map[string]string{
		FieldIndex: IndexReleases, FieldSite: releasesSite, FieldWeek: week, FieldReleases: strings.Join(tags, " "),
	}
	if len(lost) > 0 {
		fields[FieldReleasesLost] = strings.Join(lost, " ")
	}
	return server.ReportArrival{
		Key: key, URL: releasesPage, MediaType: extract.MediaTypeMarkdown, Title: title, Fields: fields, SourceTS: &newest, BlobSHA256: &sum,
	}, lost, nil
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}
