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

	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/polling"
)

// The release feed, which names each release and when it was made, the
// changelog, which holds each release's notes under its version, and the
// page that lists every release.
const (
	releasesFeed      = "https://github.com/anthropics/claude-code/releases.atom"
	releasesChangelog = "https://raw.githubusercontent.com/anthropics/claude-code/main/CHANGELOG.md"
	releasesPage      = "https://github.com/anthropics/claude-code/releases"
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

// What a read of the release feed counts, by the name its log line counts it
// under.
const (
	// countBaseline is a release that the first poll recorded.
	countBaseline = "baseline"
	// countNewRelease is a release that a poll read for the first time.
	countNewRelease = "new_release"
)

// releasesCursor is the releases' position.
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

// readReleases reads the release feed and answers the releases' next
// position. The first read, where held says that was holds none, records
// each release that the feed holds. A first feed that holds none fails, so
// that no baseline is empty. Each later read records each new release as
// pending under its ISO week, until a week's item holds it. The feed holds
// only its newest releases, so every poll reads it, whether or not a week
// ended.
func (p Poller) readReleases(ctx context.Context, was releasesCursor, held bool, now time.Time, out *polling.Outcome) (releasesCursor, error) {
	body, err := p.read(ctx, releasesFeed, 0, feedTypes...)
	if err != nil {
		return releasesCursor{}, err
	}
	releases, err := parseReleases(body, now)
	if err != nil {
		return releasesCursor{}, err
	}
	week := itemkey.ISOWeek(now)
	if !held {
		if len(releases) == 0 {
			return releasesCursor{}, errors.New("the release feed holds no release, so the first poll records no baseline and waits for a feed that holds one")
		}
		position := releasesCursor{Open: week}
		for _, r := range releases {
			position.Read = append(position.Read, r.tag)
		}
		out.Counts[countBaseline] += len(releases)
		return position, nil
	}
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
	return position, nil
}

// writeReleases writes the section of a week's item that holds the notes of
// each release of made, oldest first, as the changelog holds them under the
// release's version. It answers the tag of each release whose notes the
// changelog does not hold, which the section names without notes.
func writeReleases(b *strings.Builder, made []pendingRelease, notes map[string]string) (lost []string) {
	fmt.Fprintf(b, "\n## Claude Code releases\n\nEach release's notes as %s holds them, oldest first.\n", releasesChangelog)
	for _, pr := range made {
		fmt.Fprintf(b, "\n### %s\n\nReleased %s: %s/tag/%s\n\n", pr.Tag, pr.At, releasesPage, pr.Tag)
		if n, ok := notes[strings.TrimPrefix(pr.Tag, "v")]; ok {
			b.WriteString(n + "\n")
		} else {
			lost = append(lost, pr.Tag)
			b.WriteString("The changelog held no notes of this release when this week's item landed.\n")
		}
	}
	return lost
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}
