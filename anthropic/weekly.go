package anthropic

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/polling"
	"github.com/datapointchris/ingestion/server"
)

// weeklySeries names a week's item in its key, as week/anthropic-2026-W50.
const weeklySeries = "anthropic"

// weeklySite is who a week's sighting names as its channel.
const weeklySite = "anthropic.com"

// itemRunes is how many characters a week's item aims at, under the 200,000
// that a model read quotes. The releases' notes go whole. The posts share
// what is left, two thirds of it where new docs pages share the rest, so a
// reader of the whole item meets every post and page.
const itemRunes = 190_000

// The bounds on what the item quotes of one post and of one new docs page, in
// characters. A week of many posts quotes each one's opening at least, and a
// quiet week quotes no page past its ceiling.
const (
	postFloor, postCeiling = 1_500, 12_000
	pageFloor, pageCeiling = 500, 3_000
)

// share is each of n parts' bound within budget, between floor and ceiling.
func share(budget, n, floor, ceiling int) int {
	if n == 0 {
		return ceiling
	}
	return min(ceiling, max(floor, budget/n))
}

// What a poll counts of a week, by the name its log line counts it under.
const (
	// countWeekLanded is a week whose item the poll reported.
	countWeekLanded = "week_landed"
	// countWeekQuiet is a week that ended with no release, post or new docs
	// page, which lands nothing.
	countWeekQuiet = "week_quiet"
)

// weeklyCursor is a connector's position.
type weeklyCursor struct {
	// Week is the ISO week of the poll that recorded the baseline or reported
	// the last item. The next item lands on the first poll after that week
	// ends.
	Week     string         `json:"week"`
	Releases releasesCursor `json:"releases"`
	// Docs holds each docs site's position, by the site's series.
	Docs  map[string]docsSiteCursor `json:"docs"`
	Posts postsCursor               `json:"posts"`
}

// Poll reads the release feed on every poll, because the feed holds only its
// newest releases. Once the week of the last item has ended, it reads the
// changelog, each docs site and each sitemap. It then lands one item that
// holds what Anthropic published since: each release's notes, each new
// post's main text and each new docs page's opening. A docs page that only
// changed is counted, and its change is left out. The first poll records
// each index and lands nothing. When a read that the item needs is refused,
// the poll keeps the releases it read, and the item waits for the next poll.
func (p Poller) Poll(ctx context.Context, poll polling.Poll) polling.Outcome {
	var was weeklyCursor
	held, err := readCursor(poll, &was)
	if err != nil {
		return failed(err)
	}
	now := p.now()
	week := itemkey.ISOWeek(now)
	out := polling.Outcome{Counts: map[string]int{}}
	releases, err := p.readReleases(ctx, was.Releases, held, now, &out)
	if err != nil {
		return failed(err)
	}
	if !held {
		position := weeklyCursor{Week: week, Releases: releases, Docs: map[string]docsSiteCursor{}}
		for _, site := range docsSites {
			next, _, _, err := p.readDocsSite(ctx, site, docsSiteCursor{}, false, now, out.Counts)
			if err != nil {
				return failed(err)
			}
			position.Docs[site.series] = next
		}
		if position.Posts, _, err = p.readPosts(ctx, postsCursor{}, &out); err != nil {
			return failed(err)
		}
		return withCursor(out, nil, position)
	}
	position := was
	position.Releases = releases
	if was.Week >= week {
		return withCursor(out, poll.Cursor, position)
	}
	wait := func(err error) polling.Outcome {
		out.Warnings = append(out.Warnings, err.Error()+", so the week's item waits for the next poll")
		return withCursor(out, poll.Cursor, position)
	}
	ended := lastEnded(now)
	var made []pendingRelease
	for _, pr := range releases.Pending {
		if pr.Week <= ended {
			made = append(made, pr)
		}
	}
	notes := map[string]string{}
	if len(made) > 0 {
		log, err := p.read(ctx, releasesChangelog, 0, changelogTypes...)
		if err != nil {
			return wait(err)
		}
		notes = changelogNotes(log)
	}
	docs := map[string]docsSiteCursor{}
	var added []newPage
	changed := 0
	for _, site := range docsSites {
		last, known := was.Docs[site.series]
		next, pages, n, err := p.readDocsSite(ctx, site, last, known, now, out.Counts)
		if err != nil {
			return wait(err)
		}
		docs[site.series] = next
		for _, pg := range pages {
			added = append(added, newPage{site: site, page: pg})
		}
		changed += n
	}
	posts, fresh, err := p.readPosts(ctx, was.Posts, &out)
	if err != nil {
		return wait(err)
	}
	position.Week, position.Docs, position.Posts = week, docs, posts
	position.Releases.Pending = slices.DeleteFunc(slices.Clone(releases.Pending), func(pr pendingRelease) bool { return pr.Week <= ended })
	if len(made)+len(fresh)+len(added) == 0 {
		out.Counts[countWeekQuiet]++
		return withCursor(out, poll.Cursor, position)
	}
	read := make([]postText, 0, len(fresh))
	for _, pt := range fresh {
		read = append(read, p.readPost(ctx, pt))
	}
	arrival, lost, err := keepWeek(ctx, poll.Keep, was.Week, ended, made, notes, read, added, changed)
	if err != nil {
		return failed(err)
	}
	if len(lost) > 0 {
		out.Warnings = append(out.Warnings, fmt.Sprintf("the changelog holds no notes of %s, so the item of %s names them without their notes",
			strings.Join(lost, ", "), ended))
	}
	out.Arrivals = append(out.Arrivals, arrival)
	out.Counts[countWeekLanded]++
	return withCursor(out, poll.Cursor, position)
}

// keepWeek keeps the item of what Anthropic published from the week since to
// the week that ended, and answers its arrival and the tag of each release
// whose notes the changelog does not hold. The item opens on what it holds,
// then quotes the posts, the new docs pages and the releases in that order.
// The posts and pages keep to their shares, and the releases go whole. So
// when a reader quotes the item up to a bound, the cut falls in the last
// release's notes.
func keepWeek(ctx context.Context, keep func(context.Context, []byte, string) (string, error),
	since, week string, made []pendingRelease, notes map[string]string, posts []postText, pages []newPage, changed int,
) (server.ReportArrival, []string, error) {
	key, err := itemkey.FromWeek(weeklySeries, week)
	if err != nil {
		return server.ReportArrival{}, nil, err
	}
	span := week
	if since < week {
		span = since + " to " + week
	}
	title := "Anthropic, " + span
	var b strings.Builder
	fmt.Fprintf(&b, "# %s\n\nWhat Anthropic published in %s: %s, %s and %s.", title, span,
		counted(len(made), "Claude Code release", "Claude Code releases"), counted(len(posts), "post", "posts"),
		counted(len(pages), "new docs page", "new docs pages"))
	if changed > 0 {
		fmt.Fprintf(&b, " %s changed too, and this item leaves those changes out.", counted(changed, "docs page", "docs pages"))
	}
	b.WriteString("\n")
	var releases strings.Builder
	var lost []string
	if len(made) > 0 {
		lost = writeReleases(&releases, made, notes)
	}
	left := max(0, itemRunes-utf8.RuneCountInString(b.String())-utf8.RuneCountInString(releases.String()))
	postsBudget := left
	if len(pages) > 0 {
		postsBudget = left * 2 / 3
	}
	if len(posts) > 0 {
		writePosts(&b, posts, share(postsBudget, len(posts), postFloor, postCeiling))
	}
	if len(pages) > 0 {
		writeNewPages(&b, pages, share(left-postsBudget, len(pages), pageFloor, pageCeiling))
	}
	b.WriteString(releases.String())
	sum, err := keep(ctx, []byte(b.String()), extract.MediaTypeMarkdown+"; charset=utf-8")
	if err != nil {
		return server.ReportArrival{}, nil, err
	}
	fields := map[string]string{
		FieldSite: weeklySite, FieldWeek: week, FieldSince: since, FieldPosts: strconv.Itoa(len(posts)),
		FieldPagesNew: strconv.Itoa(len(pages)), FieldPagesChanged: strconv.Itoa(changed),
	}
	if len(made) > 0 {
		tags := make([]string, 0, len(made))
		for _, pr := range made {
			tags = append(tags, pr.Tag)
		}
		fields[FieldReleases] = strings.Join(tags, " ")
	}
	if len(lost) > 0 {
		fields[FieldReleasesLost] = strings.Join(lost, " ")
	}
	return server.ReportArrival{
		Key: key, MediaType: extract.MediaTypeMarkdown, Title: title, Fields: fields, BlobSHA256: &sum,
	}, lost, nil
}

func counted(n int, one, many string) string { return strconv.Itoa(n) + " " + plural(n, one, many) }

// opening is text up to bound characters, cut at the last line break before
// the bound. A cut text ends on a line that says the rest is at the source's
// URL. Where the cut falls inside a code block, a fence closes the block
// first.
func opening(text string, bound int) string {
	text = strings.TrimSpace(text)
	if utf8.RuneCountInString(text) <= bound {
		return text
	}
	cut := string([]rune(text)[:bound])
	if i := strings.LastIndexByte(cut, '\n'); i > 0 {
		cut = cut[:i]
	}
	cut = strings.TrimSpace(cut)
	fences := 0
	for line := range strings.SplitSeq(cut, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "```") {
			fences++
		}
	}
	if fences%2 == 1 {
		cut += "\n```"
	}
	return cut + "\n\n[The rest is at its URL.]"
}
