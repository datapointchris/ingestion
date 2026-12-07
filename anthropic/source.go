// Package anthropic is the source of what Anthropic publishes about Claude
// and the tools around it: Claude Code's releases, the docs of Claude Code
// and of the Claude Developer Platform, and the posts on anthropic.com and
// claude.com. Each is read from an index that Anthropic publishes for
// machines, through publicweb, so the source holds no credential and a worker
// needs no [source.anthropic] table.
//
// A connector's first poll records every index and lands nothing, so no back
// catalog lands. Each later week lands as one item on the first poll after
// the ISO week ends. The item holds the week's Claude Code releases with
// their notes, each new post's main text, and each new docs page's opening.
package anthropic

import (
	"fmt"
	"maps"
	"net/http"
	"slices"
	"time"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/landing"
	"github.com/datapointchris/ingestion/polling"
	"github.com/datapointchris/ingestion/publicweb"
	"github.com/datapointchris/ingestion/sources"
	"github.com/datapointchris/ingestion/store"
)

// Source is the source's name: the suffix of its tasks' capabilities.
const Source = "anthropic"

// A sighting carries these fields beside the item's title.
const (
	// FieldSite is who published the item, anthropic.com.
	FieldSite = "site"
	// FieldWeek is the ISO week that ended before the item landed, such as
	// 2026-W48.
	FieldWeek = "week"
	// FieldSince is the ISO week of the poll that read the indexes before.
	// The item holds what they gained between that read and the first read
	// after FieldWeek ended. It is FieldWeek where every week was read, and
	// an earlier week where reads were missed.
	FieldSince = "since"
	// FieldReleases names each release that the item holds, oldest first,
	// apart by spaces.
	FieldReleases = "releases"
	// FieldReleasesLost names each release of the week whose notes the
	// changelog did not hold when the week's item landed.
	FieldReleasesLost = "releases_lost"
	// FieldPosts counts the new posts that the item holds.
	FieldPosts = "posts"
	// FieldPagesNew counts the docs pages new to their index, which the item
	// holds. FieldPagesChanged counts the pages whose text changed, which it
	// leaves out.
	FieldPagesNew     = "pages_new"
	FieldPagesChanged = "pages_changed"
)

func init() {
	sources.Register(sources.Registration{
		Name: Source, Reach: sources.ReachPublicWeb, Rules: rules,
		Poller: func(_ string, client *http.Client) polling.Poller {
			return NewPoller(publicweb.NewReader(client), ArticleText(extract.ArticleTrafilatura), time.Now)
		},
	})
	landing.RegisterSightingRoles(landing.SightingRoles{Channel: FieldSite, ChannelFormat: "%s", ChannelFields: []string{FieldSite}, ChannelID: FieldSite})
}

// rules answers why c is not an anthropic connector that can run.
func rules(c connectors.Connector) []string {
	var out []string
	for _, key := range slices.Sorted(maps.Keys(c.SourceParameters)) {
		out = append(out, fmt.Sprintf("source_parameters: %s takes none, not %s", Source, key))
	}
	if c.Once() {
		out = append(out, "schedule: the first poll records the index and lands nothing, so an "+Source+" connector polls on a schedule")
	}
	if c.Zone != store.Outside {
		out = append(out, fmt.Sprintf("zone: Anthropic wrote what the indexes hold, so the zone is %s, not %s", store.Outside, c.Zone))
	}
	return out
}
