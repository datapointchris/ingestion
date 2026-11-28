// Package anthropic is the source of what Anthropic publishes about Claude
// and the tools around it: Claude Code's releases, the docs of Claude Code
// and of the Claude Developer Platform, and the posts on anthropic.com and
// claude.com. Each is read from an index that Anthropic publishes for
// machines, through publicweb, so the source holds no credential and a worker
// needs no [source.anthropic] table. A connector names its index in
// source_parameters.
//
// Each connector's first poll records the whole index and lands nothing, so
// no back catalog lands. A week of releases lands as one item on the first
// poll after the ISO week ends, and so does a week of docs pages that are new
// or changed, one item per site. A post lands as soon as its URL first
// appears in a sitemap.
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

// ParameterIndex is the one key of a connector's source_parameters. It names
// the index that the connector polls, one of the Index values.
const ParameterIndex = "index"

// The indexes that a connector polls.
const (
	// IndexReleases is Claude Code's release feed on GitHub.
	IndexReleases = "releases"
	// IndexDocs is the llms-full.txt of each docs site, each of which holds
	// the site's every page in one file.
	IndexDocs = "docs"
	// IndexPosts is the sitemap of anthropic.com and of claude.com.
	IndexPosts = "posts"
)

// A sighting carries these fields beside the item's title and URL.
const (
	// FieldIndex is the index that the item came from, one of the Index
	// values.
	FieldIndex = "index"
	// FieldSite is who published the item: the release feed's repository, or
	// the docs' or the post's host.
	FieldSite = "site"
	// FieldWeek is the ISO week that a week's item holds, such as 2026-W48.
	FieldWeek = "week"
	// FieldReleases names each release that a week's item holds, oldest first,
	// apart by spaces.
	FieldReleases = "releases"
	// FieldReleasesLost names each release of the week that had left the feed
	// by the poll that landed the week's item, so its notes are missing.
	FieldReleasesLost = "releases_lost"
	// FieldPagesNew and FieldPagesChanged count the pages of a docs week's
	// item that are new to the index and that changed in it.
	FieldPagesNew     = "pages_new"
	FieldPagesChanged = "pages_changed"
	// FieldSection is the section of the site that a post's URL sits under,
	// such as news or resources/articles.
	FieldSection = "section"
)

func init() {
	sources.Register(sources.Registration{
		Name: Source, PublicWeb: true, Rules: rules,
		Poller: func(_ string, client *http.Client) polling.Poller {
			return NewPoller(publicweb.NewReader(client), extract.Builtin(), time.Now)
		},
	})
	landing.RegisterSightingRoles(landing.SightingRoles{Channel: FieldSite, ChannelFormat: "%s", ChannelFields: []string{FieldSite}})
}

// rules answers why c is not an anthropic connector that can run.
func rules(c connectors.Connector) []string {
	var out []string
	for _, key := range slices.Sorted(maps.Keys(c.SourceParameters)) {
		if key != ParameterIndex {
			out = append(out, fmt.Sprintf("source_parameters: %s takes %s alone, not %s", Source, ParameterIndex, key))
		}
	}
	switch index := c.SourceParameters[ParameterIndex]; index {
	case IndexReleases, IndexDocs, IndexPosts:
	case "":
		out = append(out, fmt.Sprintf("source_parameters: name the %s that the connector polls: %s, %s or %s", ParameterIndex, IndexReleases, IndexDocs, IndexPosts))
	default:
		out = append(out, fmt.Sprintf("source_parameters: %s is %s, %s or %s, not %q", ParameterIndex, IndexReleases, IndexDocs, IndexPosts, index))
	}
	if c.Once() {
		out = append(out, "schedule: the first poll records the index and lands nothing, so an "+Source+" connector polls on a schedule")
	}
	if c.Zone != store.Outside {
		out = append(out, fmt.Sprintf("zone: Anthropic wrote what the indexes hold, so the zone is %s, not %s", store.Outside, c.Zone))
	}
	return out
}
