package anthropic

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/polling"
	"github.com/datapointchris/ingestion/server"
)

// postsSite is one site whose sitemap a posts connector reads.
type postsSite struct {
	sitemap string
	// host is the host of each URL that counts.
	host string
	// sections are the paths whose each URL one segment below counts as a
	// post, such as news/<slug>. Every other URL of the sitemap lands
	// nothing, such as a listing, a page in another language, or a chapter
	// of a guide, which its guide's own page links.
	sections []string
}

// postsSites are the sites that a posts connector reads.
var postsSites = []postsSite{
	{sitemap: "https://www.anthropic.com/sitemap.xml", host: "www.anthropic.com", sections: []string{"news", "research"}},
	{sitemap: "https://claude.com/sitemap.xml", host: "claude.com", sections: []string{"resources/articles", "resources/guides"}},
}

// sitemapTypes are the media types that a sitemap may answer as.
var sitemapTypes = []string{"application/xml", "text/xml"}

// What a posts poll counts, by the name its log line counts it under.
const (
	// countBaselinePosts is a post that a site's first read recorded.
	countBaselinePosts = "baseline_posts"
	countNewPost       = "new_post"
	// countNoPageReader is a new post that no extractor of this build fetches
	// the page of, which the poll records and lands nothing of.
	countNoPageReader = "no_page_reader"
)

// postsCursor is a posts connector's position.
type postsCursor struct {
	// Seen holds the URL of each post that a poll read, as encodeIDs writes
	// the ids. A URL's id is the 8 bytes that its url key names in hex.
	Seen string `json:"seen"`
	// Sites names each site whose sitemap a poll read, so a site's first
	// read records its posts and lands none.
	Sites []string `json:"sites"`
}

// sitemap is a sitemap's urlset. Each URL's lastmod is not read, because a
// site stamps a page that nobody changed.
type sitemap struct {
	URLs []struct {
		Loc string `xml:"loc"`
	} `xml:"url"`
}

// post is one URL of a sitemap that counts as a post.
type post struct {
	key, url, section string
}

// sitemapPosts are the URLs of body, a sitemap, that sit one segment below
// one of site's sections, under the key and URL that their canonical URL
// derives, in the sitemap's order.
func sitemapPosts(body []byte, site postsSite) ([]post, error) {
	var m sitemap
	if err := xml.NewDecoder(bytes.NewReader(body)).Decode(&m); err != nil {
		return nil, fmt.Errorf("%s is not a sitemap: %w", site.sitemap, err)
	}
	var out []post
	for _, u := range m.URLs {
		canonical, err := itemkey.CanonicalURL(strings.TrimSpace(u.Loc))
		if err != nil {
			continue
		}
		parsed, _ := url.Parse(canonical)
		if parsed.Hostname() != site.host {
			continue
		}
		path := strings.Trim(parsed.Path, "/")
		i := slices.IndexFunc(site.sections, func(s string) bool {
			slug, ok := strings.CutPrefix(path, s+"/")
			return ok && slug != "" && !strings.Contains(slug, "/")
		})
		if i < 0 {
			continue
		}
		key, err := itemkey.FromURL(canonical)
		if err != nil {
			continue
		}
		out = append(out, post{key: key, url: canonical, section: site.sections[i]})
	}
	return out, nil
}

// pollPosts reads each site's sitemap. A site's first read records each post
// URL and lands nothing. A first read that finds no post is refused, so an
// empty baseline never lets the next read land the site's back catalog. Each
// later read lands each URL that no poll read before, as a page with no
// bytes, so its parse GETs the page, as a pushed link's does. A site whose
// read is refused waits for the next poll, and the poll fails only where
// every site was refused.
func (p Poller) pollPosts(ctx context.Context, poll polling.Poll) polling.Outcome {
	var was postsCursor
	if _, err := readCursor(poll, &was); err != nil {
		return failed(err)
	}
	seen := map[id]bool{}
	if was.Seen != "" {
		var err error
		if seen, err = decodeIDs(was.Seen); err != nil {
			return failed(err)
		}
	}
	out := polling.Outcome{Counts: map[string]int{}}
	position := postsCursor{Sites: slices.Clone(was.Sites)}
	var refused []string
	for _, site := range postsSites {
		body, err := p.read(ctx, site.sitemap, 0, sitemapTypes...)
		if err != nil {
			refused = append(refused, err.Error())
			continue
		}
		posts, err := sitemapPosts(body, site)
		if err != nil {
			refused = append(refused, err.Error())
			continue
		}
		first := !slices.Contains(was.Sites, site.host)
		if len(posts) == 0 {
			empty := fmt.Sprintf("%s holds no URL below %s", site.sitemap, strings.Join(site.sections, " or "))
			if first {
				refused = append(refused, empty)
				continue
			}
			out.Warnings = append(out.Warnings, empty)
		}
		for _, pt := range posts {
			k := idOf([]byte(pt.url))
			if seen[k] {
				continue
			}
			seen[k] = true
			if first {
				out.Counts[countBaselinePosts]++
				continue
			}
			linked := p.links.LinkLanding(pt.key, pt.url)
			if linked.Lands != server.LinkPage {
				out.Counts[countNoPageReader]++
				continue
			}
			out.Counts[countNewPost]++
			out.Arrivals = append(out.Arrivals, server.ReportArrival{
				Key: pt.key, URL: linked.URL, MediaType: linked.MediaType,
				Fields: map[string]string{FieldIndex: IndexPosts, FieldSite: site.host, FieldSection: pt.section},
			})
		}
		if first {
			position.Sites = append(position.Sites, site.host)
		}
	}
	if len(refused) == len(postsSites) {
		return failed(fmt.Errorf("%s", strings.Join(refused, "; ")))
	}
	for _, r := range refused {
		out.Warnings = append(out.Warnings, r+", so the site waits for the next poll")
	}
	slices.Sort(position.Sites)
	position.Seen = encodeIDs(seen)
	return withCursor(out, poll.Cursor, position)
}
