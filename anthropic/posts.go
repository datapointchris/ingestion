package anthropic

import (
	"bytes"
	"cmp"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/polling"
	"github.com/datapointchris/ingestion/publicweb"
)

// postsSite is one site whose sitemap a poll reads.
type postsSite struct {
	sitemap string
	// host is the host of each URL that counts.
	host string
	// sections are the paths whose each URL one segment below counts as a
	// post, such as news/<slug>. Every other URL of the sitemap counts as
	// none, such as a listing, a page in another language, or a chapter of a
	// guide, which its guide's own page links.
	sections []string
}

// postsSites are the sites that a poll reads.
var postsSites = []postsSite{
	{sitemap: "https://www.anthropic.com/sitemap.xml", host: "www.anthropic.com", sections: []string{"news", "research"}},
	{sitemap: "https://claude.com/sitemap.xml", host: "claude.com", sections: []string{"resources/articles", "resources/guides"}},
}

// sitemapTypes are the media types that a sitemap may answer as.
var sitemapTypes = []string{"application/xml", "text/xml"}

// What a read of the sitemaps counts, by the name its log line counts it
// under.
const (
	// countBaselinePosts is a post that a site's first read recorded.
	countBaselinePosts = "baseline_posts"
	countNewPost       = "new_post"
)

// postsCursor is the posts' position.
type postsCursor struct {
	// Seen holds the URL of each post that a poll read, as encodeIDs writes
	// the ids. A URL's id is the 8 bytes that its url key names in hex.
	Seen string `json:"seen"`
	// Sites names each site whose sitemap a poll read, so a site's first
	// read records its posts and answers none.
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
	url, section string
}

// sitemapPosts are the URLs of body, a sitemap, that sit one segment below
// one of site's sections, each canonical, in the sitemap's order.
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
		out = append(out, post{url: canonical, section: site.sections[i]})
	}
	return out, nil
}

// readPosts reads each site's sitemap and answers the posts' next position,
// and each post URL that no poll read before. A site's first read records
// each post URL and answers none of them. A first read that finds no post is
// refused, so an empty baseline never lets the next read answer the site's
// back catalog.
func (p Poller) readPosts(ctx context.Context, was postsCursor, out *polling.Outcome) (postsCursor, []post, error) {
	seen := map[id]bool{}
	if was.Seen != "" {
		var err error
		if seen, err = decodeIDs(was.Seen); err != nil {
			return postsCursor{}, nil, err
		}
	}
	position := postsCursor{Sites: slices.Clone(was.Sites)}
	var fresh []post
	for _, site := range postsSites {
		body, err := p.read(ctx, site.sitemap, 0, sitemapTypes...)
		if err != nil {
			return postsCursor{}, nil, err
		}
		posts, err := sitemapPosts(body, site)
		if err != nil {
			return postsCursor{}, nil, err
		}
		first := !slices.Contains(was.Sites, site.host)
		if len(posts) == 0 {
			empty := fmt.Sprintf("%s holds no URL below %s", site.sitemap, strings.Join(site.sections, " or "))
			if first {
				return postsCursor{}, nil, errors.New(empty)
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
			out.Counts[countNewPost]++
			fresh = append(fresh, pt)
		}
		if first {
			position.Sites = append(position.Sites, site.host)
		}
	}
	slices.Sort(position.Sites)
	position.Seen = encodeIDs(seen)
	return position, fresh, nil
}

// postText is a post as a week's item quotes it.
type postText struct {
	post
	title, text string
	// unread says why the item quotes no text of the post.
	unread string
}

// readPost GETs pt's page and reads its title and its main text. A page that
// refuses the GET, or whose main text no reader finds, is quoted by its URL
// alone, with the reason.
func (p Poller) readPost(ctx context.Context, pt post) postText {
	out := postText{post: pt}
	page, _, refused := p.pages.Read(ctx, pt.url)
	if refused != nil {
		out.unread = "The GET of its page was refused: " + refused.Reason
		return out
	}
	out.title = publicweb.PageTitle(page)
	text, err := p.article(ctx, page)
	switch {
	case err != nil:
		out.unread = "Its main text could not be read: " + err.Error()
	case strings.TrimSpace(text) == "":
		out.unread = "Its page holds no main text."
	default:
		out.text = text
	}
	return out
}

// writePosts writes the section of a week's item that holds each new post's
// main text, up to bound characters, under its title.
func writePosts(b *strings.Builder, posts []postText, bound int) {
	fmt.Fprintf(b, "\n## Posts\n\nEach new post's main text, up to %d characters. The rest is at the post's URL.\n", bound)
	for _, pt := range posts {
		title := cmp.Or(pt.title, pt.url)
		fmt.Fprintf(b, "\n### %s\n\n%s, under %s\n\n", title, pt.url, pt.section)
		if pt.unread != "" {
			b.WriteString(pt.unread + "\n")
			continue
		}
		b.WriteString(opening(pt.text, bound) + "\n")
	}
}
