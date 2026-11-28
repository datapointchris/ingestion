package anthropic

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/polling"
	"github.com/datapointchris/ingestion/publicweb"
	"github.com/datapointchris/ingestion/server"
)

// LinkLandings answers how a link keyed key lands, where link is its
// canonical URL, as extract.Registry answers the push route too.
type LinkLandings interface {
	LinkLanding(key, link string) server.LinkLanding
}

// Poller reads Anthropic's indexes for each anthropic connector's poll.
type Poller struct {
	pages publicweb.Reader
	links LinkLandings
	now   func() time.Time
}

// NewPoller is the poller that GETs each index through pages, asks links how
// a post's link lands, and reads the week from now.
func NewPoller(pages publicweb.Reader, links LinkLandings, now func() time.Time) Poller {
	return Poller{pages: pages, links: links, now: now}
}

// indexes are the indexes that a connector may name, each with the poll that
// reads it. A connector's rules and its poll both read this one map.
var indexes = map[string]func(Poller, context.Context, polling.Poll) polling.Outcome{
	IndexReleases: Poller.pollReleases,
	IndexDocs:     Poller.pollDocs,
	IndexPosts:    Poller.pollPosts,
}

// indexNames names each index, sorted, as "a, b or c".
func indexNames() string {
	names := slices.Sorted(maps.Keys(indexes))
	return strings.Join(names[:len(names)-1], ", ") + " or " + names[len(names)-1]
}

// Poll reads the index that the connector's source_parameters name.
func (p Poller) Poll(ctx context.Context, poll polling.Poll) polling.Outcome {
	index := poll.Connector.SourceParameters[ParameterIndex]
	read, ok := indexes[index]
	if !ok {
		return failed(fmt.Errorf("connector %s names %s %q, which is not %s", poll.Connector.Name, ParameterIndex, index, indexNames()))
	}
	return read(p, ctx, poll)
}

// lastEnded is the newest ISO week that has ended at now: the week before
// now's. A week's item lands once its week is lastEnded or older.
func lastEnded(now time.Time) string { return itemkey.ISOWeek(now.AddDate(0, 0, -7)) }

// read GETs the index at link, of one of mediaTypes, and of up to bound
// bytes where bound is not zero.
func (p Poller) read(ctx context.Context, link string, bound int, mediaTypes ...string) ([]byte, error) {
	r := p.pages.Accepting(mediaTypes...)
	if bound > 0 {
		r = r.UpTo(bound)
	}
	body, _, refused := r.Read(ctx, link)
	if refused != nil {
		return nil, fmt.Errorf("the GET of %s was refused: %s", link, refused.Reason)
	}
	return body, nil
}

// readCursor reads the connector's cursor into position, and says whether it
// held one.
func readCursor(poll polling.Poll, position any) (bool, error) {
	if poll.Cursor == nil {
		return false, nil
	}
	if err := json.Unmarshal([]byte(*poll.Cursor), position); err != nil {
		return true, fmt.Errorf("the connector's cursor is not an %s index's position: %w", Source, err)
	}
	return true, nil
}

// withCursor is out moving the connector's cursor to position, or keeping it
// where position writes what was already there.
func withCursor(out polling.Outcome, was *string, position any) polling.Outcome {
	raw, err := json.Marshal(position)
	if err != nil {
		return failed(fmt.Errorf("write the connector's cursor: %w", err))
	}
	if was != nil && *was == string(raw) {
		return out
	}
	written := string(raw)
	out.Cursor = &written
	return out
}

// failed is a poll that err stopped before it landed anything. The
// connector's backoff makes it due again, and the cursor stays where it was.
func failed(err error) polling.Outcome {
	reason := err.Error()
	return polling.Outcome{Error: &reason}
}

// id is what a cursor keeps of s, such as a page's URL: the first 8 bytes of
// its SHA-256, which are also the bytes that a url key names in hex.
type id [8]byte

func idOf(s []byte) id {
	sum := sha256.Sum256(s)
	return id(sum[:8])
}

// sortedIDs are the keys of m, in byte order.
func sortedIDs[V any](m map[id]V) []id {
	out := make([]id, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.SortFunc(out, func(a, b id) int { return bytes.Compare(a[:], b[:]) })
	return out
}

// encodeIDs writes ids sorted, 8 bytes each, as one unpadded base64url
// string, the most compact form that JSON carries as is.
func encodeIDs(ids map[id]bool) string {
	raw := make([]byte, 0, len(ids)*len(id{}))
	for _, i := range sortedIDs(ids) {
		raw = append(raw, i[:]...)
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

// decodeIDs reads what encodeIDs wrote.
func decodeIDs(s string) (map[id]bool, error) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(raw)%len(id{}) != 0 {
		return nil, fmt.Errorf("the cursor's ids are not unpadded base64url of 8 bytes each")
	}
	out := make(map[id]bool, len(raw)/len(id{}))
	for i := 0; i < len(raw); i += len(id{}) {
		out[id(raw[i:i+len(id{})])] = true
	}
	return out, nil
}

// encodePairs writes each page's id and its text's id, sorted by the page,
// 16 bytes each, as one unpadded base64url string.
func encodePairs(pairs map[id]id) string {
	raw := make([]byte, 0, len(pairs)*2*len(id{}))
	for _, k := range sortedIDs(pairs) {
		v := pairs[k]
		raw = append(append(raw, k[:]...), v[:]...)
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

// decodePairs reads what encodePairs wrote.
func decodePairs(s string) (map[id]id, error) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	const pair = 2 * len(id{})
	if err != nil || len(raw)%pair != 0 {
		return nil, fmt.Errorf("the cursor's pages are not unpadded base64url of 16 bytes each")
	}
	out := make(map[id]id, len(raw)/pair)
	for i := 0; i < len(raw); i += pair {
		out[id(raw[i:i+len(id{})])] = id(raw[i+len(id{}) : i+pair])
	}
	return out, nil
}
