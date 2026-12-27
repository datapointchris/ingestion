// Package redditexport reads an export that the Reddit bookmarklet wrote, in
// the form a store keeps it, and splits it into one save each. Reddit answers
// its JSON only to a logged-in page, so a browser downloads each export and a
// person drops the file.
//
// The stored form is the bookmarklet's JSON with its keys sorted, its HTML
// characters escaped, a machine field added, and a large file split into parts.
// A part is a whole export that its part field places, so a JSON decoder reads
// every one of those alike.
//
// Land lands an export as an item of its own and each save as its child, so a
// connector that receives exports calls it rather than composing the two. The
// package registers Land as the drop handler of Format. Where a drop connector
// names Format, each file dropped into it lands through Land.
package redditexport

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"slices"
	"time"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/landing"
	"github.com/datapointchris/ingestion/store"
)

// Format is the format a drop connector names to land each file it takes as
// a Reddit export: the export as an item, and each save as its child.
const Format = "reddit-export"

// Zone is the zone of every item that Land lands, because Reddit's users wrote
// it. A connector naming Format declares it, or the set is refused.
const Zone = store.Outside

func init() {
	connectors.RegisterDropHandler(Format, Zone, Accepts, landDrop)
	landing.RegisterSourceTime(MediaTypeSave, saveCreated)
	// A subreddit's only identifier is its name, which an outsider chose, so a save's channel
	// has no ChannelID.
	landing.RegisterSightingRoles(landing.SightingRoles{Channel: FieldSubreddit, ChannelFormat: "r/%s"})
}

// landDrop lands a dropped file through Land, under the connector's name and
// tags, and answers the export's arrival, then each save's.
func landDrop(ctx context.Context, l *landing.Lander, d connectors.Drop) ([]landing.Landed, error) {
	landed, err := Land(ctx, l, Drop{Connector: d.Connector.Name, Name: d.Name, Tags: d.Connector.Tags, Raw: d.Body})
	if err != nil {
		return nil, err
	}
	return append([]landing.Landed{landed.Export}, landed.Saves...), nil
}

// threadNeverFetched is why a top post carries no thread where its export
// holds no entry for it.
const threadNeverFetched = "the export ended before this thread was fetched"

// The kinds an export names, one per bookmarklet mode.
const (
	KindSaved  = "reddit-saved"
	KindTop    = "reddit-top"
	KindThread = "reddit-thread"
)

// Kinds are the kinds that Parse reads, which the push's published schema
// names too.
var Kinds = []string{KindSaved, KindTop, KindThread}

// Accepts says what file Format takes and what writes it. The drop command's
// help lists it, and Parse's refusal of a file that is not one names it.
const Accepts = "the JSON object that the Reddit export bookmarklet writes, of kind " +
	KindSaved + ", " + KindTop + " or " + KindThread

// The media types of an export and of one save split from it.
const (
	MediaTypeExport = "application/x-reddit-export+json"
	MediaTypeSave   = "application/x-reddit-save+json"
)

// FieldSubreddit names the field of a save's sighting that holds its
// subreddit, as Reddit spells it, for a routing rule's match to name.
const FieldSubreddit = "subreddit"

// Export is one export. Which fields are set depends on Kind.
type Export struct {
	Kind         string    `json:"kind"`
	Exporter     string    `json:"exporter"`
	ExportedAt   time.Time `json:"exported_at"`
	ExportedFrom string    `json:"exported_from"`
	Complete     bool      `json:"complete"`
	Error        string    `json:"error,omitempty"`
	// Machine is the box that stored the export.
	Machine string `json:"machine,omitempty"`
	// Part places a stored part within the file it was split from.
	Part *Part `json:"part,omitempty"`

	User      string            `json:"user,omitempty"`
	Requested int               `json:"requested,omitempty"`
	Items     []json.RawMessage `json:"items,omitempty"`
	// FirstPosition is the saved-list position of Items[0] where a part
	// starts partway down the list.
	FirstPosition int `json:"first_position,omitempty"`

	Period     string      `json:"period,omitempty"`
	Subreddits []Subreddit `json:"subreddits,omitempty"`

	Fullname string          `json:"fullname,omitempty"`
	Listing  json.RawMessage `json:"listing,omitempty"`
}

// Part places a stored part within the file it was split from.
type Part struct {
	Index int `json:"index"`
	Of    int `json:"of"`
}

// Subreddit is one subreddit's top posts and each post's thread, by fullname.
type Subreddit struct {
	Name      string                     `json:"name"`
	Limit     int                        `json:"limit"`
	FirstRank int                        `json:"first_rank,omitempty"`
	Listing   listing                    `json:"listing"`
	Threads   map[string]json.RawMessage `json:"threads"`
}

type listing struct {
	Data struct {
		Children []json.RawMessage `json:"children"`
	} `json:"data"`
}

// thing is as much of a post (t3) or a comment (t1) as a save is named and
// dated by. CreatedUTC is the Unix seconds when it was posted.
type thing struct {
	Kind string `json:"kind"`
	Data struct {
		Name       string  `json:"name"`
		Subreddit  string  `json:"subreddit"`
		Title      string  `json:"title"`
		LinkTitle  string  `json:"link_title"`
		Permalink  string  `json:"permalink"`
		CreatedUTC float64 `json:"created_utc"`
	} `json:"data"`
}

// created is when t was posted, and zero where Reddit gave no time.
func (t thing) created() time.Time {
	if t.Data.CreatedUTC <= 0 {
		return time.Time{}
	}
	whole, frac := math.Modf(t.Data.CreatedUTC)
	return time.Unix(int64(whole), int64(frac*1e9)).UTC()
}

// saveCreated reads a save's bytes, as Save.Bytes holds them, and answers
// when its post or comment was posted.
func saveCreated(body io.Reader) (time.Time, error) {
	var entry saved
	if err := json.NewDecoder(body).Decode(&entry); err != nil {
		return time.Time{}, err
	}
	var t thing
	if err := json.Unmarshal(entry.Child, &t); err != nil {
		return time.Time{}, err
	}
	return t.created(), nil
}

// saved is one entry of a saved export: the save and its thread, which is
// null where Reddit refused it and ThreadError says how.
type saved struct {
	Child       json.RawMessage `json:"child"`
	Thread      json.RawMessage `json:"thread"`
	ThreadError string          `json:"thread_error,omitempty"`
}

// Parse reads one export, and refuses a file that the bookmarklet did not write.
func Parse(raw []byte) (Export, error) {
	var e Export
	if err := json.Unmarshal(raw, &e); err != nil {
		return e, fmt.Errorf("not a Reddit export: expected %s: %w", Accepts, err)
	}
	if !slices.Contains(Kinds, e.Kind) {
		return e, fmt.Errorf("not a Reddit export: kind %q is not %s, %s or %s", e.Kind, KindSaved, KindTop, KindThread)
	}
	if e.ExportedAt.IsZero() {
		return e, fmt.Errorf("the %s export names no exported_at", e.Kind)
	}
	return e, nil
}

// Save is one post or comment that an export carries, with its thread.
type Save struct {
	// Fullname is Reddit's name for the thing, such as t3_aq7ggd.
	Fullname  string
	Subreddit string
	// Title is a post's title, or for a comment the title of its post.
	Title string
	// URL is the thing's permalink on reddit.com.
	URL string
	// Created is when the thing was posted, and zero where Reddit gave no
	// time. Reddit's saved listing holds no time of the save itself, and a
	// thing is saved no earlier than it was posted.
	Created time.Time
	// Bytes is the save as a JSON object of child, the thing as Reddit gave
	// it, and thread, its thread's listing. A save from a saved export is the
	// export's entry unchanged.
	Bytes []byte
}

// Key is the save's item key, reddit/<fullname>.
func (s Save) Key() (string, error) { return itemkey.FromRedditFullname(s.Fullname) }

// Saves splits e into one save per post or comment it carries, in its order.
func (e Export) Saves() ([]Save, error) {
	var out []Save
	switch e.Kind {
	case KindSaved:
		for i, raw := range e.Items {
			var entry saved
			if err := json.Unmarshal(raw, &entry); err != nil {
				return nil, fmt.Errorf("saved entry %d: %w", i+1, err)
			}
			s, err := saveOf(entry.Child, raw)
			if err != nil {
				return nil, fmt.Errorf("saved entry %d: %w", i+1, err)
			}
			out = append(out, s)
		}
	case KindTop:
		for _, sub := range e.Subreddits {
			for i, child := range sub.Listing.Data.Children {
				var t thing
				if err := json.Unmarshal(child, &t); err != nil {
					return nil, fmt.Errorf("r/%s's post %d: %w", sub.Name, i+1, err)
				}
				thread, fetched := sub.Threads[t.Data.Name]
				entry := saved{Child: child, Thread: thread}
				var failed struct {
					Error string `json:"error"`
				}
				switch {
				case !fetched:
					entry.ThreadError = threadNeverFetched
				case json.Unmarshal(thread, &failed) == nil && failed.Error != "":
					entry.Thread, entry.ThreadError = nil, failed.Error
				}
				raw, err := json.Marshal(entry)
				if err != nil {
					return nil, err
				}
				s, err := saveOf(child, raw)
				if err != nil {
					return nil, fmt.Errorf("r/%s's post %d: %w", sub.Name, i+1, err)
				}
				out = append(out, s)
			}
		}
	case KindThread:
		var parts []listing
		if err := json.Unmarshal(e.Listing, &parts); err != nil || len(parts) == 0 || len(parts[0].Data.Children) == 0 {
			return nil, fmt.Errorf("the thread export holds no post: %v", err)
		}
		child := parts[0].Data.Children[0]
		raw, err := json.Marshal(saved{Child: child, Thread: e.Listing})
		if err != nil {
			return nil, err
		}
		s, err := saveOf(child, raw)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

// OneThread is the one save that raw carries, with its thread, as a push of
// one thread sends it. It refuses, with connectors.Refused, a file that is not
// a whole export, and an export that carries no save, more than one, or a save
// whose thread it lacks, naming which.
func OneThread(raw []byte) (Save, error) {
	e, err := Parse(raw)
	if err == nil && !e.Complete {
		err = fmt.Errorf("the %s export did not finish: %s", e.Kind, cmp.Or(e.Error, "it names no error"))
	}
	var saves []Save
	if err == nil {
		saves, err = e.Saves()
	}
	switch {
	case err != nil:
	case len(saves) == 0:
		err = fmt.Errorf("the %s export carries no save, and a push carries one thread", e.Kind)
	case len(saves) > 1:
		err = fmt.Errorf("the %s export carries %d saves, and a push carries one thread", e.Kind, len(saves))
	default:
		var carries bool
		if carries, err = CarriesThread(saves[0].Bytes); err == nil && !carries {
			var entry saved
			_ = json.Unmarshal(saves[0].Bytes, &entry)
			err = fmt.Errorf("the save %s carries no thread: %s", saves[0].Fullname, cmp.Or(entry.ThreadError, "the export holds none"))
		}
		if err == nil {
			_, err = saves[0].Key()
		}
	}
	if err != nil {
		return Save{}, connectors.Refused(err)
	}
	return saves[0], nil
}

// CarriesThread says whether a save's bytes, as Save.Bytes holds them, carry
// its thread's listing. A save whose thread Reddit refused holds a null one.
func CarriesThread(save []byte) (bool, error) {
	var entry saved
	if err := json.Unmarshal(save, &entry); err != nil {
		return false, err
	}
	thread := bytes.TrimSpace(entry.Thread)
	return len(thread) > 0 && !bytes.Equal(thread, []byte("null")), nil
}

// Sent is a Reddit export that a request carries whole, such as a push's
// reddit_export. It keeps its bytes as sent, so the export's item holds what
// a drop of the same file holds, and Parse reads it as it reads a dropped
// file. Its published schema is Pushed's.
type Sent struct{ raw []byte }

// UnmarshalJSON keeps raw as sent.
func (s *Sent) UnmarshalJSON(raw []byte) error {
	s.raw = bytes.Clone(raw)
	return nil
}

// MarshalJSON writes the bytes as sent.
func (s Sent) MarshalJSON() ([]byte, error) { return s.raw, nil }

// Bytes is the export as sent.
func (s Sent) Bytes() []byte { return s.raw }

// JSONSchemaAlias names the type whose schema a request's export is published
// under.
func (Sent) JSONSchemaAlias() any { return Pushed{} }

// Pushed is a Reddit export as a request's published schema describes it: the
// fields that Parse and Saves read. Reddit's own JSON inside it stays open,
// and so does every other field that the bookmarklet or a store writes,
// because the export lands as sent.
type Pushed struct {
	// Kind is the bookmarklet's mode: a saved list's page, a subreddit's top
	// posts, or one thread.
	Kind string `json:"kind"`
	// ExportedAt is when the export was written.
	ExportedAt time.Time `json:"exported_at"`
	// Complete is false where the export stopped partway, and no such export
	// lands.
	Complete bool `json:"complete"`
	// Error is why an export stopped partway.
	Error string `json:"error,omitempty"`
	// Fullname is the post of a reddit-thread export, such as t3_aq7ggd.
	Fullname string `json:"fullname,omitempty"`
	// Listing is a reddit-thread export's thread, as Reddit's JSON for the
	// thread's page gives it: the post's listing, then its comments'.
	Listing json.RawMessage `json:"listing,omitempty"`
	// Items are a reddit-saved export's entries. Each holds a save as Reddit
	// gave it under child, and its thread's listing under thread. The thread
	// is null where Reddit refused it, and thread_error says how.
	Items []json.RawMessage `json:"items,omitempty"`
	// Subreddits are a reddit-top export's subreddits. Each holds its name,
	// its listing of top posts as Reddit gave it, and each post's thread by
	// fullname under threads.
	Subreddits []json.RawMessage `json:"subreddits,omitempty"`
}

// Drop is one stored export, as a connector delivers it.
type Drop struct {
	// Connector names the connector that delivered the export.
	Connector string
	// Name is the connector's own name for the export, such as its file's.
	Name string
	// Tags are the connector's tags for the export and every save in it.
	Tags []string
	// SaveTags are tags that each save takes beside Tags and the export does
	// not, such as a push's label, which places the save and not its export.
	SaveTags []string
	// SaveContext is the moment that a person's capture of the export was made
	// in, a JSON object that each save's sighting keeps whole.
	SaveContext json.RawMessage
	Raw         []byte
}

// Landed is what one export's landing wrote: the export's own item, then
// each save's in the export's order.
type Landed struct {
	Export landing.Landed
	Saves  []landing.Landed
}

// Prepared is an export whose bytes, and each save's, are on the volume, so it
// lands in a write that holds no file I/O.
type Prepared struct {
	export landing.Prepared
	saves  []landing.Prepared
}

// Land lands d as an item of its own, keyed by its bytes, then each save it
// carries as that item's child under reddit/<fullname>, all in one write. A
// save's sighting records the export's key as its cursor, which names the
// drop it came in, and its subreddit under FieldSubreddit. A save's source
// time is when its thing was posted. Every arrival takes Zone. A save that an
// earlier export landed keeps that export as its parent, and its first bytes.
//
// Land refuses a file that is not a whole export before it writes anything,
// as Prepare does.
func Land(ctx context.Context, l *landing.Lander, d Drop) (Landed, error) {
	p, err := Prepare(ctx, l, d)
	if err != nil {
		return Landed{}, err
	}
	landed, err := l.LandAll(ctx, append([]landing.Prepared{p.export}, p.saves...))
	if err != nil {
		return Landed{}, fmt.Errorf("land the export: %w", err)
	}
	return Landed{Export: landed[0], Saves: landed[1:]}, nil
}

// Prepare reads d, and writes its bytes and each save's to the volume for
// LandIn. It refuses a file that is not a whole export before it writes
// anything, and marks that refusal with connectors.Refused. An export whose
// complete is false is refused naming the bookmarklet's error, so a fetch that
// failed partway is exported again rather than taken for this month's saves.
func Prepare(ctx context.Context, l *landing.Lander, d Drop) (Prepared, error) {
	e, err := Parse(d.Raw)
	if err != nil {
		return Prepared{}, connectors.Refused(err)
	}
	if !e.Complete {
		reason := e.Error
		if reason == "" {
			reason = "it names no error"
		}
		return Prepared{}, connectors.Refused(fmt.Errorf("the %s export did not finish, so export again and drop the new file: %s", e.Kind, reason))
	}
	saves, err := e.Saves()
	if err != nil {
		return Prepared{}, connectors.Refused(err)
	}
	keys := make([]string, len(saves))
	for i, s := range saves {
		if keys[i], err = s.Key(); err != nil {
			return Prepared{}, connectors.Refused(err)
		}
	}
	var out Prepared
	out.export, err = l.Prepare(ctx, landing.Arrival{
		Connector: d.Connector, Zone: Zone, MediaType: MediaTypeExport,
		ExternalKey: d.Name, Tags: d.Tags, Body: bytes.NewReader(d.Raw),
	})
	if err != nil {
		return Prepared{}, fmt.Errorf("keep the export's bytes: %w", err)
	}
	saveTags := append(slices.Clone(d.Tags), d.SaveTags...)
	for i, s := range saves {
		var fields map[string]string
		if s.Subreddit != "" {
			fields = map[string]string{FieldSubreddit: s.Subreddit}
		}
		prepared, err := l.Prepare(ctx, landing.Arrival{
			Connector: d.Connector, Zone: Zone, Key: keys[i], MediaType: MediaTypeSave,
			ExternalKey: s.Fullname, Tags: saveTags, Fields: fields, CursorPosition: out.export.Key(), Title: s.Title, URL: s.URL,
			SourceTime: s.Created, Parent: out.export.Key(), Body: bytes.NewReader(s.Bytes), Context: d.SaveContext,
		})
		if err != nil {
			return Prepared{}, fmt.Errorf("keep %s's bytes: %w", keys[i], err)
		}
		out.saves = append(out.saves, prepared)
	}
	return out, nil
}

// LandIn lands p in the write tx: the export's item, then each save's.
func (p Prepared) LandIn(ctx context.Context, l *landing.Lander, tx *store.Tx) (Landed, error) {
	var out Landed
	var err error
	if out.Export, err = l.LandPrepared(ctx, tx, p.export); err != nil {
		return Landed{}, fmt.Errorf("land the export: %w", err)
	}
	for _, s := range p.saves {
		landed, err := l.LandPrepared(ctx, tx, s)
		if err != nil {
			return Landed{}, fmt.Errorf("land %s: %w", s.Key(), err)
		}
		out.Saves = append(out.Saves, landed)
	}
	return out, nil
}

func saveOf(child, raw json.RawMessage) (Save, error) {
	var t thing
	if err := json.Unmarshal(child, &t); err != nil {
		return Save{}, err
	}
	if t.Data.Name == "" {
		return Save{}, fmt.Errorf("a %s names no fullname", t.Kind)
	}
	title := t.Data.Title
	if t.Kind == "t1" {
		title = t.Data.LinkTitle
	}
	s := Save{Fullname: t.Data.Name, Subreddit: t.Data.Subreddit, Title: title, Created: t.created(), Bytes: raw}
	if t.Data.Permalink != "" {
		s.URL = "https://www.reddit.com" + t.Data.Permalink
	}
	return s, nil
}
