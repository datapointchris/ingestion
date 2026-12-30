// Package landing lands each arrival of an artifact. It keeps the bytes under
// their SHA-256, or references the file where it already lives under a named
// root. It writes the item under the key that itemkey derived, and one sighting
// per connector. This is a claim check over content-addressed storage, as an
// OCI registry keeps layers: a row names bytes by their hash, and the bytes are
// on disk before the row is written.
//
// An arrival that repeats one already landed writes nothing, so a connector may
// deliver an artifact again without a second item, blob or sighting.
package landing

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/store"
)

// ErrBytesMissing is a blob row whose bytes neither the volume nor a live home
// holds. A live home counts as lacking them only where its file holds other
// bytes, or where its root lists files and none at its path.
var ErrBytesMissing = errors.New("the blob's bytes are missing")

// errNoFileAtHome is a home whose root lists files and holds no regular file
// at the home's path.
var errNoFileAtHome = errors.New("no file at the home's path")

// HomeUnread is a blob whose bytes are kept only by reference, at a live home
// that could not be read. The home may still hold them, so a later read may
// find them.
type HomeUnread struct{ err error }

func (e *HomeUnread) Error() string { return "a home could not be read: " + e.err.Error() }
func (e *HomeUnread) Unwrap() error { return e.err }

// ErrKeyMismatch is an arrival naming a key other than the one its link or its
// bytes derive.
var ErrKeyMismatch = errors.New("the key is not the one its link or bytes derive")

// ErrInvalidArrival is an arrival that LandIn refuses before it writes, for
// what the arrival itself holds.
var ErrInvalidArrival = errors.New("the arrival is not one that lands")

var namePattern = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)

// Config is what landing writes to.
type Config struct {
	Store *store.Store
	Blobs *Blobs
	// Homes maps each named root, such as books, to the directory it names. A
	// file under a root is referenced in place rather than copied.
	Homes map[string]string
	// QueueParse queues the parse of an item new to the store, in the write
	// that adds it. It runs again in the write that gives bytes to an item
	// that held none, or that a fetched page retypes. Nil queues none.
	QueueParse func(context.Context, *store.Tx, store.Item) error
	// Sighted runs in the write that adds a sighting to an item the store
	// already held, under the item's key, such as the gates run again. Nil
	// runs nothing.
	Sighted func(ctx context.Context, tx *store.Tx, key string) error
}

// Lander lands arrivals.
type Lander struct {
	store      *store.Store
	blobs      *Blobs
	homes      map[string]string
	queueParse func(context.Context, *store.Tx, store.Item) error
	sighted    func(context.Context, *store.Tx, string) error
}

// New is a lander over cfg. It refuses a root whose name is not lowercase
// letters, digits and hyphens, or whose directory is not absolute.
func New(cfg Config) (*Lander, error) {
	for name, dir := range cfg.Homes {
		if !namePattern.MatchString(name) {
			return nil, fmt.Errorf("a home's root is named in lowercase letters, digits and hyphens, not %q", name)
		}
		if !filepath.IsAbs(dir) {
			return nil, fmt.Errorf("home root %s names %q, which is not an absolute directory", name, dir)
		}
	}
	return &Lander{store: cfg.Store, blobs: cfg.Blobs, homes: cfg.Homes, queueParse: cfg.QueueParse, sighted: cfg.Sighted}, nil
}

// Home is a file that already lives under a named root.
type Home struct {
	Root string
	// Path is the file's place below its root, with forward slashes, such as
	// a/b.pdf. It must stay below the root.
	Path string
}

// Arrival is one connector's delivery of one artifact.
type Arrival struct {
	// Connector names the connector that delivered the artifact.
	Connector string
	// Zone says who wrote the content: the connector's declared default, or
	// what the push route read from the request.
	Zone store.Zone
	// Key is the item's key, as itemkey makes it. Empty takes the key that URL
	// derives, or else the bytes' key, file/<first 16 hex of their SHA-256>.
	// Land refuses a reddit, youtube or url key that differs from URL's, and a
	// file key that differs from the bytes'. A home's file is keyed by its bytes.
	Key       string
	MediaType string
	// ExternalKey is the connector's own key for the artifact. Empty keeps
	// the sighting's, or records the item's key on a first sighting.
	ExternalKey string
	Tags        []string
	// Fields are values read from the source's payload, such as a Reddit
	// save's subreddit. A later arrival's value replaces the sighting's.
	Fields map[string]string
	// Metrics are the source's counts by name, such as a video's views. A
	// later arrival's value replaces the sighting's.
	Metrics        map[string]int64
	CursorPosition string
	Title          string
	// URL is the item's own URL, such as a Reddit post's permalink.
	URL string
	// SourceTime is when the artifact was made at its source, such as a
	// Reddit post's creation, and zero where the source gives none. An item
	// keeps the first that any arrival gives it.
	SourceTime time.Time
	// Parent is the key of the item this one was split from, such as the
	// Reddit export that carried a save.
	Parent string
	// ParentFlowID is the flow of the write that delivered the artifact.
	// Empty takes the parent's flow, where a parent is named.
	ParentFlowID string
	// Body is the artifact's bytes. An item that already holds bytes keeps
	// them, and its Body is not read. Nil lands no bytes.
	Body io.Reader
	// Home names a file that already lives under a named root. Its bytes are
	// hashed where they lie, and referenced rather than copied.
	Home *Home
	// BlobSHA256 names bytes that the volume already keeps, as a poll's
	// worker keeps a page through the blob route before it reports the page's
	// arrival. Land and LandIn refuse a blob that the store holds no row of.
	BlobSHA256 string
	// Context is the moment that a person's capture was made in, a JSON
	// object that the sighting keeps whole. A later arrival's context
	// replaces the sighting's, and nil leaves it as it is.
	Context json.RawMessage
}

// Landed is what an arrival wrote.
type Landed struct {
	Key string
	// SHA256 names the arrival's bytes, and is "" where it read none.
	SHA256    string
	ItemAdded bool
	// BytesFilled says that the arrival gave bytes to an item that held none,
	// such as a feed's entry for a pushed page whose GET was refused.
	BytesFilled   bool
	SightingAdded bool
	BlobAdded     bool
	HomeAdded     bool
	// Changed is false where the arrival repeated one already landed, and
	// wrote nothing.
	Changed bool
}

// Land lands the arrival a. Bytes go to the volume, or are hashed in place,
// before any row names them. The item, its blob row, its home, its sighting
// and a new item's parse task are then written in one transaction. A new
// sighting of an item the store held runs the sighted hook in that
// transaction. An item takes the strictest zone of its sightings and its
// parent.
func (l *Lander) Land(ctx context.Context, a Arrival) (Landed, error) {
	p, err := l.Prepare(ctx, a)
	if err != nil {
		return Landed{}, err
	}
	landed, err := l.LandAll(ctx, []Prepared{p})
	if err != nil {
		return Landed{}, err
	}
	return landed[0], nil
}

// Prepared is an arrival whose bytes are on the volume, or hashed in place,
// and whose key is settled, so it lands in a write that holds no file I/O.
type Prepared struct {
	arrival  Arrival
	key      string
	written  *Written
	modified string
}

// Key is the key that the arrival lands under.
func (p Prepared) Key() string { return p.key }

// Prepare does what Land does before its write. It checks a, keeps its bytes
// in the blob store or hashes its home, and settles its key. An item that already
// holds bytes keeps them, so a's bytes are not written. A stop between Prepare
// and the write leaves bytes that no row names, as a stopped Land does.
func (l *Lander) Prepare(ctx context.Context, a Arrival) (Prepared, error) {
	if err := l.check(a); err != nil {
		return Prepared{}, err
	}
	if a.URL != "" {
		canonical, err := itemkey.CanonicalURL(a.URL)
		if err != nil {
			return Prepared{}, err
		}
		a.URL = canonical
	}
	key, err := linkKey(a)
	if err != nil {
		return Prepared{}, err
	}
	p := Prepared{arrival: a}
	switch {
	case a.Home != nil:
		w, mod, err := l.hashHome(*a.Home)
		if err != nil {
			return Prepared{}, err
		}
		p.written, p.modified = &w, mod
	case a.Body != nil:
		holds := false
		if key != "" {
			item, found, err := l.store.ItemRow(ctx, key)
			if err != nil {
				return Prepared{}, err
			}
			holds = found && item.BlobSHA256 != nil
		}
		if !holds {
			w, err := l.blobs.Write(ctx, a.Body, "")
			if err != nil {
				return Prepared{}, err
			}
			p.written = &w
		}
	}
	if p.key, err = bytesKey(key, a.Home != nil, p.written); err != nil {
		return Prepared{}, err
	}
	p.arrival.Body = nil
	return p, nil
}

// LandPrepared lands p in the write tx, such as one that also keeps a keyed
// request's answer.
func (l *Lander) LandPrepared(ctx context.Context, tx *store.Tx, p Prepared) (Landed, error) {
	return l.write(ctx, tx, p.arrival, p.key, p.written, p.modified)
}

// LandAll lands each of prepared in one write, in order, so a parent lands
// before the children that name it.
func (l *Lander) LandAll(ctx context.Context, prepared []Prepared) ([]Landed, error) {
	var landed []Landed
	err := l.store.Update(ctx, func(tx *store.Tx) error {
		landed = make([]Landed, 0, len(prepared))
		for _, p := range prepared {
			one, err := l.LandPrepared(ctx, tx, p)
			if err != nil {
				return err
			}
			landed = append(landed, one)
		}
		return nil
	})
	return landed, err
}

// LandIn lands the arrival a in the write tx, such as the one that ends a
// poll's lease. a carries no bytes and names no home, since bytes reach the
// volume before any row names them, and it may name a blob already kept. It
// refuses an arrival for what it holds with ErrInvalidArrival, before it
// writes.
func (l *Lander) LandIn(ctx context.Context, tx *store.Tx, a Arrival) (Landed, error) {
	key, err := l.keyIn(a)
	if err != nil {
		return Landed{}, fmt.Errorf("%w: %w", ErrInvalidArrival, err)
	}
	if a.URL != "" {
		a.URL, _ = itemkey.CanonicalURL(a.URL)
	}
	return l.write(ctx, tx, a, key, nil, "")
}

// keyIn is the key that LandIn lands a under, once a holds what LandIn takes.
func (l *Lander) keyIn(a Arrival) (string, error) {
	if a.Body != nil || a.Home != nil {
		return "", errors.New("an arrival landed in a write already open carries no bytes and names no home")
	}
	if err := l.check(a); err != nil {
		return "", err
	}
	if a.URL != "" {
		canonical, err := itemkey.CanonicalURL(a.URL)
		if err != nil {
			return "", err
		}
		a.URL = canonical
	}
	return linkKey(a)
}

// write records a under key in tx. It then queues the parse of an item that a
// adds or gives bytes to, and runs the sighted hook where a adds a sighting to
// an item the store held. Where a names a blob already kept, its row stands
// for the bytes.
func (l *Lander) write(ctx context.Context, tx *store.Tx, a Arrival, key string, w *Written, modified string) (Landed, error) {
	if w == nil && a.BlobSHA256 != "" {
		blob, ok, err := tx.Blob(ctx, a.BlobSHA256)
		if err != nil {
			return Landed{}, err
		}
		if !ok {
			return Landed{}, fmt.Errorf("%w: the store keeps no blob %s", ErrInvalidArrival, a.BlobSHA256)
		}
		w = &Written{SHA256: blob.SHA256, MD5: blob.MD5, Size: blob.SizeBytes}
	}
	landed, err := record(ctx, tx, a, key, w, modified)
	if err != nil {
		return landed, err
	}
	if (landed.ItemAdded || landed.BytesFilled) && l.queueParse != nil {
		item, _, err := tx.Item(ctx, key)
		if err != nil {
			return landed, err
		}
		if err := l.queueParse(ctx, tx, item); err != nil {
			return landed, err
		}
	}
	if landed.SightingAdded && !landed.ItemAdded && l.sighted != nil {
		return landed, l.sighted(ctx, tx, key)
	}
	return landed, nil
}

// linkKey is the key a names, or where it names none, the key its URL
// derives. A home's file is keyed by its bytes, so its URL derives nothing. It
// refuses a key of a link's kind that the URL does not derive.
func linkKey(a Arrival) (string, error) {
	if a.URL == "" || a.Home != nil {
		return a.Key, nil
	}
	derived, err := itemkey.FromURL(a.URL)
	if err != nil {
		return "", err
	}
	if a.Key == "" {
		return derived, nil
	}
	kind, _, _ := strings.Cut(a.Key, "/")
	if (kind == itemkey.Reddit || kind == itemkey.YouTube || kind == itemkey.URL) && !strings.Contains(a.Key, "#") && a.Key != derived {
		return "", fmt.Errorf("%w: %s derives %s, not %s", ErrKeyMismatch, a.URL, derived, a.Key)
	}
	return a.Key, nil
}

// bytesKey is key, or the key of the bytes w names where key is empty. It
// refuses a home's key, or a file key, that the bytes do not derive.
func bytesKey(key string, home bool, w *Written) (string, error) {
	if w == nil {
		return key, nil
	}
	derived, err := itemkey.FromFileSHA256(w.SHA256)
	if err != nil {
		return "", err
	}
	kind, _, _ := strings.Cut(key, "/")
	switch {
	case key == "":
		return derived, nil
	case (home || kind == itemkey.File && !strings.Contains(key, "#")) && key != derived:
		return "", fmt.Errorf("%w: the bytes derive %s, not %s", ErrKeyMismatch, derived, key)
	}
	return key, nil
}

func (l *Lander) check(a Arrival) error {
	switch {
	case !namePattern.MatchString(a.Connector):
		return fmt.Errorf("a connector is named in lowercase letters, digits and hyphens, not %q", a.Connector)
	case a.Zone != store.Outside && a.Zone != store.Owner:
		return fmt.Errorf("a zone is outside or owner, not %q", a.Zone)
	case a.MediaType == "":
		return errors.New("an arrival names its media type")
	case a.Body != nil && a.Home != nil:
		return errors.New("an arrival carries its bytes or names their home, not both")
	case a.BlobSHA256 != "" && (a.Body != nil || a.Home != nil):
		return errors.New("an arrival that names a kept blob carries no bytes and names no home")
	case a.Key == "" && a.URL == "" && a.Body == nil && a.Home == nil:
		return errors.New("an arrival with no key carries the link or the bytes its key is derived from")
	}
	if a.Key != "" {
		if err := itemkey.Check(a.Key); err != nil {
			return err
		}
	}
	if err := store.CheckMetrics(a.Metrics); err != nil {
		return err
	}
	if len(a.Context) > 0 {
		var object map[string]json.RawMessage
		if err := json.Unmarshal(a.Context, &object); err != nil || object == nil {
			return errors.New("a capture's context is a JSON object")
		}
	}
	if a.BlobSHA256 != "" {
		if err := CheckSHA256(a.BlobSHA256); err != nil {
			return err
		}
	}
	if a.Parent != "" {
		if err := itemkey.Check(a.Parent); err != nil {
			return fmt.Errorf("the parent: %w", err)
		}
		if a.Parent == a.Key {
			return errors.New("an item is not its own parent")
		}
	}
	if a.Home != nil {
		if _, ok := l.homes[a.Home.Root]; !ok {
			return fmt.Errorf("no home root is named %q", a.Home.Root)
		}
		if !filepath.IsLocal(filepath.FromSlash(a.Home.Path)) || filepath.ToSlash(filepath.Clean(filepath.FromSlash(a.Home.Path))) != a.Home.Path {
			return fmt.Errorf("a home's path is a clean path below its root, not %q", a.Home.Path)
		}
	}
	return nil
}

// hashHome reads the file at h, which os.Root keeps below its root through
// every symlink. It answers what its bytes are, and the file's modification
// time from before the read, so a write during the read leaves a time that
// differs and the next reader hashes the file again.
func (l *Lander) hashHome(h Home) (Written, string, error) {
	f, info, err := l.openHome(h.Root, h.Path)
	if err != nil {
		return Written{}, "", err
	}
	defer func() { _ = f.Close() }()
	w, err := Hash(f)
	return w, modifiedStamp(info.ModTime()), err
}

func (l *Lander) openHome(name, path string) (*os.File, os.FileInfo, error) {
	dir, ok := l.homes[name]
	if !ok {
		return nil, nil, fmt.Errorf("no home root is named %q", name)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, nil, fmt.Errorf("open home root %s: %w", name, err)
	}
	defer func() { _ = root.Close() }()
	f, err := root.Open(filepath.FromSlash(path))
	if errors.Is(err, fs.ErrNotExist) && listsAnything(root) {
		return nil, nil, fmt.Errorf("open %s:%s: %w", name, path, errNoFileAtHome)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("open %s:%s: %w", name, path, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("stat %s:%s: %w", name, path, err)
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, nil, fmt.Errorf("%s:%s is not a regular file: %w", name, path, errNoFileAtHome)
	}
	return f, info, nil
}

// listsAnything says whether root lists an entry. A share that failed to mount
// lists none, as the folder scan reads it too.
func listsAnything(root *os.Root) bool {
	dir, err := root.Open(".")
	if err != nil {
		return false
	}
	defer func() { _ = dir.Close() }()
	names, _ := dir.Readdirnames(1)
	return len(names) > 0
}

// modifiedStamp is a file's modification time as a home records it, to the
// nanosecond.
func modifiedStamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// record writes what a adds to the store, and nothing where it adds nothing.
func record(ctx context.Context, tx *store.Tx, a Arrival, key string, w *Written, modified string) (Landed, error) {
	landed := Landed{Key: key}
	existing, found, err := tx.Item(ctx, key)
	if err != nil {
		return landed, err
	}
	var parent store.Item
	if a.Parent != "" {
		var ok bool
		if parent, ok, err = tx.Item(ctx, a.Parent); err != nil {
			return landed, err
		} else if !ok {
			return landed, fmt.Errorf("parent %s: %w", a.Parent, store.ErrNoItem)
		}
	}
	if w != nil {
		landed.SHA256 = w.SHA256
		_, had, err := tx.Blob(ctx, w.SHA256)
		if err != nil {
			return landed, err
		}
		if !had {
			if err := tx.PutBlob(ctx, store.Blob{SHA256: w.SHA256, MD5: w.MD5, SizeBytes: w.Size, MediaType: a.MediaType}); err != nil {
				return landed, err
			}
			landed.BlobAdded = true
		}
	}
	homeChanged := false
	if a.Home != nil {
		if landed.HomeAdded, homeChanged, err = recordHome(ctx, tx, *a.Home, w.SHA256, modified); err != nil {
			return landed, err
		}
	}

	item := existing
	if !found {
		item = store.Item{Key: key, MediaType: a.MediaType, Zone: a.Zone}
		if flow := a.ParentFlowID; flow != "" {
			item.ParentFlowID = &flow
		} else if a.Parent != "" {
			item.ParentFlowID = &parent.FlowID
		}
	}
	merged := item
	merged.Zone = store.Stricter(item.Zone, a.Zone)
	if a.Parent != "" {
		merged.Zone = store.Stricter(merged.Zone, parent.Zone)
		merged.ParentKey = fill(merged.ParentKey, a.Parent)
	}
	if w != nil {
		merged.BlobSHA256 = fill(merged.BlobSHA256, w.SHA256)
	}
	merged.Title = fill(merged.Title, a.Title)
	merged.URL = fill(merged.URL, a.URL)
	if !a.SourceTime.IsZero() {
		merged.SourceTS = fill(merged.SourceTS, store.Stamp(a.SourceTime))
	}
	if !found || !reflect.DeepEqual(merged, existing) {
		if err := tx.PutItem(ctx, merged); err != nil {
			return landed, err
		}
		landed.ItemAdded = !found
		landed.BytesFilled = found && existing.BlobSHA256 == nil && merged.BlobSHA256 != nil
		landed.Changed = true
	}
	if found && merged.Zone != existing.Zone {
		if err := raiseChildren(ctx, tx, key, merged.Zone); err != nil {
			return landed, err
		}
	}

	sighting, had, err := tx.Sighting(ctx, key, a.Connector)
	if err != nil {
		return landed, err
	}
	next := sighting
	if !had {
		next = store.Sighting{
			ItemKey: key, Connector: a.Connector, Zone: a.Zone, ExternalKey: key, Tags: []string{}, Fields: map[string]string{},
			Metrics: map[string]int64{},
		}
	}
	next.Zone = store.Stricter(next.Zone, a.Zone)
	next.Tags = union(next.Tags, a.Tags)
	if len(a.Fields) > 0 {
		next.Fields = maps.Clone(next.Fields)
		if next.Fields == nil {
			next.Fields = map[string]string{}
		}
		maps.Copy(next.Fields, a.Fields)
	}
	if len(a.Metrics) > 0 {
		metrics := maps.Clone(next.Metrics)
		if metrics == nil {
			metrics = map[string]int64{}
		}
		maps.Copy(metrics, a.Metrics)
		if !had || !maps.Equal(metrics, next.Metrics) {
			read := store.Stamp(tx.Now())
			next.Metrics, next.MetricsReadTS = metrics, &read
		}
	}
	if a.ExternalKey != "" {
		next.ExternalKey = a.ExternalKey
	}
	if len(a.Context) > 0 {
		next.Context = a.Context
	}
	if a.CursorPosition != "" {
		position := a.CursorPosition
		next.CursorPosition = &position
	}
	if !had || !reflect.DeepEqual(next, sighting) {
		if err := tx.PutSighting(ctx, next); err != nil {
			return landed, err
		}
		landed.SightingAdded = !had
		landed.Changed = true
	}
	landed.Changed = landed.Changed || landed.BlobAdded || homeChanged
	return landed, nil
}

// ErrNoBlob is a fetched page that names bytes whose blob row the store does
// not hold.
var ErrNoBlob = errors.New("the store keeps no such blob")

// ErrHoldsOtherBytes is a fetched page of an item that took other bytes
// while its parse fetched the page, such as from a feed's entry for it.
var ErrHoldsOtherBytes = errors.New("the item holds other bytes than the page that its parse fetched")

// Fetched is a page that a parse fetched for an item that landed no bytes,
// such as a pushed link's.
type Fetched struct {
	// SHA256 names the page's bytes, which the volume already keeps.
	SHA256 string
	// Title is the page's own title, which fills an item that holds none.
	Title string
	// MediaType is the type that the item takes, where the page is not of the
	// type that the item landed as, and "" otherwise.
	MediaType string
}

// KeepFetched makes page the bytes of the item keyed key, in tx. An item
// that holds those bytes already is filled only with the page's title. A
// page of another type retypes the item, and queues the parse of its new
// type. It answers ErrHoldsOtherBytes where the item holds other bytes, so the
// first bytes stand, as a second landing of the item would leave them.
func (l *Lander) KeepFetched(ctx context.Context, tx *store.Tx, key string, page Fetched) error {
	if err := CheckSHA256(page.SHA256); err != nil {
		return fmt.Errorf("%w: %w", ErrNoBlob, err)
	}
	if _, ok, err := tx.Blob(ctx, page.SHA256); err != nil {
		return err
	} else if !ok {
		return fmt.Errorf("%w: %s", ErrNoBlob, page.SHA256)
	}
	item, found, err := tx.Item(ctx, key)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%s: %w", key, store.ErrNoItem)
	}
	if item.BlobSHA256 != nil && *item.BlobSHA256 != page.SHA256 {
		return fmt.Errorf("%s: %w", key, ErrHoldsOtherBytes)
	}
	merged := item
	merged.BlobSHA256 = fill(merged.BlobSHA256, page.SHA256)
	merged.Title = fill(merged.Title, page.Title)
	retyped := item.BlobSHA256 == nil && page.MediaType != "" && page.MediaType != item.MediaType
	if retyped {
		merged.MediaType = page.MediaType
	}
	if reflect.DeepEqual(merged, item) {
		return nil
	}
	if err := tx.PutItem(ctx, merged); err != nil {
		return err
	}
	if retyped && l.queueParse != nil {
		return l.queueParse(ctx, tx, merged)
	}
	return nil
}

// raiseChildren makes every item below key at least as strict as zone. A
// child's zone is derived from its parent's, so a parent that a later sighting
// made outside leaves no child reading as the owner's words.
func raiseChildren(ctx context.Context, tx *store.Tx, key string, zone store.Zone) error {
	parents := []string{key}
	for len(parents) > 0 {
		children, err := tx.Children(ctx, parents[0])
		parents = parents[1:]
		if err != nil {
			return err
		}
		for _, child := range children {
			if store.Stricter(child.Zone, zone) == child.Zone {
				continue
			}
			child.Zone = store.Stricter(child.Zone, zone)
			if err := tx.PutItem(ctx, child); err != nil {
				return err
			}
			parents = append(parents, child.Key)
		}
	}
	return nil
}

// recordHome records that the bytes sum live at h with the modification time
// modified, and marks gone any other bytes recorded at the same path, because
// the file there changed. It says whether the home is new, and whether it
// wrote anything.
func recordHome(ctx context.Context, tx *store.Tx, h Home, sum, modified string) (added, changed bool, err error) {
	pathSum := sha256.Sum256([]byte(h.Path))
	pathSHA := hex.EncodeToString(pathSum[:])
	live, err := tx.LiveHomesAt(ctx, h.Root, pathSHA)
	if err != nil {
		return false, false, err
	}
	var here *store.Home
	for _, home := range live {
		if home.BlobSHA256 == sum {
			here = &home
			continue
		}
		if err := tx.PutHome(ctx, home, true); err != nil {
			return false, false, err
		}
		changed = true
	}
	if here == nil {
		home := store.Home{BlobSHA256: sum, Root: h.Root, PathSHA256: pathSHA, Path: h.Path, ModifiedTS: &modified}
		return true, true, tx.PutHome(ctx, home, false)
	}
	if here.ModifiedTS != nil && *here.ModifiedTS == modified {
		return false, changed, nil
	}
	here.ModifiedTS = &modified
	return false, true, tx.PutHome(ctx, *here, false)
}

// ErrInvalidOwner is an owner that CheckOwner refuses.
var ErrInvalidOwner = errors.New("an owner is <kind>/<id>, such as capture/01a1dc6a")

// blobOwner is an owner's form: a kind in lowercase letters, digits and
// hyphens, then an id.
var blobOwner = regexp.MustCompile(`^[a-z][a-z0-9-]*/[A-Za-z0-9._-]{1,200}$`)

// CheckOwner refuses an owner not of the form <kind>/<id>, with
// ErrInvalidOwner.
func CheckOwner(owner string) error {
	if !blobOwner.MatchString(owner) {
		return fmt.Errorf("%w, not %q", ErrInvalidOwner, owner)
	}
	return nil
}

// Keep writes bytes that no landing carries, such as an extractor's output,
// under sum, and records their row where none is. Where owner is not empty, it
// records that the bytes are that record's file, whether or not the row is
// new. It refuses bytes whose SHA-256 is not sum with ErrDigestMismatch, and
// says whether the row is new.
func (l *Lander) Keep(ctx context.Context, r io.Reader, sum, mediaType, owner string) (store.Blob, bool, error) {
	if err := CheckSHA256(sum); err != nil {
		return store.Blob{}, false, err
	}
	if owner != "" {
		if err := CheckOwner(owner); err != nil {
			return store.Blob{}, false, err
		}
	}
	w, err := l.blobs.Write(ctx, r, sum)
	if err != nil {
		return store.Blob{}, false, err
	}
	blob := store.Blob{SHA256: w.SHA256, MD5: w.MD5, SizeBytes: w.Size, MediaType: mediaType}
	added := false
	err = l.store.Update(ctx, func(tx *store.Tx) error {
		held, had, err := tx.Blob(ctx, sum)
		if err != nil {
			return err
		}
		if had {
			blob = held
		} else {
			added = true
			if err := tx.PutBlob(ctx, blob); err != nil {
				return err
			}
		}
		if owner == "" {
			return nil
		}
		return tx.PutBlobOwner(ctx, sum, owner)
	})
	if err != nil {
		return store.Blob{}, false, err
	}
	if added {
		blob, err = l.store.Blob(ctx, sum)
	}
	return blob, added, err
}

// OwnedBy says whether a record of kind, such as capture, owns the blob sum.
func (l *Lander) OwnedBy(ctx context.Context, sum, kind string) (bool, error) {
	owners, err := l.store.BlobOwners(ctx, sum)
	return slices.ContainsFunc(owners, func(o store.BlobOwner) bool { return strings.HasPrefix(o.Owner, kind+"/") }), err
}

// Bytes is an open copy of a blob's bytes, which the caller closes.
type Bytes struct {
	io.ReadSeekCloser
	Blob store.Blob
	// Home is where the bytes were read, and nil for the blob store's copy. A
	// home's file can change after it is read, and the blob store's never does.
	Home *store.Home
}

// Open opens the bytes named sum: the blob store's copy, or else a live home
// whose file still holds them. A home's file with the blob's size and the
// modification time recorded for it is taken as the blob, as git takes a file
// whose stat matches its index. Any other is hashed again first. It answers
// store.ErrNoBlob where no row names sum, and ErrBytesMissing where no copy of
// the bytes is left. Where the bucket could not answer, it still reads the
// volume and each home, and answers the bucket's error only where neither
// holds the bytes. Where a live home could not be read, and no other copy
// holds the bytes, it answers a *HomeUnread.
func (l *Lander) Open(ctx context.Context, sum string) (Bytes, error) {
	blob, err := l.store.Blob(ctx, sum)
	if err != nil {
		return Bytes{Blob: blob}, err
	}
	held, err := l.blobs.Open(ctx, sum)
	if err == nil {
		return Bytes{ReadSeekCloser: held, Blob: blob}, nil
	}
	var unread *bucketUnread
	if !errors.Is(err, errNotHeld) && !errors.As(err, &unread) {
		return Bytes{Blob: blob}, err
	}
	homes, err := l.store.LiveHomes(ctx, sum)
	if err != nil {
		return Bytes{Blob: blob}, err
	}
	var homeUnread error
	for _, h := range homes {
		f, info, err := l.openHome(h.Root, h.Path)
		if err == nil {
			var same bool
			if same, err = holds(f, info, h, blob); same {
				return Bytes{ReadSeekCloser: f, Blob: blob, Home: &h}, nil
			}
			_ = f.Close()
		}
		if err != nil && !errors.Is(err, errNoFileAtHome) && homeUnread == nil {
			homeUnread = err
		}
	}
	if unread != nil {
		return Bytes{Blob: blob}, unread
	}
	if homeUnread != nil {
		return Bytes{Blob: blob}, fmt.Errorf("%s: %w", sum, &HomeUnread{err: homeUnread})
	}
	return Bytes{Blob: blob}, fmt.Errorf("%s: %w", sum, ErrBytesMissing)
}

// holds says whether f, the file at home h, still holds blob's bytes, and
// leaves f at its start. It answers an error where a read of f failed, which
// says nothing of its bytes.
func holds(f *os.File, info os.FileInfo, h store.Home, blob store.Blob) (bool, error) {
	if info.Size() != blob.SizeBytes {
		return false, nil
	}
	if h.ModifiedTS != nil && *h.ModifiedTS == modifiedStamp(info.ModTime()) {
		return true, nil
	}
	w, err := Hash(f)
	if err != nil {
		return false, fmt.Errorf("hash %s:%s: %w", h.Root, h.Path, err)
	}
	if w.SHA256 != blob.SHA256 {
		return false, nil
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return false, fmt.Errorf("seek %s:%s: %w", h.Root, h.Path, err)
	}
	return true, nil
}

// fill is have, or want where have is unset and want is not empty.
func fill(have *string, want string) *string {
	if have != nil || want == "" {
		return have
	}
	return &want
}

func union(have, add []string) []string {
	out := slices.Clone(have)
	for _, t := range add {
		if !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	slices.Sort(out)
	if out == nil {
		out = []string{}
	}
	return out
}
