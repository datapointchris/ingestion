// Package deskcapture holds a desk's captures until ingestion answers, and
// records a take in the background. Each typed note, link and take is held
// on disk under its Idempotency-Key before its push, and a push that ingestion
// does not answer is sent again later, as store-and-forward works. One take
// at a time records through ffmpeg, detached from the window that started it,
// in five-minute parts that stop joins into one M4A.
package deskcapture

import (
	"cmp"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Connector is the push connector that every desk capture lands through.
const Connector = "desk-capture"

// The kinds of capture that a desk holds.
const (
	KindNote = "note"
	KindLink = "link"
	KindTake = "take"
)

// FleetLabel is the label whose captures go to the fleet inbox. Only such a
// capture keeps its screenshot, and names fleet's intent and now mark.
const FleetLabel = "fleet"

// The files of one held capture's directory.
const (
	captureFile = "capture.json"
	screenFile  = "screen.jpg"
	shipFile    = "screen-ship.json"
	refusedFile = "refused.json"
	attemptFile = "attempt.json"
	partsDir    = "parts"
	takeFile    = "take.m4a"
	ffmpegLog   = "ffmpeg.log"
)

// CaptureVersion is the schema_version that capture.json is written under.
const CaptureVersion = 1

// Capture is what a held capture's capture.json keeps: everything its push
// sends but a take's audio.
type Capture struct {
	SchemaVersion int `json:"schema_version"`
	// ID is the capture's Idempotency-Key, which every push of it carries, and
	// the name of its directory.
	ID        string    `json:"id"`
	Kind      string    `json:"kind"`
	HeldAt    time.Time `json:"held_at"`
	Connector string    `json:"connector"`
	Label     string    `json:"label,omitempty"`
	Marks     []string  `json:"marks,omitempty"`
	// Destination is the label's destination, which a link's push names so
	// the placement is the person's.
	Destination string `json:"destination,omitempty"`
	Text        string `json:"text,omitempty"`
	URL         string `json:"url,omitempty"`
	// RecordedAt is when the capture began: when its window opened, or when
	// its take started. A link sends none, because its page dates it.
	RecordedAt time.Time `json:"recorded_at"`
	// Context is the moment's context as a JSON object, with a fleet
	// capture's intent and now mark. The screenshot's hash or the reason it
	// stayed on the desk joins it when the capture is sent.
	Context json.RawMessage `json:"context,omitempty"`
	// Screen says that the directory holds the screenshot, which ships to
	// ingestion's blob store before the push.
	Screen bool `json:"screen,omitempty"`
	// EndedAt is when a take's recording ended, and absent while it records
	// or where its recorder died before saying.
	EndedAt *time.Time `json:"ended_at,omitempty"`
	// API is the ingestion server that the capture was held for, so a send
	// that calls another server passes it. Empty is any server.
	API string `json:"api,omitempty"`
}

// Refusal is ingestion's refusal of a capture, which keeps it on the desk and
// out of every later send. Status 0 is a refusal by the desk itself, such as
// a take that holds no audio.
type Refusal struct {
	At      time.Time `json:"at"`
	Status  int       `json:"status"`
	Code    string    `json:"code"`
	Message string    `json:"message"`
}

// Attempt is the last send of a capture that ingestion did not answer, or
// answered with a failure that may clear.
type Attempt struct {
	At    time.Time `json:"at"`
	Error string    `json:"error"`
}

// Held is one capture on the desk, with what its sends left beside it.
type Held struct {
	Capture
	// Dir is the capture's directory.
	Dir         string
	Refused     *Refusal
	LastAttempt *Attempt
	Ship        *ShipAnswer
}

// Store is the desk's held captures, one directory each under Dir.
type Store struct{ Dir string }

// NewID is a fresh capture id, which is also its Idempotency-Key.
func NewID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Hold writes c into its own directory, with the screenshot at screen copied
// beside it where screen is not empty. It writes into a hidden directory and
// renames it into place, so a listing never meets half a capture. An empty
// ID takes a fresh one.
func (s Store) Hold(c Capture, screen string) (Held, error) {
	c.SchemaVersion, c.ID = CaptureVersion, cmp.Or(c.ID, NewID())
	c.Connector = cmp.Or(c.Connector, Connector)
	if c.HeldAt.IsZero() {
		c.HeldAt = time.Now().UTC()
	}
	c.Screen = screen != ""
	if err := os.MkdirAll(s.Dir, 0o700); err != nil {
		return Held{}, err
	}
	staging, err := os.MkdirTemp(s.Dir, "."+c.ID+"-")
	if err != nil {
		return Held{}, err
	}
	defer func() { _ = os.RemoveAll(staging) }()
	if screen != "" {
		if err := copyFile(screen, filepath.Join(staging, screenFile)); err != nil {
			return Held{}, fmt.Errorf("keep the screenshot %s: %w", screen, err)
		}
	}
	if c.Kind == KindTake {
		if err := os.Mkdir(filepath.Join(staging, partsDir), 0o700); err != nil {
			return Held{}, err
		}
	}
	if err := writeJSON(filepath.Join(staging, captureFile), c); err != nil {
		return Held{}, err
	}
	dir := filepath.Join(s.Dir, c.ID)
	if err := os.Rename(staging, dir); err != nil {
		return Held{}, fmt.Errorf("hold the capture at %s: %w", dir, err)
	}
	return Held{Capture: c, Dir: dir}, nil
}

// List is every capture that the desk holds, refused ones included, oldest
// first.
func (s Store) List() ([]Held, error) {
	entries, err := os.ReadDir(s.Dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var held []Held
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		h, err := s.Get(e.Name())
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		held = append(held, h)
	}
	slices.SortFunc(held, func(a, b Held) int { return a.HeldAt.Compare(b.HeldAt) })
	return held, nil
}

// Get is the capture held under id.
func (s Store) Get(id string) (Held, error) {
	dir := filepath.Join(s.Dir, id)
	h := Held{Dir: dir}
	if err := readJSON(filepath.Join(dir, captureFile), &h.Capture); err != nil {
		return Held{}, err
	}
	for name, into := range map[string]any{refusedFile: &h.Refused, attemptFile: &h.LastAttempt, shipFile: &h.Ship} {
		if err := readJSON(filepath.Join(dir, name), into); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return Held{}, err
		}
	}
	return h, nil
}

// save writes h's capture.json again.
func (h Held) save() error { return writeJSON(filepath.Join(h.Dir, captureFile), h.Capture) }

// refuse keeps r beside h, so no later send pushes it.
func (h *Held) refuse(r Refusal) error {
	h.Refused = &r
	return writeJSON(filepath.Join(h.Dir, refusedFile), r)
}

// unrefuse removes h's refusal, so a send pushes it again.
func (h *Held) unrefuse() error {
	h.Refused = nil
	if err := os.Remove(filepath.Join(h.Dir, refusedFile)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// failed keeps the attempt that err ended beside h, and says whether it is
// the capture's first.
func (h *Held) failed(err error) (first bool, werr error) {
	first = h.LastAttempt == nil
	h.LastAttempt = &Attempt{At: time.Now().UTC(), Error: err.Error()}
	return first, writeJSON(filepath.Join(h.Dir, attemptFile), h.LastAttempt)
}

// path is the file name in h's directory.
func (h Held) path(name string) string { return filepath.Join(h.Dir, name) }

// writeJSON writes v to path as indented JSON, through a temporary file
// renamed into place.
func writeJSON(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+"-")
	if err != nil {
		return err
	}
	_, werr := tmp.Write(append(raw, '\n'))
	cerr := tmp.Close()
	if err := errors.Join(werr, cerr); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// readJSON reads path's JSON into v.
func readJSON(path string, v any) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	return nil
}

// copyFile copies the file at from to a new file at to.
func copyFile(from, to string) error {
	in, err := os.Open(from)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(to, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	return errors.Join(err, out.Close())
}

// HeldVersion is the schema_version that HeldAnswer prints under.
const HeldVersion = 1

// HeldAnswer is what `ingestion captures held list --json` and `held send
// --json` print: schemas/captures-held.schema.json.
type HeldAnswer struct {
	SchemaVersion int           `json:"schema_version"`
	Captures      []HeldCapture `json:"captures"`
}

// HeldCapture is one capture on the desk, or one that a send just landed.
type HeldCapture struct {
	ID   string `json:"id"`
	Kind string `json:"kind"`
	// State is held, recording, refused, or sent where a send just landed it.
	State      string     `json:"state"`
	Label      *string    `json:"label"`
	Marks      []string   `json:"marks"`
	HeldAt     time.Time  `json:"held_at"`
	RecordedAt *time.Time `json:"recorded_at"`
	EndedAt    *time.Time `json:"ended_at"`
	Dir        string     `json:"dir"`
	// API is the server that the capture was held for, and null where it
	// goes to any.
	API *string `json:"api"`
	// Key is the item that ingestion landed it as, where a send just did.
	Key *string `json:"key"`
	// Screen is kept where the capture holds a screenshot not yet shipped,
	// the ship's outcome once it ran, as fleet named it or not_shipped, and
	// null where it holds none.
	Screen      *string  `json:"screen"`
	Refusal     *Refusal `json:"refusal"`
	LastAttempt *Attempt `json:"last_attempt"`
	// Error is why this send left it held or refused it.
	Error *string `json:"error"`
}

// View is h as its answer shows it, in state.
func View(h Held, state string) HeldCapture {
	v := HeldCapture{
		ID: h.ID, Kind: h.Kind, State: state, Marks: []string{}, HeldAt: h.HeldAt, EndedAt: h.EndedAt, Dir: h.Dir,
		Refusal: h.Refused, LastAttempt: h.LastAttempt,
	}
	if h.Marks != nil {
		v.Marks = h.Marks
	}
	if h.Label != "" {
		v.Label = &h.Label
	}
	if h.API != "" {
		v.API = &h.API
	}
	if !h.RecordedAt.IsZero() {
		v.RecordedAt = &h.RecordedAt
	}
	switch {
	case h.Ship != nil:
		v.Screen = &h.Ship.Outcome
	case h.Screen:
		kept := "kept"
		v.Screen = &kept
	}
	return v
}

// ViewSent is how one send ended, as its answer shows it.
func ViewSent(s Sent) HeldCapture {
	v := View(s.Held, s.Outcome)
	if s.Key != "" {
		v.Key = &s.Key
	}
	if s.Err != nil {
		why := s.Err.Error()
		v.Error = &why
	}
	return v
}
