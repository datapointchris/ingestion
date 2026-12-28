// Package review is the review tab of `ingestion tui`: the items that wait on a person's
// placement, each opening into its critique, the scan's findings and its text, and placed by a
// choice's key with a rating, archived, dropped or placed with a note through the routes
// `ingestion review` calls.
package review

import (
	"context"
	"fmt"
	"maps"
	"os/exec"
	"sync/atomic"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/datapointchris/gotermboard"
	"github.com/datapointchris/gotermboard/keywrites"
	"github.com/datapointchris/gotermboard/markdown"

	"github.com/datapointchris/ingestion/critique"
	"github.com/datapointchris/ingestion/note"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

// Service is the set of routes that the tab reads and writes through. cmd fills it with the calls `ingestion
// review` makes, under the same login, so a key is refused wherever that command is, and records
// the decision as the person's.
type Service interface {
	Queue(ctx context.Context) (server.ReviewAnswer, error)
	// Parse is the item's newest parse with the scan's findings, and false where it holds no done
	// parse.
	Parse(ctx context.Context, key string) (server.ParseAnswer, bool, error)
	// Place, Archive and Drop write the decision and answer the sentence `ingestion review place`,
	// `ingestion review archive` and `ingestion review drop` print.
	Place(ctx context.Context, key string, body server.PlaceRequest) (string, error)
	Archive(ctx context.Context, key string, body server.ArchiveRequest) (string, error)
	Drop(ctx context.Context, key string, body server.DropRequest) (string, error)
	// Playlists lists the playlists that a watch can add a video to, as this machine reads them.
	Playlists(ctx context.Context) ([]Playlist, error)
	// Comments asks for the read of what the item's top comments say, and
	// answers how it stands.
	Comments(ctx context.Context, key string) (server.ReviewComments, error)
	// Critique asks for the item's critique, and answers how it stands.
	Critique(ctx context.Context, key string) (server.ReviewCritique, error)
}

// Playlist is one playlist that a watch can add a video to, as ypl lists it.
type Playlist struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	Items int    `json:"item_count"`
}

// The sources' names, as the strip and the ? overlay name them.
const (
	sourceQueue     = "review queue"
	sourceParses    = "parse"
	sourcePlaylists = "playlists"
)

// held is one read of the queue, each item decoded once off the screen's loop. readFrom is when the
// read began, which settles each write that landed before it.
type held struct {
	at, readFrom time.Time
	choices      []server.ReviewChoice
	destinations []server.ReviewDestination
	labels       []server.CaptureLabelView
	marks        []server.CaptureMarkView
	guessRecord  store.GuessRecord
	watchDefault *string
	items        []item
	index        map[string]int
}

// item is one waiting item with the note's draft and the critique decoded, or why either could
// not be.
type item struct {
	server.ReviewItem
	draft         *note.Answer
	draftFault    string
	critique      *critique.Answer
	critiqueFault string
}

func (h held) item(key string) (item, bool) {
	i, ok := h.index[key]
	if !ok {
		return item{}, false
	}
	return h.items[i], true
}

// parsed is one item's newest parse as the reading pane's markdown, and the answer it was built
// from, or found false where it holds none. The markdown is built as the parse is read, off the
// screen's loop, because a parse of thousands of units takes a long moment to build and the pane
// is drawn on every open and close.
type parsed struct {
	findings, text string
	answer         server.ParseAnswer
	found          bool
}

// Outside is how the tab reaches the programs beside it. Open hands a URL to the browser. HandOver
// gives the terminal to the person's editor for a note, as gotermboard.Model.HandOver does where it
// is nil.
type Outside struct {
	Open     func(url string) error
	HandOver func(m *gotermboard.Model, cmd *exec.Cmd, then func(*gotermboard.Model, error, []byte) tea.Cmd) tea.Cmd
}

// Board is the review tab: a gotermboard board with keys of its own. Everything but the sources,
// the cursor and the writes is the screen loop's own.
type Board struct {
	ctx     context.Context
	service Service
	outside Outside
	queue   *gotermboard.Source[held]
	// queueErr is why the newest read of the queue failed, and nil where it read.
	queueErr atomic.Pointer[error]
	// parses holds the parse of each item the cursor has rested on. Each is read off the screen's
	// loop, as the cursor lands, rather than one per row on every read of the queue.
	parses *gotermboard.Source[map[string]parsed]
	// choiceKeys asks what a choice's key needs, such as a watch's playlist, as the history
	// tab's keys do.
	choiceKeys *ChoiceKeys
	cursor     atomic.Pointer[string]
	renderer   *markdown.Renderer
	writes     keywrites.Writes
	// drawn is every row's key in the order the last frame drew them, and drawnIn the group each
	// drew under, which a decided row passes the cursor along.
	drawn   []string
	drawnIn map[string]string
	// ranked is every shown row's key in the order the sort in force put them, before grouping.
	// grouping names how the last frame grouped its rows, and sortAt is the sort in force, as an
	// index into sorts.
	ranked   []string
	grouping string
	sortAt   int
	// cursorKey is the row the cursor rests on, and cursorAt when it came to rest there, which a
	// decision's presented card counts from.
	cursorKey string
	cursorAt  time.Time
	// transcripts holds each item whose transcript t showed.
	transcripts map[string]bool
	// notes holds each note of n that esc closed or whose placement failed.
	notes noteDrafts
	// marks holds the marks that a toggle left on each card of the owner's words, which its sort
	// sends.
	marks map[string][]string
}

// NewBoard declares the board's reads, reading nothing yet.
func NewBoard(ctx context.Context, service Service, outside Outside) *Board {
	if outside.HandOver == nil {
		outside.HandOver = func(m *gotermboard.Model, cmd *exec.Cmd, then func(*gotermboard.Model, error, []byte) tea.Cmd) tea.Cmd {
			return m.HandOver(cmd, then)
		}
	}
	b := &Board{
		ctx: ctx, service: service, outside: outside, choiceKeys: NewChoiceKeys(ctx, service, outside), renderer: markdown.New(nil),
		drawnIn: map[string]string{}, transcripts: map[string]bool{}, marks: map[string][]string{},
	}
	b.queue = gotermboard.NewSource(sourceQueue, 30*time.Second, b.readQueue)
	b.parses = gotermboard.NewSource(sourceParses, time.Hour, b.readParse)
	return b
}

func (b *Board) readQueue(ctx context.Context) (held, string, error) {
	readFrom := time.Now()
	answer, err := b.service.Queue(ctx)
	if err != nil {
		b.queueErr.Store(&err)
		return held{}, "", err
	}
	b.queueErr.Store(nil)
	h := held{
		at: time.Now(), readFrom: readFrom, choices: answer.Choices, destinations: answer.Destinations, watchDefault: answer.WatchDefaultPlaylist,
		labels: answer.Labels, marks: answer.Marks, guessRecord: answer.GuessRecord, index: make(map[string]int, len(answer.Items)),
	}
	for i, it := range answer.Items {
		decoded := item{ReviewItem: it}
		if len(it.NoteDraft) > 0 && string(it.NoteDraft) != "null" {
			if a, err := note.DecodeAnswer(it.NoteDraft); err != nil {
				decoded.draftFault = err.Error()
			} else {
				decoded.draft = &a
			}
		}
		if c := it.Critique; c != nil && c.State == server.CritiqueDone {
			if a, err := critique.DecodeAnswer(c.Answer); err != nil {
				decoded.critiqueFault = err.Error()
			} else {
				decoded.critique = &a
			}
		}
		h.items = append(h.items, decoded)
		h.index[it.Key] = i
	}
	return h, "", nil
}

// readParse reads the parse of the item under the cursor, keeping every parse read so far. A read
// that fails holds nothing for the item, so the source reports it and the next force reads it
// again.
func (b *Board) readParse(ctx context.Context) (map[string]parsed, string, error) {
	kept := b.parses.Value()
	at := b.cursor.Load()
	if at == nil {
		return kept, "", nil
	}
	if _, read := kept[*at]; read {
		return kept, "", nil
	}
	if _, listed := b.queue.Value().item(*at); !listed {
		return kept, "", nil
	}
	answer, found, err := b.service.Parse(ctx, *at)
	if err != nil {
		return kept, "", fmt.Errorf("the parse of %s was not read: %w", *at, err)
	}
	next := maps.Clone(kept)
	if next == nil {
		next = map[string]parsed{}
	}
	next[*at] = parsed{found: found}
	if found {
		findings, text := parseText(answer)
		next[*at] = parsed{findings: findings, text: text, answer: answer, found: true}
	}
	return next, "", nil
}

// CursorOn is gotermboard.CursorBoard's. The parse reads on the next tick, so holding a key down
// reads only the row it stops on.
func (b *Board) CursorOn(key string) {
	b.cursor.Store(&key)
	if key != b.cursorKey {
		b.cursorKey, b.cursorAt = key, time.Now()
	}
	if _, read := b.parses.Value()[key]; !read {
		if _, listed := b.queue.Value().item(key); listed {
			b.parses.Force()
		}
	}
}

// Sources is gotermboard.Board's.
func (b *Board) Sources() []gotermboard.Refresher {
	return []gotermboard.Refresher{b.queue, b.parses, b.choiceKeys.Playlists()}
}

// Groupings is gotermboard.Board's: the groupings v cycles, the first the default, which a
// remembered display overrides on screen.
func (b *Board) Groupings() []string { return store.PresentedGroupings }

// TwoLines is gotermboard.TwoLineBoard's: each row's key and the critique's reason sit dim under
// it.
func (b *Board) TwoLines() bool { return true }

// Look is gotermboard.LookBoard's: a question and what a key said draw in the bordered footer
// panel, so the card above stays in view while a note is typed or a choice picked.
func (*Board) Look(int) gotermboard.Look { return gotermboard.Look{FooterPanel: true} }

// ReadAll reads the queue, then the parse of the first row under the default grouping, for a frame
// printed once or a snapshot. It answers why the queue was not read, so a printed frame of a queue
// never read fails as `ingestion review list` does.
func (b *Board) ReadAll(ctx context.Context) error {
	b.queue.Refresh(ctx)
	if failed := b.queueErr.Load(); failed != nil {
		return *failed
	}
	if rows := b.ordered(b.Groupings()[0]); len(rows) > 0 {
		b.CursorOn(rows[0].Key)
		b.parses.Refresh(ctx)
	}
	return nil
}

// reread reads the queue now, or straight after a read already under way, which may have begun
// before the writes landed.
func (b *Board) reread() {
	b.queue.Force()
	if b.queue.Claim(time.Now()) {
		b.queue.Refresh(b.ctx)
	}
}

// AwaitWrites waits for every write running or queued to end, then answers how each ended.
// Quitting calls it, so the process never exits under a decision half sent.
func (b *Board) AwaitWrites(announce func(doing []string)) []keywrites.Ended {
	return b.writes.Await(announce)
}

// Writing says a write a key started runs or waits.
func (b *Board) Writing() bool { return b.writes.Writing() }
