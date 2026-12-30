package deskcapture

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/datapointchris/gotermboard"

	"github.com/datapointchris/ingestion/localprogram"
	"github.com/datapointchris/ingestion/server"
)

// Window runs one capture window at a terminal.
type Window struct {
	Store    Store
	Recorder Recorder
	// Labels reads the label list from ingestion, within its own short
	// deadline.
	Labels func(ctx context.Context) (server.CaptureLabelsAnswer, error)
	// Intents reads fleet's intents, and nil reads them from fleet's CLI.
	Intents func(ctx context.Context) ([]FleetIntent, error)
	// LabelsFile and IntentsFile keep the lists that the last window read,
	// and the next window draws its card from them.
	LabelsFile, IntentsFile string
	// API is the server that the window's captures are held for.
	API string
	// StartSend starts a send of every held capture, detached from the
	// window, so the window closes before ingestion answers.
	StartSend func() error
	Out       io.Writer
}

// LinkLabel is the label whose row reads a URL on the card rather than
// opening the editor.
const LinkLabel = "link"

// Open runs the window: it starts a send of what the desk already holds and
// asks the card. A row after the record prefix starts a take, detached, so
// the window closes while the pill records. The link row holds the URL typed
// on the card, and any other row opens the editor on a note. A note or a link
// is held on the desk, then sent detached. It answers ErrNothingCaptured
// where the person left the window with nothing captured.
func (w Window) Open(ctx context.Context, moment Moment) error {
	began := time.Now().UTC()
	defer moment.Spend()
	w.startSend()
	lists := w.readLists(ctx)
	card := NewCard(lists.labels, lists.intents)
	card.Notes = append(lists.notes, card.Notes...)
	if st, err := w.Recorder.Status(); err == nil && st.State == StateRecording && st.StartedAt != nil {
		card.TakeStarted = *st.StartedAt
	}
	pick, err := Ask(ctx, card)
	if err != nil {
		return err
	}
	choice := Choice{Marks: pick.Marks, API: w.API}
	if pick.Row != nil {
		choice.Label, choice.Destination = pick.Row.Label, pick.Row.Destination
	}
	if choice.Label == FleetLabel {
		markIntent(&moment, pick, lists.intentsErr)
	} else {
		moment.DropScreen()
	}
	if pick.Record {
		started, err := w.Recorder.Start(ctx, choice.Capture(KindTake, moment), moment.Screen)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintln(w.Out, Says(started))
		return nil
	}
	if pick.URL != "" {
		c := choice.Capture(KindLink, moment)
		c.URL = pick.URL
		return w.hold(c, moment)
	}
	text, err := w.typeNote(noteTemplate(choice, pick, moment))
	if err != nil {
		return err
	}
	c := choice.Capture(KindNote, moment)
	c.RecordedAt = began
	if link, ok := OneLink(text); ok {
		c.Kind, c.URL, c.RecordedAt = KindLink, link, time.Time{}
	} else {
		c.Text = text
	}
	return w.hold(c, moment)
}

// markIntent sets fleet's intent and now mark on the moment's context. Where
// fleet listed no intents, the capture names none and its unread list says
// why.
func markIntent(moment *Moment, pick Pick, intentsErr error) {
	switch {
	case pick.Row.Intent != "":
		moment.Set("intent", pick.Row.Intent)
	case pick.Row.Name == FleetLabel && intentsErr != nil:
		moment.unread("intent: " + shortText(intentsErr.Error()))
	}
	if pick.Now {
		moment.Set("now", true)
	}
}

// Choice is what the card picked: the label, its destination and the marks,
// with the server that the capture is held for.
type Choice struct {
	Label, Destination string
	Marks              []string
	API                string
}

// Capture is a capture of kind under c, in moment's context.
func (c Choice) Capture(kind string, moment Moment) Capture {
	captured := Capture{Kind: kind, Label: c.Label, Marks: c.Marks, Context: moment.ContextJSON(), API: c.API}
	if kind == KindLink {
		captured.Destination = c.Destination
	}
	return captured
}

// hold holds c with the moment's screenshot, and starts its send.
func (w Window) hold(c Capture, moment Moment) error {
	h, err := w.Store.Hold(c, moment.Screen)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(w.Out, "held %s, and it is sent once ingestion answers\n", describe(h))
	w.startSend()
	return nil
}

func (w Window) startSend() {
	if w.StartSend == nil {
		return
	}
	if err := w.StartSend(); err != nil {
		_, _ = fmt.Fprintf(w.Out, "the send of held captures did not start, so `ingestion captures held send` sends them: %v\n", err)
	}
}

// cardLists are the label list and fleet's intents that the card draws from,
// with a note for each list that no window kept and its read did not answer.
type cardLists struct {
	labels     server.CaptureLabelsAnswer
	intents    []FleetIntent
	intentsErr error
	notes      []string
}

// readLists draws the card from the lists that the last window kept, as an
// HTTP cache serves a stale answer while it revalidates. Both reads start at
// once and keep what they answer for the next window, so a new label shows
// one window later. A list that no window kept yet waits for its read. The
// window's close does not wait on a read, so a read that the close cuts
// short keeps nothing, and the next window reads again.
func (w Window) readLists(ctx context.Context) cardLists {
	var lists cardLists
	labelsKept := readJSON(w.LabelsFile, &lists.labels) == nil
	var kept []FleetIntent
	intentsKept := readJSON(w.IntentsFile, &kept) == nil && len(kept) > 0 && checkIntentKeys(kept) == nil
	if intentsKept {
		lists.intents = kept
	}
	var labels server.CaptureLabelsAnswer
	var labelsErr error
	labelsRead := make(chan struct{})
	go func() {
		defer close(labelsRead)
		if labels, labelsErr = w.Labels(ctx); labelsErr == nil {
			keep(w.LabelsFile, labels)
		}
	}()
	read := w.Intents
	if read == nil {
		read = readIntents
	}
	var intents []FleetIntent
	var intentsErr error
	intentsRead := make(chan struct{})
	go func() {
		defer close(intentsRead)
		if intents, intentsErr = read(ctx); intentsErr == nil {
			keep(w.IntentsFile, intents)
		}
	}()
	if !labelsKept {
		<-labelsRead
		lists.labels = labels
		if labelsErr != nil {
			lists.notes = append(lists.notes, "ingestion did not answer with its labels, and no window kept them, so the card offers none: "+shortText(labelsErr.Error()))
		}
	}
	if !intentsKept {
		<-intentsRead
		lists.intents, lists.intentsErr = intents, intentsErr
		if intentsErr != nil && slices.ContainsFunc(lists.labels.Labels, func(l server.CaptureLabelView) bool { return l.Name == FleetLabel }) {
			lists.notes = append(lists.notes, "fleet did not list its intents, so fleet's row names none: "+shortText(intentsErr.Error()))
		}
	}
	return lists
}

// keep writes v to path for the next window. A failed write costs that
// window only its kept list, so the error goes nowhere.
func keep(path string, v any) {
	if path == "" {
		return
	}
	_ = os.MkdirAll(filepath.Dir(path), 0o700)
	_ = writeJSON(path, v)
}

// FleetIntent is one of fleet's answers to what a capture is, as `fleet inbox
// capture-intents --json` prints each. The one that names no intent is
// offered last.
type FleetIntent struct {
	Intent string `json:"intent"`
	Name   string `json:"name"`
	Means  string `json:"means"`
	// Key is the one lowercase letter that picks the intent in fleet's picker.
	Key string `json:"key"`
	// Glyph and Color are how fleet's picker draws the intent, and the card
	// draws it the same way.
	Glyph string `json:"glyph,omitempty"`
	Color string `json:"color,omitempty"`
}

// checkIntentKeys refuses an answer whose keys the window cannot offer. Each
// key is one lowercase letter, so Shift with it reads as its capital, and no
// two intents share one.
func checkIntentKeys(intents []FleetIntent) error {
	named := map[string]string{}
	for _, in := range intents {
		if len(in.Key) != 1 || in.Key[0] < 'a' || in.Key[0] > 'z' {
			return fmt.Errorf("fleet inbox capture-intents keys %q as %q, which is no lowercase letter", in.Name, in.Key)
		}
		if other, ok := named[in.Key]; ok {
			return fmt.Errorf("fleet inbox capture-intents keys both %q and %q as %q", other, in.Name, in.Key)
		}
		named[in.Key] = in.Name
	}
	return nil
}

// readIntents reads fleet's intents from `fleet inbox capture-intents --json`.
func readIntents(ctx context.Context) ([]FleetIntent, error) {
	path, err := exec.LookPath(FleetProgram)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, intentsDeadline)
	defer cancel()
	out, err := localprogram.Command(ctx, path, "inbox", "capture-intents", "--json").Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return nil, fmt.Errorf("fleet inbox capture-intents exited %d: %s", exit.ExitCode(), strings.TrimSpace(string(exit.Stderr)))
		}
		return nil, err
	}
	var answer struct {
		Intents []FleetIntent `json:"intents"`
	}
	if err := json.Unmarshal(out, &answer); err != nil || len(answer.Intents) == 0 {
		return nil, fmt.Errorf("fleet inbox capture-intents printed no intents: %w", cmpErr(err, errors.New("its list is empty")))
	}
	if err := checkIntentKeys(answer.Intents); err != nil {
		return nil, err
	}
	return answer.Intents, nil
}

// intentsDeadline bounds fleet's read of its intents, so a window that kept
// no intents never waits on fleet's daemon for long.
const intentsDeadline = 3 * time.Second

// noteCut is the line that ends a note, as git's --cleanup=scissors cuts a
// commit message. It and everything under it are left out, so a markdown
// heading in the note stays.
const noteCut = "# ------------------------ >8 ------------------------"

// noteTemplate is the draft that the editor opens on: an empty line to write
// on, then the cut line, and under it what the card picked and the moment's
// context.
func noteTemplate(c Choice, pick Pick, moment Moment) string {
	var b strings.Builder
	b.WriteString("\n" + noteCut + "\n")
	b.WriteString("# Write the capture on the empty line above. This line and everything\n" +
		"# under it are left out, and an empty note captures nothing.\n#\n")
	b.WriteString("# label: " + cmp.Or(c.Label, "none, for review to place") + "\n")
	if pick.Row != nil && pick.Row.Intent != "" {
		intent := pick.Row.Intent
		if pick.Now {
			intent += ", now"
		}
		b.WriteString("# intent: " + intent + "\n")
	}
	if len(c.Marks) > 0 {
		b.WriteString("# marks: " + strings.Join(c.Marks, ", ") + "\n")
	}
	if len(moment.Context) > 0 {
		b.WriteString("#\n# Context:\n")
		for _, key := range slices.Sorted(maps.Keys(moment.Context)) {
			b.WriteString(strings.TrimRight("# "+key+": "+contextValue(moment.Context[key]), " ") + "\n")
		}
	}
	return b.String()
}

// contextValue is one context field on one line: a string as itself, and
// anything else as compact JSON, cut short.
func contextValue(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		var compact bytes.Buffer
		if json.Compact(&compact, raw) == nil {
			s = compact.String()
		} else {
			s = string(raw)
		}
	}
	return shortText(strings.Join(strings.Fields(s), " "))
}

// cutNote is a saved note above its cut line, trimmed.
func cutNote(saved string) string {
	if before, _, found := strings.Cut(saved, noteCut); found {
		saved = before
	}
	return strings.TrimSpace(saved)
}

// typeNote opens the person's editor, as git commit does, on template in the
// store, and answers what was saved above the cut line. An empty note is
// ErrNothingCaptured.
func (w Window) typeNote(template string) (string, error) {
	if err := os.MkdirAll(w.Store.Dir, 0o700); err != nil {
		return "", err
	}
	draft, err := os.CreateTemp(w.Store.Dir, ".draft-*.md")
	if err != nil {
		return "", err
	}
	defer func() { _ = os.Remove(draft.Name()) }()
	_, err = draft.WriteString(template)
	if closeErr := draft.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return "", err
	}
	args := gotermboard.EditorArgs(draft.Name())
	edit := localprogram.Command(context.Background(), args[0], args[1:]...)
	edit.Stdin, edit.Stdout, edit.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := edit.Run(); err != nil {
		return "", fmt.Errorf("the editor %s failed, so nothing was captured: %w", args[0], err)
	}
	raw, err := os.ReadFile(draft.Name())
	if err != nil {
		return "", err
	}
	text := cutNote(string(raw))
	if text == "" {
		return "", ErrNothingCaptured
	}
	return text, nil
}

// OneLink is text as a link, where all it holds is one http or https URL
// naming a host.
func OneLink(text string) (string, bool) {
	text = strings.TrimSpace(text)
	if text == "" || strings.ContainsAny(text, " \t\r\n") {
		return "", false
	}
	u, err := url.Parse(text)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", false
	}
	return text, true
}

// Says is a started take as a sentence for the window.
func Says(started Started) string {
	elapsed := "a moment"
	if started.ElapsedSeconds != nil {
		elapsed = (time.Duration(*started.ElapsedSeconds) * time.Second).String()
	}
	if started.Running {
		return fmt.Sprintf("a take has recorded for %s already, so nothing new started. `ingestion captures stop` ends it", elapsed)
	}
	return "the take records in the background until `ingestion captures stop`, so this window may close"
}
