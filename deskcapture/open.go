package deskcapture

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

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
	// LabelsFile keeps the last label list that ingestion answered, which
	// the window shows when ingestion does not answer.
	LabelsFile string
	// API is the server that the window's captures are held for.
	API string
	// StartSend starts a send of every held capture, detached from the
	// window, so the window closes before ingestion answers.
	StartSend func() error
	In        io.Reader
	Out       io.Writer
}

// The entries that a capture window offers once its label is picked.
const (
	EntryType   = "t"
	EntryRecord = "r"
	EntryLink   = "l"
)

// Open runs the window: it starts a send of what the desk already holds,
// asks for a label and the marks from the label list, asks a fleet capture
// for fleet's intent, then types a note, takes a link or starts a take. A
// note or a link is held on the desk, then sent detached, and a take records
// detached, so the window may close at once. It answers ErrNothingCaptured
// where the person left the window with nothing captured.
func (w Window) Open(ctx context.Context, moment Moment) error {
	began := time.Now().UTC()
	defer moment.Spend()
	w.startSend()
	labels, said := w.readLabels(ctx)
	if said != "" {
		_, _ = fmt.Fprintln(w.Out, said)
	}
	pick, err := Ask(ctx, LabelMenu(labels))
	if err != nil {
		return err
	}
	choice := Choice{Marks: pick.On, API: w.API}
	if pick.Option != nil {
		choice.Label = pick.Option.Value
		for _, l := range labels.Labels {
			if l.Name == choice.Label {
				choice.Destination = l.Destination
			}
		}
	}
	if choice.Label == FleetLabel {
		if err := w.pickIntent(ctx, &moment); err != nil {
			return err
		}
	} else {
		moment.DropScreen()
	}
	entry, err := Ask(ctx, EntryMenu(choice))
	if err != nil {
		return err
	}
	switch entry.Option.Value {
	case EntryRecord:
		started, err := w.Recorder.Start(ctx, choice.Capture(KindTake, moment), moment.Screen)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintln(w.Out, Says(started))
		return nil
	case EntryLink:
		link, err := w.readLink()
		if err != nil {
			return err
		}
		c := choice.Capture(KindLink, moment)
		c.URL = link
		return w.hold(c, moment)
	}
	text, err := w.typeNote()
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

// Choice is what the window's menus picked: the label, its destination and
// the marks, with the server that the capture is held for.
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

// LabelMenu asks for a label from labels, with each mark beside it. Enter
// picks no label, so the capture waits in review for its place.
func LabelMenu(labels server.CaptureLabelsAnswer) Menu {
	menu := Menu{Question: "What is it?", Enter: "takes no label"}
	for _, l := range labels.Labels {
		menu.Options = append(menu.Options, Option{Key: l.Key, Name: l.Name, Help: l.Help, Value: l.Name})
	}
	for _, m := range labels.Marks {
		help := "on the " + cmp.Or(m.List, m.Name) + " list too"
		menu.Toggles = append(menu.Toggles, Toggle{Key: m.Key, Name: m.Name, Help: help})
	}
	if len(menu.Toggles) > 0 {
		menu.Footer = "A mark's key turns it on before the label's key picks the label."
	}
	return menu
}

// EntryMenu asks how the capture under c is made.
func EntryMenu(c Choice) Menu {
	question := "How?"
	if c.Label != "" {
		question = "How is the " + c.Label + " captured?"
	}
	return Menu{Question: question, Options: []Option{
		{Key: EntryType, Name: "type", Help: "write it in your editor", Value: EntryType},
		{Key: EntryRecord, Name: "record", Help: "speak it, until `ingestion captures stop`", Value: EntryRecord},
		{Key: EntryLink, Name: "link", Help: "give a URL", Value: EntryLink},
	}}
}

// IntentMenu asks for one of fleet's intents by the key that fleet's answer
// gives it, so this window and fleet's own picker answer to the same keys.
// Shift with an intent's key marks the capture now, and the footer names
// each key that takes Shift.
func IntentMenu(intents []FleetIntent) Menu {
	menu := Menu{Question: "What is it, for the fleet?"}
	var now []string
	for _, in := range intents {
		shift := in.Intent != ""
		menu.Options = append(menu.Options, Option{Key: in.Key, Name: in.Name, Help: in.Means, Value: in.Intent, Shift: shift})
		if shift {
			now = append(now, in.Key)
		}
	}
	if n := len(now); n > 0 {
		keys := now[n-1]
		if n > 1 {
			keys = strings.Join(now[:n-1], ", ") + " or " + keys
		}
		menu.Footer = "Shift with " + keys + " marks it now: first in line, as the budget allows."
	}
	return menu
}

// FleetIntent is one of fleet's answers to what a capture is, as `fleet inbox
// capture intents --json` prints each. The one that names no intent is
// offered last.
type FleetIntent struct {
	Intent string `json:"intent"`
	Name   string `json:"name"`
	Means  string `json:"means"`
	// Key is the one lowercase letter that picks the intent in fleet's picker.
	Key string `json:"key"`
}

// checkIntentKeys refuses an answer whose keys the window cannot offer. Each
// key is one lowercase letter, so Shift with it reads as its capital, and no
// two intents share one.
func checkIntentKeys(intents []FleetIntent) error {
	named := map[string]string{}
	for _, in := range intents {
		if len(in.Key) != 1 || in.Key[0] < 'a' || in.Key[0] > 'z' {
			return fmt.Errorf("fleet inbox capture intents keys %q as %q, which is no lowercase letter", in.Name, in.Key)
		}
		if other, ok := named[in.Key]; ok {
			return fmt.Errorf("fleet inbox capture intents keys both %q and %q as %q", other, in.Name, in.Key)
		}
		named[in.Key] = in.Name
	}
	return nil
}

// pickIntent asks for fleet's intent and now mark, and sets both on the
// moment's context. Where fleet cannot list its intents, the capture names
// none and says why in its unread list.
func (w Window) pickIntent(ctx context.Context, moment *Moment) error {
	intents, err := readIntents(ctx)
	if err != nil {
		_, _ = fmt.Fprintf(w.Out, "fleet did not list its intents, so the capture names none: %v\n", err)
		moment.unread("intent: " + shortText(err.Error()))
		return nil
	}
	pick, err := Ask(ctx, IntentMenu(intents))
	if err != nil {
		return err
	}
	if pick.Option.Value != "" {
		moment.Set("intent", pick.Option.Value)
	}
	if pick.Now {
		moment.Set("now", true)
	}
	return nil
}

// readIntents reads fleet's intents from `fleet inbox capture intents --json`.
// A fleet without that verb reads `intents` as a capture's words and files
// them, so the window reads the verb's help first, which files nothing, and
// calls the verb only where the help names it.
func readIntents(ctx context.Context) ([]FleetIntent, error) {
	path, err := exec.LookPath(FleetProgram)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, intentsDeadline)
	defer cancel()
	help, err := localprogram.Command(ctx, path, "inbox", "capture", "intents", "--help").CombinedOutput()
	if first, _, _ := strings.Cut(string(help), "\n"); err != nil || !strings.HasPrefix(first+" ", intentsCommand+" ") {
		return nil, fmt.Errorf("this desk's fleet has no `%s` verb", intentsCommand)
	}
	out, err := localprogram.Command(ctx, path, "inbox", "capture", "intents", "--json").Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return nil, fmt.Errorf("fleet inbox capture intents exited %d: %s", exit.ExitCode(), strings.TrimSpace(string(exit.Stderr)))
		}
		return nil, err
	}
	var answer struct {
		Intents []FleetIntent `json:"intents"`
	}
	if err := json.Unmarshal(out, &answer); err != nil || len(answer.Intents) == 0 {
		return nil, fmt.Errorf("fleet inbox capture intents printed no intents: %w", cmpErr(err, errors.New("its list is empty")))
	}
	if err := checkIntentKeys(answer.Intents); err != nil {
		return nil, err
	}
	return answer.Intents, nil
}

// intentsDeadline bounds fleet's read of its intents, so the window never
// waits on fleet's daemon for long.
const intentsDeadline = 3 * time.Second

// intentsCommand is the fleet verb that prints its intents, which its help's
// first line names.
const intentsCommand = "fleet inbox capture intents"

// readLabels reads the label list and keeps it, or answers the one last kept
// where ingestion does not answer, with a line saying so.
func (w Window) readLabels(ctx context.Context) (server.CaptureLabelsAnswer, string) {
	answer, err := w.Labels(ctx)
	if err == nil {
		_ = os.MkdirAll(filepath.Dir(w.LabelsFile), 0o700)
		_ = writeJSON(w.LabelsFile, answer)
		return answer, ""
	}
	var kept server.CaptureLabelsAnswer
	if rerr := readJSON(w.LabelsFile, &kept); rerr != nil {
		return server.CaptureLabelsAnswer{}, fmt.Sprintf("ingestion did not answer with its labels, and no list was kept before, so the capture takes no label: %v", err)
	}
	return kept, fmt.Sprintf("ingestion did not answer with its labels, so these are the ones it last answered: %v", err)
}

// readLink reads one http or https URL from the window.
func (w Window) readLink() (string, error) {
	_, _ = fmt.Fprint(w.Out, "URL: ")
	line, err := bufio.NewReader(w.In).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	link := strings.TrimSpace(line)
	if link == "" {
		return "", ErrNothingCaptured
	}
	if _, ok := OneLink(link); !ok {
		return "", fmt.Errorf("%s is no http or https URL, so nothing was captured", link)
	}
	return link, nil
}

// typeNote opens $VISUAL or $EDITOR, as git commit does, on a draft in the
// store, and answers what was saved. An empty note is ErrNothingCaptured.
func (w Window) typeNote() (string, error) {
	if err := os.MkdirAll(w.Store.Dir, 0o700); err != nil {
		return "", err
	}
	draft, err := os.CreateTemp(w.Store.Dir, ".draft-*.md")
	if err != nil {
		return "", err
	}
	_ = draft.Close()
	defer func() { _ = os.Remove(draft.Name()) }()
	editor := cmp.Or(os.Getenv("VISUAL"), os.Getenv("EDITOR"), "vi")
	edit := localprogram.Command(context.Background(), "sh", "-c", editor+` "$1"`, "sh", draft.Name())
	edit.Stdin, edit.Stdout, edit.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := edit.Run(); err != nil {
		return "", fmt.Errorf("the editor %s failed, so nothing was captured: %w", editor, err)
	}
	raw, err := os.ReadFile(draft.Name())
	if err != nil {
		return "", err
	}
	text := strings.TrimSpace(string(raw))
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
