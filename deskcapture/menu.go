package deskcapture

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/datapointchris/gotermstyle"

	"github.com/datapointchris/ingestion/server"
)

// Row is one answer on the capture card: one of fleet's intents, or a capture
// label.
type Row struct {
	Key, Name, Help string
	// Destination is where the row's capture lands, shown at the row's end.
	Destination string
	// Glyph and Color are how the row draws, each empty for none.
	Glyph, Color string
	// Label is the capture label that the row files under.
	Label string
	// Fleet marks a row that lands in fleet. Shift marks it now where it
	// names an intent, and no mark reaches it.
	Fleet bool
	// Intent is fleet's intent, and empty on fleet's row that names none.
	Intent string
	// Link marks the row that reads a URL on the card's last line rather than
	// opening the editor.
	Link bool
}

// Prefix is a key that waits for the next one: a mark, which rides on the
// next row's capture.
type Prefix struct {
	Key, Name, Help, Glyph, Color string
}

// Card is the capture window's one card: every row, and each mark's prefix.
type Card struct {
	// Rows are fleet's rows first, then the labels, with the link row last.
	Rows  []Row
	Marks []Prefix
	// TakeStarted is when the desk's take began recording, and zero where
	// none records, so the record prefix may start one.
	TakeStarted time.Time
	// Notes go above the card's keys, such as a row left out for its key.
	Notes []string
}

// RecordKey is the prefix that records the next row's capture as a take.
const RecordKey = "r"

// The glyphs that the card draws for itself, as fleet's picker draws them.
const (
	captureGlyph = "\U000F039B" // nf-md-note_outline
	recordGlyph  = "\U000F036C" // nf-md-microphone
)

// codeFaint draws a row that a pending prefix refuses, and where each row
// lands. gotermstyle has no dim, so the card names the terminal's faint.
const codeFaint = "\033[2m"

// colorCodes are the codes of the colors a label, a mark or fleet's intent
// names.
var colorCodes = map[string]string{
	"red":     gotermstyle.CodeRed,
	"green":   gotermstyle.CodeGreen,
	"yellow":  gotermstyle.CodeYellow,
	"blue":    gotermstyle.CodeBlue,
	"magenta": gotermstyle.CodeMagenta,
	"cyan":    gotermstyle.CodeCyan,
	"white":   gotermstyle.CodeWhite,
}

// NewCard is the card for labels and fleet's intents. The fleet label gives
// way to fleet's intents where fleet listed them. A key that an earlier row,
// a mark or the record prefix already claims leaves its row out, with a note
// saying so.
func NewCard(labels server.CaptureLabelsAnswer, intents []FleetIntent) Card {
	var card Card
	taken := map[string]string{RecordKey: "record"}
	claim := func(key, name string) bool {
		if other, ok := taken[key]; ok {
			card.Notes = append(card.Notes, fmt.Sprintf("%s's key %s already picks %s, so the card leaves %s out", name, key, other, name))
			return false
		}
		taken[key] = name
		return true
	}
	var links []Row
	for _, l := range labels.Labels {
		if l.Name == FleetLabel && len(intents) > 0 {
			for _, in := range intents {
				if claim(in.Key, in.Name) {
					card.Rows = append(card.Rows, Row{
						Key: in.Key, Name: in.Name, Help: in.Means, Destination: l.Destination,
						Glyph: in.Glyph, Color: in.Color, Label: FleetLabel, Fleet: true, Intent: in.Intent,
					})
				}
			}
			continue
		}
		if !claim(l.Key, l.Name) {
			continue
		}
		row := Row{
			Key: l.Key, Name: l.Name, Help: l.Help, Destination: l.Destination,
			Glyph: l.Glyph, Color: l.Color, Label: l.Name, Fleet: l.Side == "fleet", Link: l.Name == LinkLabel,
		}
		if row.Link {
			links = append(links, row)
			continue
		}
		card.Rows = append(card.Rows, row)
	}
	slices.SortStableFunc(card.Rows, func(a, b Row) int {
		switch {
		case a.Fleet == b.Fleet:
			return 0
		case a.Fleet:
			return -1
		}
		return 1
	})
	card.Rows = append(card.Rows, links...)
	for _, m := range labels.Marks {
		if claim(m.Key, m.Name) {
			card.Marks = append(card.Marks, Prefix{Key: m.Key, Name: m.Name, Help: m.Help, Glyph: m.Glyph, Color: m.Color})
		}
	}
	return card
}

// Pick is the card's answer.
type Pick struct {
	// Row is the row picked, and nil where Enter picked no label.
	Row *Row
	// Now is true where Shift picked fleet's intent.
	Now bool
	// Record is true where the record prefix came first, so the capture is a
	// take.
	Record bool
	// Marks names each mark whose prefix came first.
	Marks []string
	// URL is what the link row read.
	URL string
}

// ErrNothingCaptured is a window that its person left with nothing captured,
// such as esc or ctrl+c at the card, or an empty note.
var ErrNothingCaptured = errors.New("nothing was captured")

// RunCard runs the card's program on this terminal until a key answers it.
// It is a variable so a test can press the keys through Update instead.
var RunCard = func(ctx context.Context, model tea.Model) error {
	_, err := tea.NewProgram(model, tea.WithContext(ctx)).Run()
	return err
}

// Ask shows card and answers the pick, or ErrNothingCaptured where esc or
// ctrl+c closed it.
func Ask(ctx context.Context, card Card) (Pick, error) {
	model := newCardModel(card, gotermstyle.PaletteFor(os.Stdout))
	if err := RunCard(ctx, model); err != nil && !errors.Is(err, tea.ErrInterrupted) {
		return Pick{}, fmt.Errorf("the capture window's card failed, so nothing was captured: %w", err)
	}
	if !model.picked {
		return Pick{}, ErrNothingCaptured
	}
	return model.pick, nil
}

// cardModel is the card as a bubbletea model. r and each mark's key wait for
// the next key. A row's key then picks the row, under every prefix pressed
// first, and Shift with fleet's key marks it now. A prefix pressed twice
// drops, esc drops every pending prefix and then closes, and a key that no
// row or prefix takes does nothing.
type cardModel struct {
	card          Card
	pal           gotermstyle.Palette
	record        bool
	on            map[string]bool
	url           []rune
	urlRow        *Row
	refused       string
	pick          Pick
	picked        bool
	width, height int
}

func newCardModel(card Card, pal gotermstyle.Palette) *cardModel {
	return &cardModel{card: card, pal: pal, on: map[string]bool{}}
}

// takeTick redraws the take's time in the title each second.
type takeTick struct{}

func (m *cardModel) tick() tea.Cmd {
	if !m.recording() {
		return nil
	}
	return tea.Tick(time.Second, func(time.Time) tea.Msg { return takeTick{} })
}

func (m *cardModel) Init() tea.Cmd { return m.tick() }

func (m *cardModel) recording() bool { return !m.card.TakeStarted.IsZero() }

// elapsed is how long the desk's take has recorded, as m:ss.
func (m *cardModel) elapsed() string {
	d := max(time.Since(m.card.TakeStarted), 0).Truncate(time.Second)
	return fmt.Sprintf("%d:%02d", int(d.Minutes()), int(d.Seconds())%60)
}

func (m *cardModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case takeTick:
		next := m.tick()
		return m, next
	case tea.WindowSizeMsg:
		m.width, m.height = msg.Width, msg.Height
	case tea.PasteMsg:
		if m.urlRow != nil {
			m.url = append(m.url, []rune(strings.TrimSpace(msg.Content))...)
		}
	case tea.KeyPressMsg:
		if m.urlRow != nil {
			return m.typeURL(msg)
		}
		return m.press(msg.String())
	}
	return m, nil
}

func (m *cardModel) press(pressed string) (tea.Model, tea.Cmd) {
	switch pressed {
	case "ctrl+c":
		return m, tea.Quit
	case "esc":
		if m.pending() {
			m.record = false
			clear(m.on)
			return m, nil
		}
		return m, tea.Quit
	case "enter":
		return m.done(nil, false)
	case RecordKey:
		if !m.recording() {
			m.record = !m.record
		}
		return m, nil
	}
	for _, p := range m.card.Marks {
		if pressed == p.Key {
			m.on[p.Name] = !m.on[p.Name]
			return m, nil
		}
	}
	for i := range m.card.Rows {
		row := &m.card.Rows[i]
		now := row.Fleet && row.Intent != "" && pressed == strings.ToUpper(row.Key)
		if (pressed != row.Key && !now) || m.refuses(*row) {
			continue
		}
		if row.Link {
			m.urlRow, m.url, m.refused = row, nil, ""
			return m, nil
		}
		return m.done(row, now)
	}
	return m, nil
}

// typeURL takes the link row's URL a key at a time. Enter holds an http or
// https URL, and esc goes back to the rows.
func (m *cardModel) typeURL(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "ctrl+c":
		return m, tea.Quit
	case "esc":
		m.urlRow, m.url, m.refused = nil, nil, ""
	case "enter":
		link, ok := OneLink(string(m.url))
		if !ok {
			m.refused = "that is no http or https URL"
			return m, nil
		}
		m.pick.URL = link
		return m.done(m.urlRow, false)
	case "backspace":
		if len(m.url) > 0 {
			m.url = m.url[:len(m.url)-1]
		}
	case "ctrl+u":
		m.url = nil
	default:
		if msg.Text != "" {
			m.url = append(m.url, []rune(msg.Text)...)
		}
	}
	return m, nil
}

// refuses says that a pending prefix cannot reach row: a link holds no
// audio, and a mark places nothing in fleet.
func (m *cardModel) refuses(row Row) bool {
	return (m.record && row.Link) || (m.marked() && row.Fleet)
}

func (m *cardModel) marked() bool {
	for _, on := range m.on {
		if on {
			return true
		}
	}
	return false
}

func (m *cardModel) pending() bool { return m.record || m.marked() }

func (m *cardModel) done(row *Row, now bool) (tea.Model, tea.Cmd) {
	m.pick.Row, m.pick.Now, m.pick.Record = row, now, m.record
	for _, p := range m.card.Marks {
		if m.on[p.Name] {
			m.pick.Marks = append(m.pick.Marks, p.Name)
		}
	}
	m.picked = true
	return m, tea.Quit
}

func (m *cardModel) View() tea.View {
	view := tea.NewView(m.render())
	view.AltScreen = true
	return view
}

// render is the card's screen: the title with each pending prefix, the
// question, fleet's rows, the labels, the prefixes, then what Shift, enter
// and esc do, centered in the window.
func (m *cardModel) render() string {
	nameWidth, helpWidth := len("record"), len(m.recordHelp())
	for _, r := range m.card.Rows {
		nameWidth, helpWidth = max(nameWidth, len(r.Name)), max(helpWidth, len(r.Help))
	}
	for _, p := range m.card.Marks {
		nameWidth, helpWidth = max(nameWidth, len(p.Name)), max(helpWidth, len(m.markHelp(p)))
	}
	line := func(glyph, key, name, help, tail, color string, refused bool) string {
		code := colorCodes[color]
		if refused {
			code, help = codeFaint, m.pal.Paint(codeFaint, fmt.Sprintf("%-*s", helpWidth, help))
		} else {
			help = fmt.Sprintf("%-*s", helpWidth, help)
		}
		return m.pal.Paint(code, cmpString(glyph, " ")) + "  " + m.pal.Bold(m.pal.Paint(code, key)) + "  " +
			m.pal.Paint(code, fmt.Sprintf("%-*s", nameWidth, name)) + "  " + help + "  " + tail
	}
	lines := []string{m.title(), "", m.pal.Bold(m.question()), ""}
	group := func(fleet bool) {
		added := false
		for _, r := range m.card.Rows {
			if r.Fleet == fleet {
				lines = append(lines, line(r.Glyph, r.Key, r.Name, r.Help, m.pal.Paint(codeFaint, r.Destination), r.Color, m.refuses(r)), "")
				added = true
			}
		}
		if added {
			lines = append(lines, "")
		}
	}
	group(true)
	group(false)
	recordTail := m.pal.Paint(codeFaint, "prefix")
	switch {
	case m.recording():
		recordTail = m.pal.Paint(codeFaint, "a take records")
	case m.record:
		recordTail = m.pal.Bold(m.pal.Paint(gotermstyle.CodeRed, "\u25cf waiting for a key"))
	}
	lines = append(lines, line(recordGlyph, RecordKey, "record", m.recordHelp(), recordTail, "red", m.recording()), "")
	for _, p := range m.card.Marks {
		tail := m.pal.Paint(codeFaint, "prefix")
		if m.on[p.Name] {
			tail = m.pal.Bold(m.pal.Paint(colorCodes[p.Color], "\u25cf waiting for a key"))
		}
		lines = append(lines, line(p.Glyph, p.Key, p.Name, m.markHelp(p), tail, p.Color, false), "")
	}
	for _, note := range m.card.Notes {
		lines = append(lines, m.pal.Paint(gotermstyle.CodeYellow, note))
	}
	if len(m.card.Notes) > 0 {
		lines = append(lines, "")
	}
	return centered(append(lines, m.footer()...), m.width, m.height)
}

func (m *cardModel) title() string {
	title := m.pal.Bold(captureGlyph + " capture")
	if m.recording() {
		title += "   " + m.pal.Paint(gotermstyle.CodeRed, "\u25cf recording "+m.elapsed())
	}
	if m.record {
		title += "   " + m.pal.Bold(m.pal.Paint(gotermstyle.CodeRed, recordGlyph+" "+RecordKey+" \u00b7 record"))
	}
	for _, p := range m.card.Marks {
		if m.on[p.Name] {
			title += "   " + m.pal.Bold(m.pal.Paint(colorCodes[p.Color], strings.TrimSpace(p.Glyph+" "+p.Key)+" \u00b7 "+p.Name+" too"))
		}
	}
	return title
}

func (m *cardModel) question() string {
	switch {
	case m.urlRow != nil:
		return "Which page?"
	case m.record:
		return "Record what? The take starts once you pick."
	case m.marked():
		return "What should " + strings.Join(m.markedNames(), " and ") + " read too?"
	}
	return "What is it?"
}

func (m *cardModel) markedNames() []string {
	var names []string
	for _, p := range m.card.Marks {
		if m.on[p.Name] {
			names = append(names, p.Name)
		}
	}
	return names
}

func (m *cardModel) recordHelp() string {
	return "then a row's key: the take starts, and the pill records"
}

// markHelp is a mark's line: the keys it goes with, then what it adds.
func (m *cardModel) markHelp(p Prefix) string {
	var keys []string
	for _, r := range m.card.Rows {
		if !r.Fleet {
			keys = append(keys, r.Key)
		}
	}
	adds := p.Help
	if adds == "" {
		adds = "on the " + p.Name + " list too"
	}
	return "then " + joinOr(append(keys, "enter")) + ": " + adds
}

// footer is the card's last lines: the URL being typed, or what Shift, enter
// and esc do under the pending prefixes.
func (m *cardModel) footer() []string {
	faint := func(s string) string { return m.pal.Paint(codeFaint, s) }
	if m.urlRow != nil {
		lines := []string{m.pal.Bold("URL: ") + string(m.url) + "\u258f"}
		if m.refused != "" {
			lines = append(lines, m.pal.Paint(gotermstyle.CodeRed, m.refused))
		}
		return append(lines, faint("enter")+" holds it   "+faint("esc")+" goes back")
	}
	var lines []string
	var shift []string
	for _, r := range m.card.Rows {
		if r.Fleet && r.Intent != "" {
			shift = append(shift, r.Key)
		}
	}
	switch {
	case m.marked() && !m.record && !m.recording():
		if first := m.firstMarkedRow(); first != "" {
			lines = append(lines, faint(RecordKey)+" records it as well, as in "+m.markedKeys()+" "+RecordKey+" "+first)
		}
	case !m.marked() && len(shift) > 0:
		lines = append(lines, "Shift with "+joinOr(shift)+" marks it now: first in line, as the budget allows.")
	}
	enter, esc := "takes no label, for review to place", "captures nothing"
	var dropped []string
	if m.record {
		dropped = append(dropped, RecordKey)
	}
	for _, p := range m.card.Marks {
		if m.on[p.Name] {
			dropped = append(dropped, p.Key)
		}
	}
	switch {
	case m.record:
		enter = "records it with no label, for review to place"
	case m.marked():
		enter = "sends it with no label, for review to place"
	}
	if len(dropped) > 0 {
		esc = "drops " + strings.Join(dropped, " and ")
	}
	return append(lines, faint("enter")+" "+enter+"   "+faint("esc")+" "+esc)
}

func (m *cardModel) markedKeys() string {
	var keys []string
	for _, p := range m.card.Marks {
		if m.on[p.Name] {
			keys = append(keys, p.Key)
		}
	}
	return strings.Join(keys, " ")
}

func (m *cardModel) firstMarkedRow() string {
	for _, r := range m.card.Rows {
		if !r.Fleet && !r.Link {
			return r.Key
		}
	}
	return ""
}

// joinOr is words as a, b or c.
func joinOr(words []string) string {
	if n := len(words); n > 1 {
		return strings.Join(words[:n-1], ", ") + " or " + words[n-1]
	}
	return strings.Join(words, "")
}

func cmpString(s, other string) string {
	if s == "" {
		return other
	}
	return s
}

// centered is lines as one block in the middle of a width by height window,
// each cut at its edge. A window not yet measured, or smaller than the block,
// leaves the block at the top left.
func centered(lines []string, width, height int) string {
	blockWidth := 0
	for _, line := range lines {
		blockWidth = max(blockWidth, ansi.StringWidth(line))
	}
	left, top := max((width-blockWidth)/2, 0), max((height-len(lines))/2, 0)
	var b strings.Builder
	b.WriteString(strings.Repeat("\n", top))
	for i, line := range lines {
		if line != "" {
			line = strings.Repeat(" ", left) + line
			if width > 0 {
				line = ansi.Truncate(line, width, "\u2026")
			}
			b.WriteString(line)
		}
		if i < len(lines)-1 {
			b.WriteString("\n")
		}
	}
	return b.String()
}
