package deskcapture

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/datapointchris/gotermstyle"
)

// Option is one answer that a key picks on a capture menu.
type Option struct {
	Key, Name, Help string
	// Value is what the answer stands for, such as a label's name or fleet's
	// intent.
	Value string
	// Shift says that the key with Shift picks the answer marked now.
	Shift bool
}

// Toggle is one mark that a key turns on and off before an answer is
// picked.
type Toggle struct{ Key, Name, Help string }

// Menu is one card of the capture window: a question and the keys that
// answer it.
type Menu struct {
	Question string
	Options  []Option
	Toggles  []Toggle
	// Enter, where it is set, names what Enter picks: no answer at all.
	Enter  string
	Footer string
}

// Pick is a menu's answer.
type Pick struct {
	// Option is the answer picked, and nil where Enter picked none.
	Option *Option
	// Now is true where Shift picked it.
	Now bool
	// On names each toggle left on.
	On []string
}

// ErrNothingCaptured is a window that its person left with nothing captured,
// such as esc or ctrl+c at a menu, an empty note or an empty URL.
var ErrNothingCaptured = errors.New("nothing was captured")

// RunMenu runs a menu's program on this terminal until a key answers it. It
// is a variable so a test can press the keys through Update instead.
var RunMenu = func(ctx context.Context, model tea.Model) error {
	_, err := tea.NewProgram(model, tea.WithContext(ctx)).Run()
	return err
}

// Ask shows menu and answers the pick, or ErrNothingCaptured where esc or
// ctrl+c closed it.
func Ask(ctx context.Context, menu Menu) (Pick, error) {
	model := NewMenuModel(menu, gotermstyle.PaletteFor(os.Stdout))
	if err := RunMenu(ctx, model); err != nil && !errors.Is(err, tea.ErrInterrupted) {
		return Pick{}, fmt.Errorf("the capture window's menu failed, so nothing was captured: %w", err)
	}
	if !model.picked {
		return Pick{}, ErrNothingCaptured
	}
	return model.pick, nil
}

// MenuModel is one menu as a bubbletea model. A key naming an answer closes
// it, a toggle's key flips the toggle, esc and ctrl+c close it with nothing
// picked, and every other key does nothing, so a stray key picks nothing.
type MenuModel struct {
	menu          Menu
	pal           gotermstyle.Palette
	on            map[string]bool
	pick          Pick
	picked        bool
	width, height int
}

// NewMenuModel is menu's model, drawn in pal.
func NewMenuModel(menu Menu, pal gotermstyle.Palette) *MenuModel {
	return &MenuModel{menu: menu, pal: pal, on: map[string]bool{}}
}

// Answer is the pick, and false where nothing was picked.
func (m *MenuModel) Answer() (Pick, bool) { return m.pick, m.picked }

func (m *MenuModel) Init() tea.Cmd { return nil }

func (m *MenuModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width, m.height = msg.Width, msg.Height
	case tea.KeyPressMsg:
		pressed := msg.String()
		switch pressed {
		case "esc", "ctrl+c":
			return m, tea.Quit
		case "enter":
			if m.menu.Enter != "" {
				m.done(nil, false)
				return m, tea.Quit
			}
			return m, nil
		}
		for _, t := range m.menu.Toggles {
			if pressed == t.Key {
				m.on[t.Name] = !m.on[t.Name]
				return m, nil
			}
		}
		for i, o := range m.menu.Options {
			switch {
			case pressed == o.Key:
				m.done(&m.menu.Options[i], false)
				return m, tea.Quit
			case o.Shift && pressed == strings.ToUpper(o.Key):
				m.done(&m.menu.Options[i], true)
				return m, tea.Quit
			}
		}
	}
	return m, nil
}

func (m *MenuModel) done(o *Option, now bool) {
	m.pick, m.picked = Pick{Option: o, Now: now}, true
	for _, t := range m.menu.Toggles {
		if m.on[t.Name] {
			m.pick.On = append(m.pick.On, t.Name)
		}
	}
}

func (m *MenuModel) View() tea.View {
	view := tea.NewView(m.card())
	view.AltScreen = true
	return view
}

// card is the menu's screen: the question, an answer a line, each toggle
// with whether it is on, then what Enter and esc do, centered in the window.
func (m *MenuModel) card() string {
	width := 0
	for _, o := range m.menu.Options {
		width = max(width, len(o.Name))
	}
	for _, t := range m.menu.Toggles {
		width = max(width, len(t.Name)+4)
	}
	lines := []string{m.pal.Bold(m.menu.Question), ""}
	for _, o := range m.menu.Options {
		lines = append(lines, m.pal.Bold(m.pal.Paint(gotermstyle.CodeCyan, o.Key))+"  "+fmt.Sprintf("%-*s", width, o.Name)+"  "+o.Help)
	}
	if len(m.menu.Toggles) > 0 {
		lines = append(lines, "")
	}
	for _, t := range m.menu.Toggles {
		box := "[ ]"
		if m.on[t.Name] {
			box = m.pal.Paint(gotermstyle.CodeGreen, "[x]")
		}
		lines = append(lines, m.pal.Bold(m.pal.Paint(gotermstyle.CodeMagenta, t.Key))+"  "+box+" "+fmt.Sprintf("%-*s", width-4, t.Name)+"  "+t.Help)
	}
	lines = append(lines, "")
	if m.menu.Footer != "" {
		lines = append(lines, m.menu.Footer)
	}
	keys := "esc captures nothing"
	if m.menu.Enter != "" {
		keys = "enter " + m.menu.Enter + "  " + keys
	}
	return centered(append(lines, keys), m.width, m.height)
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
		if width > 0 {
			line = ansi.Truncate(line, width-left, "")
		}
		b.WriteString(strings.Repeat(" ", left) + line)
		if i < len(lines)-1 {
			b.WriteString("\n")
		}
	}
	return b.String()
}
