package review

import (
	"sync"

	tea "charm.land/bubbletea/v2"
	"github.com/datapointchris/gotermboard"
)

// noteBoxLines is the note box's height, so a few sentences show whole while the card stays above
// it.
const noteBoxLines = 6

// noteDrafts holds what a note's box held when esc closed it, or when its placement failed, by
// item key, so the box opens on it again. A placement's write runs off the screen's loop, so the
// map is locked.
type noteDrafts struct {
	mu   sync.Mutex
	held map[string]string
}

// draft is the text kept on key.
func (d *noteDrafts) draft(key string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.held[key]
}

// keep keeps typed as key's draft, and drops the draft where typed is empty.
func (d *noteDrafts) keep(key, typed string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if typed == "" {
		delete(d.held, key)
		return
	}
	if d.held == nil {
		d.held = map[string]string{}
	}
	d.held[key] = typed
}

// askNote asks for a note on key in a box under text, opening on its draft in drafts. esc keeps
// what was typed, and reopen names the key that opens on it. Enter hands then what was typed,
// trimmed, which is empty where nothing was, and keeps it as the draft until its placement lands.
func askNote(m *gotermboard.Model, drafts *noteDrafts, key, text, reopen string, then func(note string) tea.Cmd) {
	m.Ask(gotermboard.Question{
		Text: text, Box: noteBoxLines, Draft: drafts.draft(key),
		Kept: func(typed string) { drafts.keep(key, typed) },
		Cancel: func() tea.Cmd {
			if drafts.draft(key) != "" {
				m.Say("nothing placed, and " + reopen + " opens on what you typed")
				return nil
			}
			return NothingWritten(m)()
		},
		Answer: func(typed string) tea.Cmd {
			drafts.keep(key, typed)
			return then(typed)
		},
	})
}
