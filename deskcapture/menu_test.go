package deskcapture

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/datapointchris/gotermstyle"

	"github.com/datapointchris/ingestion/server"
)

// The capture window's label card picks a label by its key with each mark
// toggled on, Enter picks no label, and esc picks nothing. Fleet's intent
// card keys each intent by the key that fleet's answer gives it, Shift marks
// it now, and the intent that names none takes no Shift.
func TestTheWindowsKeysPickALabelItsMarksAndFleetsIntent(t *testing.T) {
	labels := LabelMenu(server.CaptureLabelsAnswer{
		Labels: []server.CaptureLabelView{{Name: "pattern", Key: "t"}, {Name: "fleet", Key: "f"}},
		Marks:  []server.CaptureMarkView{{Name: "psyche", Key: "m"}},
	})
	bin := t.TempDir()
	fleet := "#!/bin/sh\ncase \"$*\" in\n" +
		"'inbox capture-intents --help') echo 'fleet inbox capture-intents — Print each answer to what a capture is, in the order a capture window offers them' ;;\n" +
		`'inbox capture-intents --json') echo '{"intents":[{"intent":"bug","name":"bug","key":"b"},{"intent":"feature","name":"feature","key":"e"},{"intent":"idea","name":"idea","key":"i"},{"intent":"","name":"other","key":"o"}]}' ;;` +
		"\n*) exit 2 ;;\nesac\n"
	if err := os.WriteFile(filepath.Join(bin, FleetProgram), []byte(fleet), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	answer, err := readIntents(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	intents := IntentMenu(answer)
	if want := "Shift with b, e or i marks it now: first in line, as the budget allows."; intents.Footer != want {
		t.Errorf("the intent card's footer reads %q, want %q", intents.Footer, want)
	}
	key := func(s string) tea.KeyPressMsg {
		switch s {
		case "enter":
			return tea.KeyPressMsg{Code: tea.KeyEnter}
		case "esc":
			return tea.KeyPressMsg{Code: tea.KeyEscape}
		}
		return tea.KeyPressMsg{Code: rune(s[0]), Text: s}
	}
	for _, row := range []struct {
		name   string
		menu   Menu
		keys   []string
		picked bool
		value  *string
		now    bool
		marks  []string
	}{
		{name: "A mark's key turns it on before the label's key picks", menu: labels, keys: []string{"m", "t"}, picked: true, value: new("pattern"), marks: []string{"psyche"}},
		{name: "A mark pressed twice is off", menu: labels, keys: []string{"m", "m", "f"}, picked: true, value: new("fleet")},
		{name: "A stray key does nothing and Enter picks no label", menu: labels, keys: []string{"x", "enter"}, picked: true},
		{name: "Esc picks nothing", menu: labels, keys: []string{"m", "esc"}},
		{name: "Fleet's feature answers to e", menu: intents, keys: []string{"e"}, picked: true, value: new("feature")},
		{name: "Shift marks an intent now", menu: intents, keys: []string{"B"}, picked: true, value: new("bug"), now: true},
		{name: "The answer naming no intent takes no Shift", menu: intents, keys: []string{"O", "o"}, picked: true, value: new("")},
		{name: "Enter picks no intent", menu: intents, keys: []string{"enter", "esc"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			m := NewMenuModel(row.menu, gotermstyle.Palette{})
			for _, k := range row.keys {
				if _, quit := m.Update(key(k)); quit != nil {
					break
				}
			}
			pick, picked := m.Answer()
			var value *string
			if pick.Option != nil {
				value = &pick.Option.Value
			}
			if picked != row.picked || (value == nil) != (row.value == nil) || (value != nil && *value != *row.value) || pick.Now != row.now || !slices.Equal(pick.On, row.marks) {
				t.Errorf("the keys %q picked %v %+v, want picked %v with %v, now %v and marks %q", row.keys, picked, pick, row.picked, row.value, row.now, row.marks)
			}
		})
	}
}
