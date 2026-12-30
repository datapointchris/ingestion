package deskcapture

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/datapointchris/gotermstyle"

	"github.com/datapointchris/ingestion/server"
)

// The card's keys: a row's key picks it, Shift marks fleet's intent now, r
// and a mark's key wait for a row, a prefix pressed twice drops, esc drops
// the prefixes and then closes, and the link row reads its URL on the card.
func TestTheCardsKeysPickARowUnderItsPrefixes(t *testing.T) {
	bin := t.TempDir()
	fleet := "#!/bin/sh\n[ \"$*\" = 'inbox capture-intents --json' ] || exit 2\n" +
		`echo '{"intents":[{"intent":"bug","name":"bug","key":"b","glyph":"x","color":"red"},{"intent":"feature","name":"feature","key":"e"},{"intent":"","name":"other","key":"o"}]}'` + "\n"
	if err := os.WriteFile(filepath.Join(bin, FleetProgram), []byte(fleet), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	intents, err := readIntents(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	card := NewCard(server.CaptureLabelsAnswer{
		Labels: []server.CaptureLabelView{
			{Name: "link", Key: "l", Destination: "life-articles"},
			{Name: "fleet", Key: "f", Destination: "fleet-captures", Side: "fleet"},
			{Name: "pattern", Key: "p", Destination: "patterns"},
		},
		Marks: []server.CaptureMarkView{{Name: "psyche", Key: "s"}},
	}, intents)
	keys := func(typed string) []tea.KeyPressMsg {
		var out []tea.KeyPressMsg
		for k := range strings.FieldsSeq(typed) {
			switch k {
			case "enter":
				out = append(out, tea.KeyPressMsg{Code: tea.KeyEnter})
			case "esc":
				out = append(out, tea.KeyPressMsg{Code: tea.KeyEscape})
			default:
				for _, r := range k {
					out = append(out, tea.KeyPressMsg{Code: r, Text: string(r)})
				}
			}
		}
		return out
	}
	for _, row := range []struct {
		name, keys string
		recording  bool
		picked     bool
		row, url   string
		now        bool
		record     bool
		marks      []string
	}{
		{name: "b picks fleet's bug", keys: "b", picked: true, row: "bug"},
		{name: "Shift marks it now", keys: "B", picked: true, row: "bug", now: true},
		{name: "The row naming no intent takes no Shift", keys: "O o", picked: true, row: "other"},
		{name: "r records the row picked after it", keys: "r B", picked: true, row: "bug", now: true, record: true},
		{name: "s adds the psyche mark", keys: "s p", picked: true, row: "pattern", marks: []string{"psyche"}},
		{name: "r and s together", keys: "r s p", picked: true, row: "pattern", record: true, marks: []string{"psyche"}},
		{name: "A mark does not reach fleet's rows", keys: "s b enter", picked: true, marks: []string{"psyche"}},
		{name: "r does not reach the link row", keys: "r l enter", picked: true, record: true},
		{name: "A prefix pressed twice drops", keys: "s s p", picked: true, row: "pattern"},
		{name: "Esc drops the prefixes first", keys: "r s esc p", picked: true, row: "pattern"},
		{name: "Esc closes the card", keys: "esc"},
		{name: "The link row reads its URL", keys: "l https://example.com/a enter", picked: true, row: "link", url: "https://example.com/a"},
		{name: "A URL that is none stays, and esc goes back", keys: "l notaurl enter esc esc"},
		{name: "r does nothing while a take records", keys: "r b", recording: true, picked: true, row: "bug"},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := card
			if row.recording {
				c.TakeStarted = time.Now()
			}
			m := newCardModel(c, gotermstyle.Palette{})
			for _, k := range keys(row.keys) {
				if _, quit := m.Update(k); quit != nil {
					break
				}
			}
			var name string
			if m.pick.Row != nil {
				name = m.pick.Row.Name
			}
			got := m.pick
			if m.picked != row.picked || name != row.row || got.URL != row.url || got.Now != row.now || got.Record != row.record || !slices.Equal(got.Marks, row.marks) {
				t.Errorf("%q picked %v: row %q url %q now %v record %v marks %q; want %v: row %q url %q now %v record %v marks %q",
					row.keys, m.picked, name, got.URL, got.Now, got.Record, got.Marks, row.picked, row.row, row.url, row.now, row.record, row.marks)
			}
		})
	}
}

// fleet's intents replace the fleet label's row, and a label whose key r or
// a mark already claims is left out with a note naming it.
func TestTheCardLeavesOutTheFleetLabelAndAClashingKey(t *testing.T) {
	card := NewCard(server.CaptureLabelsAnswer{
		Labels: []server.CaptureLabelView{{Name: "fleet", Key: "f"}, {Name: "reading", Key: "r"}, {Name: "pattern", Key: "p"}},
		Marks:  []server.CaptureMarkView{{Name: "psyche", Key: "s"}},
	}, []FleetIntent{{Intent: "bug", Name: "bug", Key: "b"}})
	var names []string
	for _, r := range card.Rows {
		names = append(names, r.Name)
	}
	if !slices.Equal(names, []string{"bug", "pattern"}) || len(card.Notes) != 1 || !strings.Contains(card.Notes[0], "reading") {
		t.Errorf("the card's rows are %q with notes %q, want bug and pattern, with one note on reading", names, card.Notes)
	}
}

// A note keeps its markdown heading, and loses the scissors line and all
// under it.
func TestANoteIsCutAtItsScissorsLine(t *testing.T) {
	template := noteTemplate(Choice{Label: "pattern"}, Pick{}, Moment{})
	if got := cutNote("# A heading\nthe day\n" + template); got != "# A heading\nthe day" {
		t.Errorf("the saved note reads %q, want its heading and line kept", got)
	}
}
