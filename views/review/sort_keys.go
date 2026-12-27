package review

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	tea "charm.land/bubbletea/v2"
	"github.com/datapointchris/gotermboard"

	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

// The owner's own words sort by label rather than by review's choices. Each capture label of the
// set in force sorts the item under the cursor on the label's declared key in uppercase, and each
// mark toggles on its own key, for the next sort to send. Neither binds on an outsider's item, where
// review's choices bind instead, so F is the fleet label on the owner's words and suggestion on an
// outsider's item. Under a set that declares no capture label, review's choices bind on the owner's
// words too, so every item keeps a key that places it.

// SortKey is the key that review binds for a capture label's or mark's declared key: the key in
// uppercase, so it never takes a lowercase key that gotermboard binds on every board.
func SortKey(declared string) string { return strings.ToUpper(declared) }

// sorts says whether the item under the cursor sorts by label: the owner's own words, under a set
// that declares a capture label.
func (b *Board) sorts(m *gotermboard.Model) bool {
	h := b.queue.Value()
	it, listed := h.item(m.Cursor())
	return listed && it.Zone == store.Owner && len(h.labels) > 0
}

// choicesBind says whether review's choices bind on the item under the cursor: each item that does
// not sort by label, and the cursor on no item.
func (b *Board) choicesBind(m *gotermboard.Model) bool { return !b.sorts(m) }

// sortActions are the keys of each capture label and mark that the queue's read names, each bound
// where the item under the cursor sorts by label.
func (b *Board) sortActions() []gotermboard.Action {
	h := b.queue.Value()
	var actions []gotermboard.Action
	for _, l := range h.labels {
		key := SortKey(l.Key)
		actions = append(actions, gotermboard.Action{
			Keys: []string{key}, Footer: key + " " + l.Name, Applies: b.sorts, Run: b.onItem(b.sortUnder(l)),
			Label: "sort the owner's words under " + l.Name + ", as your decision: placed on " + l.Destination + " and read as is, with the marks the card shows. " + l.Help,
		})
	}
	for _, mark := range h.marks {
		key := SortKey(mark.Key)
		actions = append(actions, gotermboard.Action{
			Keys: []string{key}, Footer: key + " " + mark.Name + " mark", Applies: b.sorts, Run: b.onItem(b.toggleMark(mark.Name)),
			Label: "put the " + mark.Name + " mark on the owner's words, or take it off, for the next sort to send. It writes nothing until a label's key sorts the item",
		})
	}
	return actions
}

// sortUnder sorts it under label, with the marks that its card shows where a toggle changed them.
// A sort is one key, so it asks no rating.
func (b *Board) sortUnder(label server.CaptureLabelView) func(*gotermboard.Model, item) tea.Cmd {
	return func(m *gotermboard.Model, it item) tea.Cmd {
		body := server.PlaceRequest{Label: label.Name}
		if marks, toggled := b.marks[it.Key]; toggled {
			body.Marks = &marks
		}
		return b.placeWrite(m, it, body)
	}
}

// cardMarks is the marks that its card shows, which the next sort sends: those that a toggle left,
// else those that it carries.
func (b *Board) cardMarks(it item) []string {
	if marks, toggled := b.marks[it.Key]; toggled {
		return marks
	}
	return it.Marks
}

// toggleMark puts mark on its card, or takes it off, keeping the order that the set declares.
func (b *Board) toggleMark(mark string) func(*gotermboard.Model, item) tea.Cmd {
	return func(m *gotermboard.Model, it item) tea.Cmd {
		held := b.cardMarks(it)
		on := !slices.Contains(held, mark)
		marks := []string{}
		for _, declared := range b.queue.Value().marks {
			if declared.Name == mark && on || declared.Name != mark && slices.Contains(held, declared.Name) {
				marks = append(marks, declared.Name)
			}
		}
		b.marks[it.Key] = marks
		if on {
			m.Say(mark + " mark on " + Outsider(it.Key) + ", which its sort sends")
		} else {
			m.Say(mark + " mark off " + Outsider(it.Key) + ", which its sort sends")
		}
		m.Rebuild()
		return nil
	}
}

// sortLine is the keys that sort the owner's own words, as `F fleet · T pattern · d drop · M psyche
// mark`, with each mark on its card checked, and empty where the queue names no label.
func sortLine(h held, marks []string) string {
	if len(h.labels) == 0 {
		return ""
	}
	var keys []string
	for _, l := range h.labels {
		keys = append(keys, SortKey(l.Key)+" "+l.Name)
	}
	keys = append(keys, KeyDrop+" drop")
	for _, mark := range h.marks {
		shown := SortKey(mark.Key) + " " + mark.Name + " mark"
		if slices.Contains(marks, mark.Name) {
			shown += " ✓"
		}
		keys = append(keys, shown)
	}
	return strings.Join(keys, " · ")
}

// guessWords is the topics stage's guess at a part's label, as `pattern 0.82`.
func guessWords(g *server.ReviewPartGuess) string {
	switch {
	case g == nil:
		return "none kept, because the part was split before the store kept guesses"
	case g.Label == nil:
		return "no label, because the split's prompt quoted none"
	}
	return *g.Label + " " + strconv.FormatFloat(g.Confidence, 'f', 2, 64)
}

// sortSection is what the card of the owner's own words is sorted from: the topics stage's guess at
// its label and the mood that it read, where it is a capture's part, the keys that sort it with the
// marks that the sort sends, and how often the guess matched the newest sorts.
func (b *Board) sortSection(h held, it item) string {
	if it.Zone != store.Owner {
		return ""
	}
	var rows []string
	if p := it.Part; p != nil {
		rows = append(rows, "- **part** "+literalLine(fmt.Sprintf("%d of %s", p.N, p.Capture)), "- **guess** "+literalLine(guessWords(p.Guess)))
		if p.Mood != nil {
			rows = append(rows, "- **mood** "+literalLine(fmt.Sprintf("valence %+.1f, arousal %.1f", p.Mood.Valence, p.Mood.Arousal)))
		}
	}
	if line := sortLine(h, b.cardMarks(it)); line != "" {
		rows = append(rows, "- **sort** "+literalLine(line))
	}
	if r := h.guessRecord; r.Sorts > 0 {
		rows = append(rows, fmt.Sprintf("- **guess matched** %d of the last %d sorts", r.Matched, r.Sorts))
	}
	if len(rows) == 0 {
		return ""
	}
	return "\n## The sort\n\n" + strings.Join(rows, "\n") + "\n"
}
