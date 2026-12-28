package review

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/datapointchris/gotermboard"
	"github.com/datapointchris/gotermboard/terminalcontrol"

	"github.com/datapointchris/ingestion/critique"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

const dim = "\033[2m"

// columns are a row's first line: the channel, the title, why it waits, the critique's
// recommendation and score, the source's length, views and likes per view, and how long ago the
// item was made at its source. The title is the cut column, so a narrow screen cuts it before the
// numbers after it. The item's key and the critique's reason sit dim on the line under it.
var columns = []gotermboard.Column{
	{Title: "CHANNEL"},
	{Title: "TITLE", Cut: true},
	{Title: "WHY"},
	{Title: "CRITIQUE"},
	{Title: "LEN", Right: true},
	{Title: "VIEWS", Right: true},
	{Title: "L/V", Right: true},
	{Title: "AGE", Right: true},
}

// Frame is gotermboard.Board's, one frame for a live table and --once alike.
func (b *Board) Frame(now time.Time, grouping string) gotermboard.Frame {
	b.writes.SayEnded()
	h := b.queue.Value()
	unread := b.queue.Status().ReadAt.IsZero()
	items := sorted(b.shown(h), sorts[b.sortAt])
	b.grouping, b.ranked = grouping, b.ranked[:0]
	for _, it := range items {
		b.ranked = append(b.ranked, it.Key)
	}
	groups := b.grouped(items, grouping, now)
	b.drawn = b.drawn[:0]
	clear(b.drawnIn)
	for _, g := range groups {
		for _, r := range g.Rows {
			b.drawn = append(b.drawn, r.Key)
			b.drawnIn[r.Key] = g.Key
		}
	}
	if len(b.drawn) == 0 && !unread {
		groups = append(groups, gotermboard.Group{
			Key: "empty", Title: gotermboard.Line{gotermboard.C("Nothing waits on a person.", "")}, Still: true,
		})
	}
	return gotermboard.Frame{
		Strip: []gotermboard.Line{
			b.header(h, grouping, unread),
			gotermboard.ReadStatus(b.statuses(), now),
			b.writes.Line(now),
		},
		Charts:  func(width, _ int) []gotermboard.Line { return choiceBar(h, unread, width) },
		Columns: columns,
		Groups:  groups,
	}
}

// header counts what waits and names the grouping.
func (b *Board) header(h held, grouping string, unread bool) gotermboard.Line {
	waiting := "unread"
	if !unread {
		waiting = strconv.Itoa(len(b.shown(h))) + " waiting"
	}
	sort := sorts[b.sortAt]
	return gotermboard.Line{
		gotermboard.C("review ", ""), gotermboard.C(waiting, gotermboard.Bold), gotermboard.C("  group ", ""), gotermboard.C(grouping, gotermboard.Bold),
		gotermboard.C("  sort ", ""), gotermboard.C(sort, gotermboard.Bold), gotermboard.C(", "+sortWords[sort], ""),
	}
}

// choiceBar is a line for each choice: its key, where it sends an item and what it does, then the
// line that names what each digit of the note's menu places, each cut at the screen's width. A
// choice's key places at once, so every key stays on screen. A choice that the set in force gives
// no destination is drawn in yellow, and the queue's choices missing say why none places.
func choiceBar(h held, unread bool, width int) []gotermboard.Line {
	if unread {
		return nil
	}
	if h.choices == nil {
		_, why := ChoiceIn(h.choices, route.ChoiceArticles)
		return []gotermboard.Line{{gotermboard.C(cut(why, width), gotermboard.Yellow)}}
	}
	var lines []gotermboard.Line
	for _, c := range h.choices {
		bound, ok := ChoiceBindings[c.Choice]
		if !ok {
			continue
		}
		label, color := " "+choiceLabel(c, h.watchDefault), ""
		if c.Missing != nil {
			color = gotermboard.Yellow
		}
		help := ""
		if r, ok := route.ChoiceOf(c.Choice); ok {
			help = "  " + r.Help
		}
		used := utf8.RuneCountInString(bound.Key + label)
		lines = append(lines, gotermboard.Line{
			gotermboard.C(bound.Key, gotermboard.Bold), gotermboard.C(cut(label, width-1), color), gotermboard.C(cut(help, width-used), dim),
		})
	}
	digits := KeyNote + " note, then by its digit:"
	for i, e := range noteEntries(h) {
		digits += fmt.Sprintf("  %d %s", i+1, e.name())
	}
	lines = append(lines, gotermboard.Line{gotermboard.C(cut(digits, width), "")})
	if sorting := sortLine(h, nil); sorting != "" {
		lines = append(lines, gotermboard.Line{gotermboard.C(cut("the owner's words: "+sorting, width), "")})
	}
	return lines
}

// cut is text cut to at most width runes.
func cut(text string, width int) string {
	if width <= 0 {
		return ""
	}
	if runes := []rune(text); len(runes) > width {
		return string(runes[:width])
	}
	return text
}

// choiceLabel is a choice with where it sends an item, as `learning → learning`, archive and drop
// bare, and the one that picks a playlist with the playlist that enter takes.
func choiceLabel(c server.ReviewChoice, watchDefault *string) string {
	name := shownName(c.Choice)
	switch {
	case c.Missing != nil:
		return name + " → no destination"
	case c.Destination == nil:
		return name
	case c.Playlist && watchDefault != nil:
		return name + " → " + *c.Destination + ", " + Outsider(*watchDefault) + " unless picked"
	}
	return name + " → " + *c.Destination
}

// destinationLabel is a destination with the side it gives, as `life-articles → personal`.
func destinationLabel(d server.ReviewDestination) string {
	if d.Side == nil {
		return d.Name + " → drops"
	}
	return d.Name + " → " + *d.Side
}

// statuses are the reads the strip names: the queue and the parses, and the playlists once a
// watch asked for them.
func (b *Board) statuses() []gotermboard.Status {
	out := []gotermboard.Status{b.queue.Status(), b.parses.Status()}
	if status, asked := b.choiceKeys.PlaylistsStatus(); asked {
		out = append(out, status)
	}
	return out
}

// shown is the queue less each item a write is pending on, since every decision takes the item out
// of the queue. A read begun after a write landed settles its item first. An item whose write
// failed stays, with its error on it.
func (b *Board) shown(h held) []item {
	b.writes.Settle(h.readFrom)
	pending := b.writes.PendingRows()
	if len(pending) == 0 {
		return h.items
	}
	var kept []item
	for _, it := range h.items {
		if p, held := pending[it.Key]; held && p.Fault == "" {
			continue
		}
		kept = append(kept, it)
	}
	return kept
}

// grouped is the items as the grouping draws them, each group in the order of items, which the
// sort in force orders. A channel or connector group with more items leads. Channel groups any
// grouping that the board does not name.
func (b *Board) grouped(items []item, grouping string, now time.Time) []gotermboard.Group {
	unread := b.queue.Status().ReadAt.IsZero()
	switch grouping {
	case store.GroupByConnector:
		return b.groupedBy(items, "connector", connectorsOf, now, unread)
	case store.GroupByNone:
		return b.oneList(items, now)
	}
	return b.groupedBy(items, "channel", func(it item) string { return cmp.Or(channelOf(it), "no channel") }, now, unread)
}

// oneList is every item as one list. Its group draws no header of its own: the first column's
// title sits where a group's name would, beside the other columns' titles, and stays on screen as
// the table scrolls.
func (b *Board) oneList(items []item, now time.Time) []gotermboard.Group {
	if len(items) == 0 {
		return nil
	}
	g := gotermboard.Group{Key: "all", Title: gotermboard.Line{gotermboard.C(columns[0].Title, gotermboard.Bold)}, Still: true, Heading: true}
	for _, it := range items {
		g.Rows = append(g.Rows, b.row(it, now))
	}
	return []gotermboard.Group{g}
}

// groupedBy is a group for each name that nameOf gives an item, the name with the most items first.
func (b *Board) groupedBy(items []item, kind string, nameOf func(item) string, now time.Time, unread bool) []gotermboard.Group {
	counts := map[string]int{}
	for _, it := range items {
		counts[nameOf(it)]++
	}
	names := slices.SortedFunc(maps.Keys(counts), func(a, z string) int { return cmp.Or(counts[z]-counts[a], strings.Compare(a, z)) })
	var groups []gotermboard.Group
	for _, name := range names {
		groups = b.appendGroup(groups, kind+"/"+name, name, items, func(it item) bool { return nameOf(it) == name }, now, unread)
	}
	return groups
}

// appendGroup appends a group of the items keep holds, and nothing where it holds none.
func (b *Board) appendGroup(groups []gotermboard.Group, key, title string, items []item, keep func(item) bool, now time.Time, unread bool) []gotermboard.Group {
	g := gotermboard.Group{Key: key, Title: gotermboard.Line{gotermboard.C(terminalcontrol.Strip(title), gotermboard.Bold)}, Counted: !unread}
	for _, it := range items {
		if keep(it) {
			g.Rows = append(g.Rows, b.row(it, now))
		}
	}
	if len(g.Rows) == 0 {
		return groups
	}
	g.Count = len(g.Rows)
	return append(groups, g)
}

// row is one waiting item: its channel, its title, why it waits, the critique's recommendation and
// score, the source's length, views and likes per view, and how long ago it was made at its
// source. Dim under it are its key, its connectors and the critique's reason. A failed write puts
// its error there in red instead.
func (b *Board) row(it item, now time.Time) gotermboard.Row {
	key := it.Key
	lengthCell, views, likeRatio := dash(), dash(), dash()
	if it.LengthS != nil {
		lengthCell = gotermboard.C(length(*it.LengthS), "")
	}
	if it.Views != nil {
		views = gotermboard.C(count(*it.Views), "")
	}
	if ratio, ok := likesPerView(it); ok {
		likeRatio = gotermboard.C(percent(ratio), "")
	}
	age := dash()
	if it.SourceTS != nil {
		age = gotermboard.Ticking(gotermboard.Ago(now.Sub(made(it))), "")
	}
	under := gotermboard.C(underLine(it), dim)
	title := gotermboard.Line{gotermboard.C(Outsider(orDash(it.Title)), "")}
	if p, held := b.writes.Pending(key); held && p.Fault != "" {
		title = append(gotermboard.Line{gotermboard.C("write failed  ", gotermboard.Red)}, title...)
		under = gotermboard.C(strings.ReplaceAll(strings.TrimSpace(p.Fault), "\n", "; "), gotermboard.Red)
	}
	return gotermboard.Row{
		Key: key,
		Cells: []gotermboard.Cell{
			gotermboard.C(Outsider(sourceOf(it)), ""), gotermboard.C(it.Reason, ""), critiqueCell(it),
			lengthCell, views, likeRatio, age,
		},
		Cut:         title,
		Under:       under,
		Text:        filterText(it),
		Document:    func(width int) []gotermboard.Line { return b.renderer.Lines(b.document(key), min(width, readingWidth)) },
		ReaderTitle: Outsider(key),
	}
}

// readingWidth caps the reading pane, so prose keeps a readable measure on a wide screen.
const readingWidth = 110

// critiqueCell is the critique's recommendation and score, as `SKIM 6`: READ green, SKIM yellow
// and SKIP red. Before the critique lands, it says how the critique stands, dim, and a dash where
// the item takes none.
func critiqueCell(it item) gotermboard.Cell {
	if c := it.critique; c != nil {
		code := gotermboard.Yellow
		switch c.Recommendation {
		case critique.RecommendRead:
			code = gotermboard.Green
		case critique.RecommendSkip:
			code = gotermboard.Red
		}
		return gotermboard.C(c.Recommendation+" "+strconv.Itoa(c.Score), code)
	}
	switch {
	case it.critiqueFault != "":
		return gotermboard.C("unreadable", gotermboard.Red)
	case it.Critique == nil, it.Critique.State == server.CritiqueUnasked:
		return dash()
	case it.Critique.State == server.CritiqueFailed:
		return gotermboard.C("failed", gotermboard.Red)
	case it.Critique.State == server.CritiqueUnclaimed:
		return gotermboard.C("waiting", dim)
	}
	return gotermboard.C("writing", dim)
}

func dash() gotermboard.Cell { return gotermboard.C("—", dim) }

// underLine is the item's key, its connectors, a part's guess at its label, and the critique's
// reason.
func underLine(it item) string {
	parts := []string{it.Key}
	if len(it.Connectors) > 0 {
		parts = append(parts, strings.Join(it.Connectors, ", "))
	}
	if p := it.Part; p != nil && p.Guess != nil && p.Guess.Label != nil {
		parts = append(parts, "guess: "+guessWords(p.Guess))
	}
	if it.critique != nil && it.critique.Reason != "" {
		parts = append(parts, it.critique.Reason)
	}
	return Outsider(strings.Join(parts, " · "))
}

// filterText is what the filter matches beyond the row: the URL, the critique's category, reason
// and tags, and the sightings' fields and tags.
func filterText(it item) string {
	var words []string
	if it.URL != nil {
		words = append(words, *it.URL)
	}
	if c := it.critique; c != nil {
		words = append(words, c.Category, c.Reason)
		words = append(words, c.Tags...)
	}
	for _, s := range it.Sightings {
		words = append(words, s.Tags...)
		for _, name := range sortedKeys(s.Fields) {
			words = append(words, name, s.Fields[name])
		}
	}
	return Outsider(strings.Join(words, " "))
}

// since is when the item began to wait.
func since(it item) time.Time {
	at, err := time.Parse(store.StampLayout, it.WaitingSinceTS)
	if err != nil {
		return time.Now()
	}
	return at
}

// Outsider is text that a stranger may have written, with every terminal control taken out, so a
// title, a body or a comment cannot drive the terminal it is drawn on.
func Outsider(text string) string { return terminalcontrol.Strip(text) }

func orDash(s *string) string {
	if s == nil || *s == "" {
		return "—"
	}
	return *s
}

func sortedKeys(m map[string]string) []string { return slices.Sorted(maps.Keys(m)) }

// SchemaVersion is the shape `ingestion tui --view review --json` prints, which
// schemas/tui-review.schema.json holds.
const SchemaVersion = 5

// Snapshot is what --json prints: each waiting item ordered by the board's default grouping and,
// within each group, by the sort in force, beside the group it draws under, the source the row
// names and its rank under the sort, then the key that picks each choice, the digit that the
// note's menu places with by each placing choice or destination, the key that sorts the owner's
// words under each capture label and that toggles each mark, how often a part's guess matched its
// sort, and how each read stands. A display left grouped otherwise does not change it.
type Snapshot struct {
	SchemaVersion        int                  `json:"schema_version"`
	TakenAt              time.Time            `json:"taken_at"`
	Grouping             string               `json:"grouping"`
	Sort                 string               `json:"sort"`
	Choices              []ChoiceKey          `json:"choices"`
	WatchDefaultPlaylist *string              `json:"watch_default_playlist"`
	NoteChoices          []NoteChoiceKey      `json:"note_choices"`
	LabelChoices         []LabelKey           `json:"label_choices"`
	MarkKeys             []MarkKey            `json:"mark_keys"`
	GuessRecord          store.GuessRecord    `json:"guess_record"`
	Items                []ItemShown          `json:"items"`
	Sources              []gotermboard.Status `json:"sources"`
	Unread               []string             `json:"unread_sources,omitempty"`
}

// ChoiceKey is the key that picks a choice, and where the choice sends an item.
type ChoiceKey struct {
	Key string `json:"key"`
	server.ReviewChoice
}

// NoteChoiceKey is the digit that the note's menu places with, by a choice or, where no choice
// reaches it, on a destination by name. One of Choice and Destination is set.
type NoteChoiceKey struct {
	Key         string  `json:"key"`
	Choice      *string `json:"choice"`
	Destination *string `json:"destination"`
}

// LabelKey is the key that sorts the owner's own words under a capture label, and the label with
// the destination that it places them on.
type LabelKey struct {
	Key string `json:"key"`
	server.CaptureLabelView
}

// MarkKey is the key that toggles a capture mark on the owner's own words, and the mark.
type MarkKey struct {
	Key string `json:"key"`
	server.CaptureMarkView
}

// ItemShown is one row: the queue's item as the service answered it, the group it draws under, the
// source its first column names, and the marks that its card shows, which a sort by label sends.
type ItemShown struct {
	Group  string            `json:"group"`
	Source string            `json:"source"`
	Rank   int               `json:"rank"`
	Marks  []string          `json:"marks"`
	Item   server.ReviewItem `json:"item"`
}

// Snapshot reads what the board holds now.
func (b *Board) Snapshot(now time.Time) Snapshot {
	h := b.queue.Value()
	grouping := b.Groupings()[0]
	sort := sorts[b.sortAt]
	snap := Snapshot{
		SchemaVersion: SchemaVersion, TakenAt: now.UTC(), Grouping: grouping, Sort: sort, WatchDefaultPlaylist: h.watchDefault,
		LabelChoices: []LabelKey{}, MarkKeys: []MarkKey{}, GuessRecord: h.guessRecord, Items: []ItemShown{}, Sources: b.statuses(),
	}
	for _, l := range h.labels {
		snap.LabelChoices = append(snap.LabelChoices, LabelKey{Key: SortKey(l.Key), CaptureLabelView: l})
	}
	for _, m := range h.marks {
		snap.MarkKeys = append(snap.MarkKeys, MarkKey{Key: SortKey(m.Key), CaptureMarkView: m})
	}
	if h.choices != nil {
		snap.Choices, snap.NoteChoices = []ChoiceKey{}, []NoteChoiceKey{}
	}
	for _, c := range h.choices {
		if bound, ok := ChoiceBindings[c.Choice]; ok {
			snap.Choices = append(snap.Choices, ChoiceKey{Key: bound.Key, ReviewChoice: c})
		}
	}
	for i, e := range noteEntries(h) {
		shown := NoteChoiceKey{Key: strconv.Itoa(i + 1)}
		if e.choice != nil {
			shown.Choice = &e.choice.Choice
		} else {
			shown.Destination = &e.destination.Name
		}
		snap.NoteChoices = append(snap.NoteChoices, shown)
	}
	for _, s := range snap.Sources {
		if s.ReadAt.IsZero() && s.Name == sourceQueue {
			snap.Unread = append(snap.Unread, s.Name)
		}
	}
	items := sorted(b.shown(h), sort)
	rank := map[string]int{}
	for i, it := range items {
		rank[it.Key] = i + 1
	}
	for _, g := range b.grouped(items, grouping, now) {
		for _, r := range g.Rows {
			it, _ := h.item(r.Key)
			marks := append([]string{}, b.cardMarks(it)...)
			snap.Items = append(snap.Items, ItemShown{Group: g.Key, Source: sourceOf(it), Rank: rank[r.Key], Marks: marks, Item: it.ReviewItem})
		}
	}
	return snap
}

// ordered is every row the grouping draws under the sort in force, in order.
func (b *Board) ordered(grouping string) []gotermboard.Row {
	var rows []gotermboard.Row
	for _, g := range b.grouped(sorted(b.shown(b.queue.Value()), sorts[b.sortAt]), grouping, time.Now()) {
		rows = append(rows, g.Rows...)
	}
	return rows
}
