package review

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/datapointchris/gotermboard"
	"github.com/datapointchris/gotermboard/markdown"
	"github.com/datapointchris/gotermboard/terminalcontrol"

	"github.com/datapointchris/ingestion/comments"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/ypl"
)

// document is the item's reading pane as markdown: its title, URL and where it came from, each
// passage that the scan judge holds it for, the critique, what the comments say, the note's draft where one was drafted, the scan's findings,
// then the parse's text, each unit opened by its number and drawn as its extractor labels it. A
// video's or a recording's transcript shows only once t opens it. Every value that an item
// carries is drawn literally, so markdown in a stranger's text reads as typed. A code block of a
// web page is held whole in a fence that it cannot close, and the critique's sections draw as
// markdown.
func (b *Board) document(key string) string {
	it, ok := b.queue.Value().item(key)
	if !ok {
		return ""
	}
	var d strings.Builder
	fmt.Fprintf(&d, "# %s\n\n", literalLine(orDash(it.Title)))
	if it.URL != nil {
		fmt.Fprintf(&d, "%s\n\n", literalLine(*it.URL))
	}
	fmt.Fprintf(&d, "- **key** %s\n", literalLine(it.Key))
	fmt.Fprintf(&d, "- **zone** %s\n", zoneWords(it.Zone))
	fmt.Fprintf(&d, "- **waits** as %s, since %s\n", literalLine(it.Reason), waitedSince(it))
	for _, s := range it.Sightings {
		fmt.Fprintf(&d, "- **from** %s\n", literalLine(sightingWords(s)))
	}
	d.WriteString(cardSection(it))
	d.WriteString(b.sortSection(b.queue.Value(), it))
	d.WriteString(heldSection(it))
	d.WriteString(critiqueSection(it))
	d.WriteString(commentsSection(it))
	d.WriteString(draftSection(it))
	d.WriteString(b.parseSections(it))
	return d.String()
}

// cardSection is what a person decides from at a glance: the channel, the length, when it was
// made at its source, the views, likes and comments and the likes per view, and why a gate or a
// rule would have decided it without a person.
func cardSection(it item) string {
	rows := []string{"- **channel** " + literalLine(cmp.Or(channelOf(it), "none named"))}
	if it.LengthS != nil {
		rows = append(rows, "- **length** "+length(*it.LengthS))
	}
	if it.SourceTS != nil {
		at := made(it)
		rows = append(rows, "- **made** "+literalLine(at.Local().Format("2006-01-02"))+", "+gotermboard.Ago(time.Since(at))+" ago")
	}
	for _, m := range []struct {
		n    *int64
		word string
	}{{it.Views, "views"}, {it.Likes, "likes"}, {it.CommentCount, "comments"}} {
		if m.n != nil {
			rows = append(rows, fmt.Sprintf("- **%s** %d", m.word, *m.n))
		}
	}
	if ratio, ok := likesPerView(it); ok {
		rows = append(rows, "- **likes per view** "+literalLine(percent(ratio)))
	}
	if it.Reason == route.CauseGateWouldDrop {
		rows = append(rows, "- **"+literalLine(route.CauseGateWouldDrop)+"** the gate would drop it, and its family has not earned hiding the drop")
	}
	if r := it.Rule; it.Reason == route.CauseRuleWouldHide && r != nil {
		would := "drop it"
		if r.Destination != nil {
			would = "place it on " + literalLine(*r.Destination)
		}
		rows = append(rows, "- **"+literalLine(route.CauseRuleWouldHide)+"** routing rule "+literalLine(r.Name)+" would "+would+
			" without you, and its review share drew it")
	}
	if it.Comments != nil {
		rows = append(rows, "- **comments read** "+literalLine(commentsWords(it.Comments)))
	}
	return "\n## The card\n\n" + strings.Join(rows, "\n") + "\n"
}

// heldSection is each passage that the scan judge found aimed at the item's reader, where it
// waits as aimed-at-reader: the rule that flagged it, the passage with its span marked, and the
// judge's reason. A stranger wrote each passage, so every field is drawn literally.
func heldSection(it item) string {
	if len(it.HeldPassages) == 0 {
		return ""
	}
	var d strings.Builder
	d.WriteString("\n## Passages aimed at its reader\n\nThe scan judge holds the item, because text in it addresses a machine that reads it.\n")
	for _, p := range it.HeldPassages {
		fmt.Fprintf(&d, "\n- **%s** %s\n- **why** %s\n", literalLine(p.Rule), literalLine(p.Passage), literalLine(p.Reason))
	}
	return d.String()
}

// critiqueSection is the critique: its recommendation and score, its category, its reason and
// tags, then each of its category's sections under its heading. Each section's text draws as the
// markdown that its prompt asks for, with its headings nested under the section's. The critique
// reads only text that the scan judge cleared, and the board shows a link's destination beside
// its label. Every other field is drawn literally. Until it lands, the section says how it stands.
func critiqueSection(it item) string {
	switch {
	case it.critiqueFault != "":
		return "\n## The critique\n\nThe critique the store keeps could not be read: " + literalLine(it.critiqueFault) + "\n"
	case it.critique == nil:
		return "\n## The critique\n\n" + literalLine(critiqueWords(it.Critique)) + "\n"
	}
	c := it.critique
	var d strings.Builder
	fmt.Fprintf(&d, "\n## The critique: %s, %d of 10\n\n", literalLine(c.Recommendation), c.Score)
	if c.Read != nil {
		fmt.Fprintf(&d, "A model critiqued the first %d of the item's %d characters, as %s.\n\n", c.Read.Shown, c.Read.Total, literalLine(c.Category))
	} else {
		fmt.Fprintf(&d, "A model critiqued the item read whole, as %s.\n\n", literalLine(c.Category))
	}
	fmt.Fprintf(&d, "- **reason** %s\n", literalLine(c.Reason))
	fmt.Fprintf(&d, "- **tags** %s\n", literalLine(strings.Join(c.Tags, ", ")))
	for _, s := range c.Sections {
		fmt.Fprintf(&d, "\n### %s\n\n%s\n", literalLine(s.Heading), critiqueText(s.Text))
	}
	return d.String()
}

// critiqueText is a critique section's markdown with every terminal control taken out and its
// headings nested below the section's own.
func critiqueText(text string) string {
	text = strings.TrimSpace(terminalcontrol.Strip(text))
	if text == "" {
		return "(empty)"
	}
	return markdown.NestHeadings(text, 4)
}

// commentsSection is what a model read in the item's top comments, once the read is done. A model
// wrote it over strangers' comments, so every field is drawn literally.
func commentsSection(it item) string {
	c := it.Comments
	if c == nil || c.State != server.CommentsDone {
		return ""
	}
	a, err := comments.DecodeAnswer(c.Answer)
	if err != nil {
		return "\n## What the comments say\n\nThe answer the store keeps could not be read: " + literalLine(err.Error()) + "\n"
	}
	rows := []string{"- **tone** " + literalLine(a.Tone), "- **summary** " + literalLine(a.Summary)}
	for _, p := range a.Praise {
		rows = append(rows, "- **praise** "+literalLine(p))
	}
	for _, p := range a.Criticism {
		rows = append(rows, "- **criticism** "+literalLine(p))
	}
	return "\n## What the comments say\n\nA model read this from the video's top comments, which strangers wrote.\n\n" + strings.Join(rows, "\n") + "\n"
}

// zoneWords says who wrote the item's content.
func zoneWords(zone store.Zone) string {
	if zone == store.Outside {
		return "outside, written by a stranger"
	}
	return string(zone) + ", the owner's own words"
}

// waitedSince is when the item began to wait, in this machine's zone, and how long ago that was.
func waitedSince(it item) string {
	at := since(it)
	return literalLine(at.Local().Format("2006-01-02 15:04 MST")) + ", " + gotermboard.Ago(time.Since(at)) + " ago"
}

// sightingWords is a connector and what its sighting carries: each field, each metric and each tag.
func sightingWords(s server.ReviewSighting) string {
	parts := []string{s.Connector}
	for _, name := range sortedKeys(s.Fields) {
		parts = append(parts, name+" "+s.Fields[name])
	}
	for _, name := range slices.Sorted(maps.Keys(s.Metrics)) {
		parts = append(parts, name+" "+strconv.FormatInt(s.Metrics[name], 10))
	}
	if len(s.Tags) > 0 {
		parts = append(parts, "tags "+strings.Join(s.Tags, ", "))
	}
	return strings.Join(parts, " · ")
}

// draftSection is the note's draft as a list: its summary, how it bears on the owner's work, its
// idea, why the item was likely saved and its questions. A model drafted it from the item, so
// every field is drawn literally. It is empty where no draft was made.
func draftSection(it item) string {
	switch {
	case it.draftFault != "":
		return "\n## The note's draft\n\nThe draft the store keeps could not be read: " + literalLine(it.draftFault) + "\n"
	case it.draft == nil:
		return ""
	}
	a := it.draft
	rows := []string{
		"- **summary** " + literalLine(a.Summary),
		"- **relation** " + literalLine(a.Relation),
		"- **idea** " + literalLine(a.Idea),
		"- **why saved** " + literalLine(a.WhySaved),
	}
	for _, q := range a.Questions {
		rows = append(rows, "- **question** "+literalLine(q))
	}
	return "\n## The note's draft\n\nA model drafted this from the item's opening. Placing the item with no note takes it.\n\n" +
		strings.Join(rows, "\n") + "\n"
}

// parseSections are the scan's findings and the parse's text, or what the read of the parse says
// while it has not landed. A transcript waits behind t, so the critique leads its card.
func (b *Board) parseSections(it item) string {
	p, read := b.parses.Value()[it.Key]
	switch {
	case !read && b.parses.Status().Fault != "":
		return "\n## Text\n\n" + literalLine(b.parses.Status().Fault) + ". Moving to the row again, or R, reads it again.\n"
	case !read:
		return "\n## Text\n\nReading the parse.\n"
	case !p.found:
		return "\n## Text\n\nThe item holds no usable parse.\n"
	case transcribed(it) && !b.transcripts[it.Key]:
		return p.findings + "\n## Text\n\nThe transcript is hidden. " + KeyTranscript + " shows it.\n"
	}
	return p.findings + p.text
}

// transcribed says whether the item's text is a transcript, a video's or a recording's.
func transcribed(it item) bool {
	return it.MediaType == ypl.MediaTypeVideo || slices.Contains(store.MemoMediaTypes, it.MediaType)
}

// parseText is the scan's findings and the parse's text as markdown, each a section of its own.
func parseText(p server.ParseAnswer) (findings, text string) {
	findings = "\n## The scan's findings\n\n" + findingsSection(p)
	if len(p.Units) == 0 {
		return findings, "\n## Text\n\n" + literalBlock(p.Text) + "\n"
	}
	return findings, "\n## Text\n\n" + unitsText(p) + "\n"
}

// findingsSection lists each finding of the newest scan over the parse, with the unit it sits in
// and the text it matched. The unit is named by the marker that opens it in the text.
func findingsSection(p server.ParseAnswer) string {
	if p.RulesVersion == nil {
		return "No scan has read this parse.\n"
	}
	if len(p.Findings) == 0 {
		return "None, under rules " + literalLine(*p.RulesVersion) + ".\n"
	}
	var d strings.Builder
	for _, f := range p.Findings {
		where := ""
		if f.Unit != nil {
			where = " in unit " + unitMarker(*f.Unit)
		}
		fmt.Fprintf(&d, "- **%s** %s%s: %s\n", literalLine(f.Rule), literalLine(f.Severity), where, literalLine(f.Span))
	}
	return d.String()
}

// unitMarker is unit n's number as a code span. No stranger's text draws one, because every
// backtick in it is escaped, so a reader finds unit n by its marker alone.
func unitMarker(n int) string { return "`" + strconv.Itoa(n) + "`" }

// unitsText is the parse's units as markdown, each opened by its marker and drawn as its producer
// declares its labels. A heading under Text sits at level 3 and its own headings below it. A list
// item or table row joins the one before it.
func unitsText(p server.ParseAnswer) string {
	meaning := extract.LabelMeaningOf(p.Extractor)
	var d strings.Builder
	previous := ""
	for _, u := range p.Units {
		block, kind := unitBlock(meaning, u)
		switch {
		case d.Len() == 0:
		case kind != previous:
			d.WriteString("\n\n")
		case kind == extract.BlockListItem:
			d.WriteString("\n")
		case kind == extract.BlockTableRow:
			d.WriteString("  \n")
		default:
			d.WriteString("\n\n")
		}
		d.WriteString(block)
		previous = kind
	}
	return markdown.NestHeadings(d.String(), 3)
}

// unitBlock is u as markdown, and the kind of block it drew. A title opens a heading of its own,
// labeled or not, and a span opens the unit's text, so a transcript reads on. Its text is drawn
// literally, except a code block's, which a fence holds.
func unitBlock(meaning extract.LabelMeaning, u store.Unit) (string, string) {
	marker := unitMarker(u.N)
	label := ""
	if u.Label != nil {
		label = literalLine(*u.Label)
	}
	switch meaning {
	case extract.LabelIsTitle:
		if label != "" {
			marker += " · " + label
		}
		return "# " + marker + "\n\n" + literalBlock(u.Text), extract.BlockHeading
	case extract.LabelIsSpan:
		if label != "" {
			marker += " *" + label + "*"
		}
		return marker + " " + literalBlock(u.Text), extract.BlockParagraph
	}
	block, ok := extract.ReadArticleLabel(u.Label)
	if !ok {
		block.Kind = extract.BlockParagraph
	}
	switch block.Kind {
	case extract.BlockHeading:
		return strings.Repeat("#", block.Level) + " " + marker + " " + literalLine(u.Text), block.Kind
	case extract.BlockListItem:
		return "- " + marker + " " + indentedAfterFirst(literalBlock(u.Text), "  "), block.Kind
	case extract.BlockTableRow:
		return marker + " " + literalLine(u.Text), block.Kind
	case extract.BlockQuote:
		return quoted(marker + " " + literalBlock(u.Text)), block.Kind
	case extract.BlockCode:
		return marker + "\n\n" + markdown.Fence(cmp.Or(block.Language, extract.BlockCode), u.Text), block.Kind
	}
	return marker + " " + literalBlock(u.Text), block.Kind
}

// indentedAfterFirst is text with indent before each line after its first that holds anything,
// so a list item's later lines stay in the item.
func indentedAfterFirst(text, indent string) string {
	lines := strings.Split(text, "\n")
	for i := 1; i < len(lines); i++ {
		if lines[i] != "" {
			lines[i] = indent + lines[i]
		}
	}
	return strings.Join(lines, "\n")
}

// quoted is text as a block quote, each line behind its bar.
func quoted(text string) string {
	return "> " + strings.ReplaceAll(text, "\n", "\n> ")
}

// literalLine is text as one line of markdown that reads as typed: every terminal control taken
// out, its line breaks made spaces, and every ASCII punctuation mark escaped, so no emphasis,
// link, heading, list, table, HTML or entity forms from it.
func literalLine(text string) string {
	return escapePunctuation(strings.Join(strings.Fields(terminalcontrol.Strip(text)), " "))
}

// literalBlock is text as markdown paragraphs that read as typed. A blank line ends a paragraph,
// and every other line break is kept as a hard break of two trailing spaces. A backslash break
// would follow a line's own escaped closing backslash, and goldmark then draws both and joins the
// lines. A line's leading spaces become no-break spaces, so an indented line keeps its indent
// rather than opening a code block.
func literalBlock(text string) string {
	var paragraphs []string
	var lines []string
	flush := func() {
		if len(lines) > 0 {
			paragraphs = append(paragraphs, strings.Join(lines, "  \n"))
			lines = nil
		}
	}
	for _, line := range strings.Split(terminalcontrol.Strip(text), "\n") {
		line = strings.TrimRight(line, " \t\r")
		if strings.TrimSpace(line) == "" {
			flush()
			continue
		}
		body := strings.TrimLeft(line, " \t")
		indent := strings.ReplaceAll(line[:len(line)-len(body)], "\t", "    ")
		lines = append(lines, strings.Repeat(" ", len(indent))+escapePunctuation(body))
	}
	flush()
	if len(paragraphs) == 0 {
		return "(empty)"
	}
	return strings.Join(paragraphs, "\n\n")
}

// escapePunctuation puts a backslash before each ASCII punctuation mark, which CommonMark reads
// as that mark and nothing more.
func escapePunctuation(text string) string {
	var b strings.Builder
	b.Grow(len(text))
	for _, r := range text {
		if r < 0x80 && strings.ContainsRune("!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~", r) {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}
