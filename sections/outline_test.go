package sections

import (
	"strconv"
	"strings"
	"testing"

	"github.com/datapointchris/ingestion/store"
)

// A book with no page labels takes its printed pages from the numbers that
// stand alone at its pages' foot. A short book with no usable outline is one
// section over the whole file, and a long one has none.
func TestAnUnlabeledBookPrintsByItsOffsetAndAnOutlinelessOneByItsLength(t *testing.T) {
	page := func(n int) *int { return &n }
	units := func(pages int) []store.Unit {
		out := make([]store.Unit, pages)
		for i := range out {
			out[i] = store.Unit{N: i + 1, Text: "Running head\nbody text"}
			if i+1 > 4 {
				out[i].Text += "\n" + strconv.Itoa(i+1-4)
			}
		}
		return out
	}
	outlined := Profile{Pages: 60, Outline: []OutlineEntry{
		{Level: 1, Title: "1. Start", Page: page(5)},
		{Level: 1, Title: "2. Middle", Page: page(20)},
		{Level: 1, Title: "3. Late", Page: page(35)},
		{Level: 1, Title: "4. End", Page: page(50)},
	}}
	got := Outline(outlined, units(60), "", "v")
	if len(got) != 4 {
		t.Fatalf("the outline made %d sections, want 4", len(got))
	}
	for i, want := range [][2]string{{"1", "15"}, {"16", "30"}, {"31", "45"}, {"46", "56"}} {
		s := got[i]
		if s.Kind != store.SectionChapter || s.PrintedPageStart == nil || *s.PrintedPageStart != want[0] || *s.PrintedPageEnd != want[1] {
			t.Errorf("section %d is a %s printed %v-%v, want a chapter printed %s-%s", i+1, s.Kind, s.PrintedPageStart, s.PrintedPageEnd, want[0], want[1])
		}
	}

	short := Profile{Pages: 40, Outline: outlined.Outline[:2]}
	if got := Outline(short, units(40), "", "v"); len(got) != 1 || got[0].StartPlacedBy != PlacedByWholeFile || got[0].PDFPageEnd != 40 {
		t.Errorf("a 40-page book with two outline entries made %+v, want one section over the whole file", got)
	}
	if got := Outline(Profile{Pages: WholeFilePages}, units(WholeFilePages), "", "v"); got != nil {
		t.Errorf("a %d-page book with no outline made %+v, want none", WholeFilePages, got)
	}
}

// A book in parts keeps the Introduction and Conclusion beside its parts as
// chapters, and a chapter whose title opens on a matter word stays a chapter.
// An entry on PDF page 1 that names the book, as its file's name spells it,
// is front matter. A title that its PDF pads with NULs is read and kept
// without them.
func TestAnEntryBesideTheBooksPartsIsAChapterAndSoIsOneTitledLikeMatter(t *testing.T) {
	page := func(n int) *int { return &n }
	book := Profile{Pages: 300, Outline: []OutlineEntry{
		{Level: 1, Title: "Practical Widgets, Second Edition", Page: page(1)},
		{Level: 1, Title: "Preface\x00\x00\x00", Page: page(5)},
		{Level: 1, Title: "Introduction", Page: page(10)},
		{Level: 1, Title: "Part I", Page: page(20)},
		{Level: 2, Title: "1. References and Pointers", Page: page(21)},
		{Level: 1, Title: "Part II", Page: page(100)},
		{Level: 2, Title: "2. Index Structures", Page: page(101)},
		{Level: 1, Title: "Part III", Page: page(200)},
		{Level: 2, Title: "3. Notes on Style", Page: page(201)},
		{Level: 1, Title: "Conclusion\x00\x00\x00", Page: page(280)},
		{Level: 1, Title: "Index of Notation", Page: page(290)},
	}}
	var kinds []string
	sections := Outline(book, nil, "practicalwidgets", "v")
	for _, s := range sections {
		kinds = append(kinds, s.Kind)
	}
	if got, want := strings.Join(kinds, " "), "front-matter front-matter chapter part chapter part chapter part chapter chapter back-matter"; got != want {
		t.Errorf("the book's sections are %s, want %s", got, want)
	}
	if got := deref(sections[9].Title); got != "Conclusion" {
		t.Errorf("the conclusion's title is %q, want it without its NULs", got)
	}
}

// What a Preface or an Index holds is matter, and what a chapter holds is its
// sections, so a Chapter 1 before Part I is a chapter and its sections are not.
// An entry placed last that opens on the book's first page is front matter. A
// flat outline that lists 1.1 beside 1. nests it, so 1. spans its sections.
func TestNoChapterSitsInsideMatterOrInsideAnotherChapter(t *testing.T) {
	page := func(n int) *int { return &n }
	kinds := func(sections []store.Section) string {
		var out []string
		for _, s := range sections {
			out = append(out, s.Kind)
		}
		return strings.Join(out, " ")
	}
	parted := Profile{Pages: 300, Outline: []OutlineEntry{
		{Level: 1, Title: "Preface", Page: page(5)},
		{Level: 2, Title: "How to Contact Us", Page: page(6)},
		{Level: 1, Title: "Chapter 1. Why Widgets", Page: page(10)},
		{Level: 2, Title: "Widgets Today", Page: page(11)},
		{Level: 1, Title: "Part I", Page: page(20)},
		{Level: 2, Title: "2. Gears", Page: page(21)},
		{Level: 1, Title: "Part II", Page: page(100)},
		{Level: 2, Title: "3. Springs", Page: page(101)},
		{Level: 1, Title: "Part III", Page: page(200)},
		{Level: 2, Title: "4. Levers", Page: page(201)},
		{Level: 1, Title: "Index", Page: page(290)},
		{Level: 2, Title: "A", Page: page(290)},
		{Level: 1, Title: "www.example.com", Page: page(1)},
	}}
	want := "front-matter front-matter chapter section part chapter part chapter part chapter back-matter back-matter front-matter"
	if got := kinds(Outline(parted, nil, "", "v")); got != want {
		t.Errorf("the parted book's sections are %s, want %s", got, want)
	}

	flat := Profile{Pages: 100, Outline: []OutlineEntry{
		{Level: 1, Title: "1. Basics", Page: page(5)},
		{Level: 1, Title: "1.1 Terms", Page: page(6)},
		{Level: 1, Title: "1.2 Tools", Page: page(8)},
		{Level: 1, Title: "2. Practice", Page: page(30)},
		{Level: 1, Title: "2.1 Drills", Page: page(31)},
		{Level: 1, Title: "3. Mastery", Page: page(60)},
	}}
	sections := Outline(flat, nil, "", "v")
	if got, want := kinds(sections), "chapter section section chapter section chapter"; got != want {
		t.Errorf("the flat book's sections are %s, want %s", got, want)
	}
	if got := sections[0].PDFPageEnd; got != 29 {
		t.Errorf("1. Basics ends on page %d, want 29, where 2. Practice begins", got)
	}
}
