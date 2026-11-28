package extract

import (
	"regexp"
	"strconv"
	"strings"
)

// TrafilaturaVersion is the trafilatura that release/python-requirements.txt
// pins, and that the worker image installs for article-trafilatura.
const TrafilaturaVersion = "2.4.0"

// MediaTypeHTML is a web page's media type, as a feed's entry lands one.
const MediaTypeHTML = "text/html"

// ArticleTrafilatura reads a web page's main text with trafilatura, one unit
// per block of trafilatura's XML in the page's order: each heading,
// paragraph, list item, table row, quote and code block, labeled with its
// kind as ReadArticleLabel reads it. A code block stays whole. It keeps the
// page's tables and leaves out its comment section. It runs in no slot group,
// so a page never waits behind a book or a memo.
//
// Its version names trafilatura's and TrafilaturaPins, so a parse by other
// libraries writes beside the old one. A change to the program's own reading
// raises the leading number. It fetches the page of an item that landed no
// bytes, as a pushed link does.
var ArticleTrafilatura = func() Extractor {
	e := Program("article-trafilatura", "2+trafilatura-"+TrafilaturaVersion+"-"+TrafilaturaPins, MediaTypeHTML, ProgramDir+"/article-trafilatura")
	e.FetchesPage = true
	return e
}()

// TrafilaturaPins is the first 12 hex digits of the SHA-256 of the pin of each
// library in trafilaturaLibraries' closure in release/python-requirements.txt,
// in the lock's order, one a line. Each shapes the text that trafilatura
// finds, and a test fails until this equals them.
const TrafilaturaPins = "f242083fb35b"

// trafilaturaLibraries are the libraries that article-trafilatura imports.
var trafilaturaLibraries = []string{"trafilatura"}

// The kinds of block that ArticleTrafilatura labels its units with.
const (
	BlockHeading   = "heading"
	BlockParagraph = "paragraph"
	BlockListItem  = "list item"
	BlockTableRow  = "table row"
	BlockQuote     = "quote"
	BlockCode      = "code"
)

// ArticleBlock is what an ArticleTrafilatura unit's label says of its block.
type ArticleBlock struct {
	Kind string
	// Level is a heading's, 1 to 6.
	Level int
	// Language is the language that the page names for a code block, and
	// empty where it names none.
	Language string
}

// codeLanguage is a language as the program writes one, and as a fence's
// info string reads it.
var codeLanguage = regexp.MustCompile(`^[a-z0-9][a-z0-9+#._-]{0,31}$`)

// ReadArticleLabel reads label as ArticleTrafilatura writes it: a kind, a
// heading's kind and level, as "heading 2", or a code block's kind and
// language, as "code python". It is false for any other label, such as the
// null of a parse at an older version.
func ReadArticleLabel(label *string) (ArticleBlock, bool) {
	if label == nil {
		return ArticleBlock{}, false
	}
	switch kind, detail, _ := strings.Cut(*label, " "); {
	case *label == BlockParagraph || *label == BlockListItem || *label == BlockTableRow || *label == BlockQuote || *label == BlockCode:
		return ArticleBlock{Kind: *label}, true
	case kind == BlockHeading:
		if level, err := strconv.Atoi(detail); err == nil && level >= 1 && level <= 6 {
			return ArticleBlock{Kind: BlockHeading, Level: level}, true
		}
	case kind == BlockCode && codeLanguage.MatchString(detail):
		return ArticleBlock{Kind: BlockCode, Language: detail}, true
	}
	return ArticleBlock{}, false
}
