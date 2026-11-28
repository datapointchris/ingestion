package extract

// LabelMeaning is what a parse's unit labels hold. A reader of any parse, such
// as the review card, asks LabelMeaningOf rather than naming producers.
type LabelMeaning int

const (
	// LabelIsTitle titles its unit, such as a PDF page's printed label, a
	// comment's author or a video's chapter. It is every producer's default.
	LabelIsTitle LabelMeaning = iota
	// LabelIsSpan is the stretch of audio that the unit holds, as SpanLabel
	// writes it.
	LabelIsSpan
	// LabelIsKind is the kind of block that the unit is, as ReadArticleLabel
	// reads it.
	LabelIsKind
)

// producerLabelMeanings holds the label meaning that each producer of parses
// that is no extractor registered.
var producerLabelMeanings = map[string]LabelMeaning{}

// RegisterLabelMeaning declares what the labels of producer's parses hold,
// from the init of a producer that is no extractor, such as a stage that
// writes another parse's units again.
func RegisterLabelMeaning(producer string, meaning LabelMeaning) {
	producerLabelMeanings[producer] = meaning
}

// LabelMeaningOf is what the labels of a parse by producer hold: an
// extractor's LabelMeaning, a meaning that a producer registered, or a title.
func LabelMeaningOf(producer string) LabelMeaning {
	if e, ok := Named(producer); ok {
		return e.LabelMeaning
	}
	return producerLabelMeanings[producer]
}
