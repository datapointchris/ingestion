package qualitygate

import (
	_ "embed"
	"slices"

	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/store"
)

var (
	//go:embed answer.schema.json
	answerSchema []byte
	//go:embed inputs.json
	declaredInputs []byte
)

// Kind is this build's byte copy of the quality judge's answer schema and of
// the inputs that its library row declares. The library's
// agent-prompts/ingestion-quality-judge/ holds the schema, and its
// agent-inventory.json the row's inputs.
var Kind = modelstage.MustKindCopy(answerSchema, declaredInputs)

// Categories names each critique definition that the judge's answer may pick,
// as its schema's category enum lists them. The library's suite holds that
// enum to the critique definitions' directories.
var Categories = Kind.Enum("category")

// The categories that CategoryOf falls back to.
const (
	CategoryMinimal       = "minimal"
	CategoryInformational = "informational"
	// MinimalBelow is the quality below which an item is read as minimal,
	// whatever category the judge picked.
	MinimalBelow = 2
)

// The bases of CategoryOf's pick, which the kept critique records beside its
// category, so a fallback reads apart from the judge's choice.
const (
	// BasisJudge is a category that the gate's newest answer named.
	BasisJudge = "judge"
	// BasisLowQuality is minimal, for a quality below MinimalBelow.
	BasisLowQuality = "low-quality"
	// BasisNoneNamed is informational, for an item whose gate answer names no
	// category that the schema lists, or that holds no gate answer.
	BasisNoneNamed = "none-named"
)

// The versions that the quality judge's answers count as one: the gate's
// prompt before the library held it, as prompts/quality digested it at
// bde2d2e, and render-prompt's version of the judge's template at library
// 09c93bc, its first library commit.
const (
	EmbeddedVersion = "1-f9859abf"
	JudgeBaseline   = "sha256:4b654e8e6141f8e6aef3f2e2426a143b7eaf6e7b00b0934cc3abfe671de835b1"
)

// CategoryOf is the critique definition that reads an item, from the gate's
// newest done answer, and the basis of the pick. A quality below MinimalBelow
// gives minimal. An item with no gate answer, or whose answer names no
// category that the schema lists, gives informational.
func CategoryOf(r store.ItemRecords) (category, basis string) {
	newest := store.NewestDone(r.Outputs, store.StageQuality)
	if newest == nil {
		return CategoryInformational, BasisNoneNamed
	}
	a, err := DecodeAnswer(newest.Answer)
	switch {
	case err != nil:
		return CategoryInformational, BasisNoneNamed
	case a.Quality < MinimalBelow:
		return CategoryMinimal, BasisLowQuality
	case slices.Contains(Categories, a.Category):
		return a.Category, BasisJudge
	}
	return CategoryInformational, BasisNoneNamed
}

func init() {
	judge := store.KindStage{
		Kinds: []store.LibraryKind{{Name: store.KindQualityJudge, Embedded: EmbeddedVersion, Baseline: JudgeBaseline}},
		Pick:  func(store.ItemRecords) (string, string) { return store.KindQualityJudge, "" },
	}
	store.RegisterKindStage(store.StageQuality, judge)
	store.RegisterKindStage(store.StageQualityArm, judge)
}
