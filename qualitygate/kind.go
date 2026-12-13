package qualitygate

import (
	_ "embed"
	"slices"

	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/server"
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

// CategoryOf is the critique definition that reads an item, from the gate's
// newest done answer. A quality below MinimalBelow gives minimal. An item with
// no gate answer, or whose answer names no category that the schema lists,
// gives informational. An answer written before the judge picked a category
// is such an answer.
func CategoryOf(r store.ItemRecords) string {
	newest := store.NewestDone(r.Outputs, store.StageQuality)
	if newest == nil {
		return CategoryInformational
	}
	a, err := DecodeAnswer(newest.Answer)
	switch {
	case err != nil:
		return CategoryInformational
	case a.Quality < MinimalBelow:
		return CategoryMinimal
	case slices.Contains(Categories, a.Category):
		return a.Category
	}
	return CategoryInformational
}

func init() {
	judge := func(store.ItemRecords) string { return store.KindQualityJudge }
	server.RegisterKind(store.StageQuality, judge)
	server.RegisterKind(store.StageQualityArm, judge)
}
