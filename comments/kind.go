package comments

import (
	_ "embed"

	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/store"
)

var (
	//go:embed answer.schema.json
	answerSchema []byte
	//go:embed inputs.json
	declaredInputs []byte
)

// Kind is this build's byte copy of the comments read's answer schema and of
// the inputs that its library row declares. The library's
// agent-prompts/ingestion-comments-summarize/ holds the schema, and its
// agent-inventory.json the row's inputs.
var Kind = modelstage.MustKindCopy(answerSchema, declaredInputs)

// The versions that the stage's answers count as one: its prompt before the
// library held it, as prompts/comments digested it at 70d131d, and
// render-prompt's version of the kind's template at library 1774607, its first
// library commit.
const (
	EmbeddedVersion = "1-2ca9f7ab"
	Baseline        = "sha256:34ba19ba321c3adb73776bc4be7e8f7d64dca9752664bc1cf0536ab973c07d44"
)

func init() {
	store.RegisterKindStage(store.StageComments, store.KindStage{
		Kinds: []store.LibraryKind{{Name: store.KindComments, Embedded: EmbeddedVersion, Baseline: Baseline}},
		Pick:  func(store.ItemRecords) (string, string) { return store.KindComments, "" },
	})
}
