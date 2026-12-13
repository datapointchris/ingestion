package contents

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

// Kind is this build's byte copy of the contents read's answer schema and of
// the inputs that its library row declares. The library's
// agent-prompts/ingestion-contents-pages-read/ holds the schema, and its
// agent-inventory.json the row's inputs.
var Kind = modelstage.MustKindCopy(answerSchema, declaredInputs)

// The versions that the stage's answers count as one: its prompt before the
// library held it, as prompts/contents digested it at 70d131d, and
// render-prompt's version of the kind's template at library 1774607, its first
// library commit.
const (
	EmbeddedVersion = "1-fac3b385"
	Baseline        = "sha256:5c61be8247526623163682671fc20a6961de4d6e3b5537024f8b914605d4481d"
)

func init() {
	store.RegisterKindStage(store.StageContents, store.KindStage{
		Kinds: []store.LibraryKind{{Name: store.KindContents, Embedded: EmbeddedVersion, Baseline: Baseline}},
		Pick:  func(store.ItemRecords) (string, string) { return store.KindContents, "" },
	})
}
