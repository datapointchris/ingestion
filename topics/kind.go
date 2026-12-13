package topics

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

// Kind is this build's byte copy of the memo split's answer schema and of the
// inputs that its library row declares. The library's
// agent-prompts/ingestion-memo-split/ holds the schema, and its
// agent-inventory.json the row's inputs.
var Kind = modelstage.MustKindCopy(answerSchema, declaredInputs)

// The versions that the stage's answers count as one: its prompt before the
// library held it, as prompts/topics digested it at 70d131d, and
// render-prompt's version of the kind's template at library 1774607, its first
// library commit.
const (
	EmbeddedVersion = "1-ad31839f"
	Baseline        = "sha256:609b441c13e86668c0ecc9efda282fcd240a10e2ad32f9903b7ef0d05798861f"
)

func init() {
	store.RegisterKindStage(store.StageTopics, store.KindStage{
		Kinds: []store.LibraryKind{{Name: store.KindTopics, Embedded: EmbeddedVersion, Baseline: Baseline}},
		Pick:  func(store.ItemRecords) (string, string) { return store.KindTopics, "" },
	})
}
