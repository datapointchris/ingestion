package promptproposal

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

// Kind is this build's byte copy of the weekly draft's answer schema and of
// the inputs that its library row declares. The library's
// agent-prompts/ingestion-quality-prompt-draft/ holds the schema, and its
// agent-inventory.json the row's inputs.
var Kind = modelstage.MustKindCopy(answerSchema, declaredInputs)

// The versions that the draft's runs count as one: its prompt before the
// library held it, as prompts/prompt-proposal digested it at 70d131d, and
// render-prompt's version of the kind's template at library 1774607, its first
// library commit.
const (
	EmbeddedVersion = "1-14cff2d5"
	Baseline        = "sha256:d082370b731316f6474c8b947ee23810a234773e3bac64cac7f3b087f3197b96"
)

func init() {
	store.RegisterKindStage(store.StagePromptProposal, store.KindStage{
		Kinds: []store.LibraryKind{{Name: store.KindPromptProposal, Embedded: EmbeddedVersion, Baseline: Baseline}},
		Pick:  func(store.ItemRecords) (string, string) { return store.KindPromptProposal, "" },
	})
}
