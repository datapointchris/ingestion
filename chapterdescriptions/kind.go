package chapterdescriptions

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

// Kind is this build's byte copy of the chapter descriptions' answer schema
// and of the inputs that its library row declares. The library's
// agent-prompts/ingestion-chapters-describe/ holds the schema, and its
// agent-inventory.json the row's inputs.
var Kind = modelstage.MustKindCopy(answerSchema, declaredInputs)

// The versions that the stage's answers count as one: its prompt before the
// library held it, as prompts/chapter-descriptions digested it at 70d131d, and
// render-prompt's version of the kind's template at library 1774607, its first
// library commit.
const (
	EmbeddedVersion = "2-8247c196"
	Baseline        = "sha256:094b33c0bee8e16c545a38ab5269034c9f42825c08dd07c829cccda5389e2a0b"
)

func init() {
	store.RegisterKindStage(store.StageChapterDescriptions, store.KindStage{
		Kinds: []store.LibraryKind{{Name: store.KindChapterDescriptions, Embedded: EmbeddedVersion, Baseline: Baseline}},
		Pick:  func(store.ItemRecords) (string, string) { return store.KindChapterDescriptions, "" },
	})
}
