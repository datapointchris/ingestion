package scanjudge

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

// Kind is this build's byte copy of the scan judge's answer schema and of the
// inputs that its library row declares. The library's
// agent-prompts/ingestion-scan-findings-judge/ holds the schema, and its
// agent-inventory.json the row's inputs.
var Kind = modelstage.MustKindCopy(answerSchema, declaredInputs)

// The versions that the judge's answers count as one, before the rules that
// each output's version adds: its prompt before the library held it, as
// prompts/scan-judge digested it at 70d131d, and render-prompt's version of the
// kind's template at library 1774607, its first library commit.
const (
	EmbeddedVersion = "1-0dc67655"
	Baseline        = "sha256:898915a35d29f6eedfc1faa4e08a7d3b8e8adb198ce9114291beb748f9da991b"
)

func init() {
	store.RegisterKindStage(store.StageScanJudge, store.KindStage{
		Kinds: []store.LibraryKind{{Name: store.KindScanJudge, Embedded: EmbeddedVersion, Baseline: Baseline}},
		Pick:  func(store.ItemRecords) (string, string) { return store.KindScanJudge, "" },
	})
}
