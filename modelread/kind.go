package modelread

import (
	_ "embed"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/store"
)

var (
	//go:embed answer.schema.json
	answerSchema []byte
	//go:embed inputs.json
	declaredInputs []byte
)

// Kind is this build's byte copy of the model read's answer schema and of the
// inputs that its library row declares, which every lens's definition shares.
// The library's agent-prompts/ingestion-suggestion-write/ holds the schema,
// and its agent-inventory.json the row's inputs.
var Kind = modelstage.MustKindCopy(answerSchema, declaredInputs)

// Kinds is each lens's kind, with the versions that its answers count as one:
// the lens's prompt before the library held it, as prompts/model-read digested
// it at 70d131d, and render-prompt's version of the lens's definition at
// library 1774607, its first library commit. A model read is due only under a
// lens with a kind here.
var Kinds = []store.LibraryKind{
	lensKind(route.LensFleet, "1-5bace695", "sha256:a587f6d9e7aefdfc123118f1a6dcfa07cfb3914e8ae1b5e62c4392baff45a1d0"),
	lensKind(connectors.SidePersonal, "1-3124e370", "sha256:30ce8a9b14e04303173e2ff8383e7eb413af19e73d907f224fe7cda85b24de34"),
	lensKind("learning", "1-ae62731a", "sha256:dad736b1d8da4ac418bed2a2aa6308f4a1580cc64e42455513ce4764d0e451d5"),
}

func lensKind(lens, embedded, baseline string) store.LibraryKind {
	return store.LibraryKind{Name: store.KindModelReadPrefix + lens, Lens: lens, Embedded: embedded, Baseline: baseline}
}

func init() {
	store.RegisterKindStage(store.StageModelRead, store.KindStage{
		Kinds: Kinds,
		Pick:  func(r store.ItemRecords) (string, string) { return store.KindModelReadPrefix + r.ReadLens(), "" },
	})
}
