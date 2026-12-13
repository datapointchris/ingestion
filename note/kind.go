package note

import (
	_ "embed"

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

// Kind is this build's byte copy of the note's draft's answer schema and of
// the inputs that its library row declares, which every lens's definition
// shares. The library's agent-prompts/ingestion-note-draft/ holds the schema,
// and its agent-inventory.json the row's inputs.
var Kind = modelstage.MustKindCopy(answerSchema, declaredInputs)

// Each lens's kind, with the versions that its answers count as one: the lens's
// prompt before the library held it, as prompts/note digested it at 70d131d,
// and render-prompt's version of the lens's definition at library 1774607, its
// first library commit. A lens with no kind here takes no draft.
var Kinds = []store.LibraryKind{{
	Name: store.KindNotePrefix + route.LensFleet, Lens: route.LensFleet, Embedded: "1-9a8aa5e8",
	Baseline: "sha256:8daa27c0274bfd76cfe18cccbbc14a4a12a41e0766179c8d79e7ac377b26ab9c",
}}

func init() {
	store.RegisterKindStage(store.StageNote, store.KindStage{
		Kinds: Kinds,
		Pick:  func(r store.ItemRecords) (string, string) { return store.KindNotePrefix + r.ReadLens(), "" },
	})
}
