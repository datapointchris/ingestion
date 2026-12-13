package modelstage_test

import (
	"bytes"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/datapointchris/ingestion/chapterdescriptions"
	"github.com/datapointchris/ingestion/comments"
	"github.com/datapointchris/ingestion/contents"
	"github.com/datapointchris/ingestion/critique"
	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/modelread"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/note"
	"github.com/datapointchris/ingestion/promptproposal"
	"github.com/datapointchris/ingestion/qualitygate"
	"github.com/datapointchris/ingestion/scanjudge"
	"github.com/datapointchris/ingestion/topics"
)

// On a desk with the fleet library checked out, each copy equals the
// library's file and the inventory row's inputs byte for byte, so a change in
// the library that ingestion has not copied fails here. It skips in short
// mode and where no checkout is found at $INGESTION_LIBRARY_DIR or the
// default path.
func TestEachKindCopyEqualsTheLibrarysCheckout(t *testing.T) {
	if testing.Short() {
		t.Skip("reads the library checkout")
	}
	dir := os.Getenv("INGESTION_LIBRARY_DIR")
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			t.Skip("no home directory")
		}
		dir = filepath.Join(home, modelport.DefaultLibraryDir)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "agent-inventory.json"))
	if err != nil {
		t.Skipf("no library checkout at %s", dir)
	}
	var inventory struct {
		Agents []struct {
			Agent  string            `json:"agent"`
			Inputs map[string]string `json:"inputs"`
		} `json:"agents"`
	}
	if err := json.Unmarshal(raw, &inventory); err != nil {
		t.Fatal(err)
	}
	for row, c := range map[string]struct {
		copy   modelstage.KindCopy
		schema string
	}{
		"ingestion.quality.judge":        {qualitygate.Kind, "agent-prompts/ingestion-quality-judge/answer.schema.json"},
		"ingestion.item.critique":        {critique.Kind, "agent-prompts/ingestion-item-critique/answer.schema.json"},
		"ingestion.scan-findings.judge":  {scanjudge.Kind, "agent-prompts/ingestion-scan-findings-judge/answer.schema.json"},
		"ingestion.note.draft":           {note.Kind, "agent-prompts/ingestion-note-draft/answer.schema.json"},
		"ingestion.suggestion.write":     {modelread.Kind, "agent-prompts/ingestion-suggestion-write/answer.schema.json"},
		"ingestion.memo.split":           {topics.Kind, "agent-prompts/ingestion-memo-split/answer.schema.json"},
		"ingestion.contents-pages.read":  {contents.Kind, "agent-prompts/ingestion-contents-pages-read/answer.schema.json"},
		"ingestion.comments.summarize":   {comments.Kind, "agent-prompts/ingestion-comments-summarize/answer.schema.json"},
		"ingestion.chapters.describe":    {chapterdescriptions.Kind, "agent-prompts/ingestion-chapters-describe/answer.schema.json"},
		"ingestion.quality-prompt.draft": {promptproposal.Kind, "agent-prompts/ingestion-quality-prompt-draft/answer.schema.json"},
	} {
		library, err := os.ReadFile(filepath.Join(dir, c.schema))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(library, c.copy.Schema) {
			t.Errorf("the copy of %s differs from the library's", c.schema)
		}
		i := slices.IndexFunc(inventory.Agents, func(a struct {
			Agent  string            `json:"agent"`
			Inputs map[string]string `json:"inputs"`
		},
		) bool {
			return a.Agent == row
		})
		if i < 0 || !maps.Equal(inventory.Agents[i].Inputs, c.copy.Inputs) {
			t.Errorf("the copy of %s's inputs is %v, and the library's row declares %v", row, c.copy.Inputs, inventory.Agents[min(max(i, 0), len(inventory.Agents)-1)].Inputs)
		}
	}
}
