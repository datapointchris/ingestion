package modelstage_test

import (
	"bytes"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/datapointchris/ingestion/critique"
	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/qualitygate"
)

// Each kind's schema copy names the fields that its Go answer type decodes,
// less the fields that ingestion adds to a kept answer, so a copy that drifts
// from its type fails here rather than in a run.
func TestEachKindCopyNamesTheFieldsOfItsAnswerType(t *testing.T) {
	for _, c := range []struct {
		name    string
		copy    modelstage.KindCopy
		answer  any
		added   []string
		section any
	}{
		{name: "quality judge", copy: qualitygate.Kind, answer: qualitygate.Answer{}},
		{name: "critique", copy: critique.Kind, answer: critique.Answer{}, added: []string{"category", "read"}, section: critique.Section{}},
	} {
		var schema struct {
			Properties map[string]struct {
				Items struct {
					Properties map[string]any `json:"properties"`
				} `json:"items"`
			} `json:"properties"`
		}
		if err := json.Unmarshal(c.copy.Schema, &schema); err != nil {
			t.Fatal(err)
		}
		fields := slices.DeleteFunc(jsonFields(c.answer), func(f string) bool { return slices.Contains(c.added, f) })
		if want := slices.Sorted(maps.Keys(schema.Properties)); !slices.Equal(fields, want) {
			t.Errorf("the %s's Go answer decodes %v, and its schema copy names %v", c.name, fields, want)
		}
		if c.section != nil {
			if got, want := jsonFields(c.section), slices.Sorted(maps.Keys(schema.Properties["sections"].Items.Properties)); !slices.Equal(got, want) {
				t.Errorf("the %s's Go section decodes %v, and its schema copy names %v", c.name, got, want)
			}
		}
	}
}

// jsonFields is the sorted JSON name of each field of v's struct type.
func jsonFields(v any) []string {
	var fields []string
	for f := range reflect.TypeOf(v).Fields() {
		if name, _, _ := strings.Cut(f.Tag.Get("json"), ","); name != "" && name != "-" {
			fields = append(fields, name)
		}
	}
	slices.Sort(fields)
	return fields
}

// CheckInputs refuses a map that leaves out a required input, sends one of
// the wrong type, sends one that the library fills, or names one that is not
// declared, and passes one that leaves out only optional inputs.
func TestCheckInputsHoldsAMapToTheDeclaredInputs(t *testing.T) {
	k := modelstage.MustKindCopy(
		[]byte(`{"$id":"https://example.com/a.json","type":"object","properties":{"x":{"type":"string"}}}`),
		[]byte(`{"title":"string","shown":"int","truncated":"bool","context":"string?","nonce":"fleet"}`),
	)
	valid := map[string]any{"title": "A title", "shown": 0, "truncated": false}
	if err := k.CheckInputs(valid); err != nil {
		t.Errorf("a map of every required input was refused: %v", err)
	}
	if err := k.CheckInputs(map[string]any{"title": "A title", "shown": float64(2), "truncated": true, "context": "work"}); err != nil {
		t.Errorf("a map whose int arrived as a whole JSON number was refused: %v", err)
	}
	for name, change := range map[string]func(map[string]any){
		"a required input left out":       func(m map[string]any) { delete(m, "shown") },
		"an int sent as a string":         func(m map[string]any) { m["shown"] = "2" },
		"an input that the library fills": func(m map[string]any) { m["nonce"] = "abc" },
		"an undeclared input":             func(m map[string]any) { m["opening"] = "text" },
	} {
		m := maps.Clone(valid)
		change(m)
		if err := k.CheckInputs(m); err == nil {
			t.Errorf("a map with %s passed", name)
		}
	}
}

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
		"ingestion.quality.judge": {qualitygate.Kind, "agent-prompts/ingestion-quality-judge/answer.schema.json"},
		"ingestion.item.critique": {critique.Kind, "agent-prompts/ingestion-item-critique/answer.schema.json"},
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
