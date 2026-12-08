package schemas_test

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/datapointchris/ingestion/schemas"
	"github.com/datapointchris/ingestion/store"
)

// The review tab cycles store's sorts and groupings, and the server takes a
// card that the record schema accepts. A sort or grouping that the tab names
// and the schema does not would refuse every decision made under it. The
// schema keeps each sort and grouping that a card drawn by an older build
// names.
func TestTheTabsSortsAndGroupingsAreTheOnesTheRecordSchemaAccepts(t *testing.T) {
	raw, err := schemas.Files.ReadFile("ingestion-record.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Defs struct {
			Presented struct {
				Properties struct {
					Sort, Grouping struct{ Enum []string }
				}
			}
		} `json:"$defs"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	sorts := doc.Defs.Presented.Properties.Sort.Enum
	for _, sort := range store.PresentedSorts {
		if !slices.Contains(sorts, sort) {
			t.Errorf("the record schema enumerates the sorts %v, which leave out the tab's %q", sorts, sort)
		}
	}
	got := doc.Defs.Presented.Properties.Grouping.Enum
	for _, grouping := range store.PresentedGroupings {
		if !slices.Contains(got, grouping) {
			t.Errorf("the record schema enumerates the groupings %v, which leave out the tab's %q", got, grouping)
		}
	}
}

// A model stage added to store and left out of a schema that names a stage
// fails a reader that validates the answer. Each such enum holds every model
// stage, and the two that name where an item waits hold the line's alone.
func TestTheSchemasStageEnumsHoldStoresModelStages(t *testing.T) {
	enum := func(file string, path ...any) []string {
		t.Helper()
		raw, err := schemas.Files.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var at any
		if err := json.Unmarshal(raw, &at); err != nil {
			t.Fatal(err)
		}
		for _, step := range path {
			switch k := step.(type) {
			case string:
				at = at.(map[string]any)[k]
			case int:
				at = at.([]any)[k]
			}
		}
		var out []string
		for _, v := range at.([]any) {
			if s, ok := v.(string); ok {
				out = append(out, s)
			}
		}
		return out
	}
	for name, got := range map[string][]string{
		"item.schema.json's output stages": enum("item.schema.json", "properties", "outputs", "items", "properties", "stage", "enum"),
		"tasks-list.schema.json's stages":  enum("tasks-list.schema.json", "properties", "tasks", "items", "properties", "stage", "enum"),
	} {
		for _, stage := range store.ModelStages() {
			if !slices.Contains(got, stage) {
				t.Errorf("%s leave out the model stage %s", name, stage)
			}
		}
	}
	for name, got := range map[string][]string{
		"item.schema.json's waiting stage":    enum("item.schema.json", "properties", "waiting", "anyOf", 0, "properties", "stage", "enum"),
		"items-list.schema.json's waiting_at": enum("items-list.schema.json", "$defs", "waiting_at", "enum"),
	} {
		if !slices.Equal(got, store.LineModelStages()) {
			t.Errorf("%s is %v, and store.LineModelStages is %v", name, got, store.LineModelStages())
		}
	}
}
