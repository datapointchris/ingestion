package modelstage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// KindCopy is a stage's byte copy of its fleet kind's answer schema and of the
// inputs that the kind's inventory row declares, as the library holds them. A
// test compares each copy with the library, and with the Go type that decodes
// the answer, so a change in the library fails ingestion's suite rather than a
// run.
type KindCopy struct {
	// Schema is the answer's schema as the file holds it, under the
	// library's $id.
	Schema json.RawMessage
	// Inputs maps each declared input to its type: string, bool, int or
	// list, ending in ? where a caller may leave it out, or fleet where the
	// library's renderer fills it. A list is a JSON array, whose items the
	// template reads as data.
	Inputs map[string]string
	schema *jsonschema.Schema
	id     string
}

// MustKindCopy compiles schema and reads inputs, and panics where either does
// not, because the binary carries both.
func MustKindCopy(schema, inputs []byte) KindCopy {
	k := KindCopy{Schema: schema}
	if err := json.Unmarshal(inputs, &k.Inputs); err != nil {
		panic(fmt.Sprintf("a kind's inputs copy does not parse: %v", err))
	}
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(schema))
	if err != nil {
		panic(fmt.Sprintf("a kind's answer schema copy does not parse: %v", err))
	}
	k.id, _ = document.(map[string]any)["$id"].(string)
	if k.id == "" {
		panic("a kind's answer schema copy names no $id")
	}
	c := jsonschema.NewCompiler()
	if err := c.AddResource(k.id, document); err != nil {
		panic(err)
	}
	if k.schema, err = c.Compile(k.id); err != nil {
		panic(fmt.Sprintf("%s: %v", k.id, err))
	}
	return k
}

// Check says why answer does not hold to the schema copy, and nil where it
// does.
func (k KindCopy) Check(answer json.RawMessage) error {
	instance, err := jsonschema.UnmarshalJSON(bytes.NewReader(answer))
	if err != nil {
		return fmt.Errorf("the answer is not JSON: %w", err)
	}
	if err := k.schema.Validate(instance); err != nil {
		return fmt.Errorf("the answer does not hold to %s: %w", k.id, err)
	}
	return nil
}

// CheckInputs says why values break the declared inputs, and nil where they
// hold: each input the caller sends is present unless optional, of its type
// or null where optional, and no value names an input that is undeclared or
// that the library fills.
func (k KindCopy) CheckInputs(values map[string]any) error {
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(k.Inputs)) {
		kind := k.Inputs[name]
		value, sent := values[name]
		switch base, optional := strings.CutSuffix(kind, "?"); {
		case kind == "fleet" && sent:
			problems = append(problems, name+" is one that the library fills, so no caller sends it")
		case kind == "fleet":
		case !sent && !optional:
			problems = append(problems, name+" is missing")
		case sent && value == nil && optional:
		case sent && !holds(base, value):
			problems = append(problems, fmt.Sprintf("%s is %T, not %s", name, value, base))
		}
	}
	for _, name := range slices.Sorted(maps.Keys(values)) {
		if _, declared := k.Inputs[name]; !declared {
			problems = append(problems, name+" is declared by no input")
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("the inputs break %s's declared inputs: %s", k.id, strings.Join(problems, "; "))
	}
	return nil
}

func holds(kind string, value any) bool {
	switch kind {
	case "string":
		_, ok := value.(string)
		return ok
	case "bool":
		_, ok := value.(bool)
		return ok
	case "int":
		switch n := value.(type) {
		case int, int64:
			return true
		case float64:
			return n == math.Trunc(n)
		}
	case "list":
		kind := reflect.ValueOf(value).Kind()
		return kind == reflect.Slice || kind == reflect.Array
	}
	return false
}

// Enum is the enum of the schema copy's top-level property, in its order, and
// nil where it declares none.
func (k KindCopy) Enum(property string) []string {
	var s struct {
		Properties map[string]struct {
			Enum []string `json:"enum"`
		} `json:"properties"`
	}
	if err := json.Unmarshal(k.Schema, &s); err != nil {
		return nil
	}
	return s.Properties[property].Enum
}
