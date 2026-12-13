// Package prompts holds the prompt that modelstage's Prompt, Data and Keep
// path renders in ingestion and dispatches with its answer schema. Every
// model stage dispatches a fleet library kind instead, whose template and
// schema the library holds, so no stage builds a Prompt.
package prompts

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"text/template"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Prompt is one stage's prompt and answer schema at one version.
type Prompt struct {
	Stage string
	// Version is the prompt's number and a digest of its files.
	Version string
	// Lens names how the prompt reads an item, and is nil for a stage that
	// reads through no lens.
	Lens     *Lens
	text     string
	template *template.Template
	// Schema is the answer's JSON Schema as the file holds it.
	Schema json.RawMessage
	schema *jsonschema.Schema
}

// Lens is one way a model read reads an item.
type Lens struct {
	Name string
	// Version is the lens's number and a digest of its file.
	Version string
}

// Text is the prompt's template as its file holds it, before any field is in
// place.
func (p Prompt) Text() string { return p.text }

// Render is the prompt with data's fields in place.
func (p Prompt) Render(data any) (string, error) {
	var b strings.Builder
	if err := p.template.Execute(&b, data); err != nil {
		return "", fmt.Errorf("render the %s prompt: %w", p.Stage, err)
	}
	return b.String(), nil
}

// Check says why answer does not hold to the prompt's schema, and nil where it
// does. A model's answer that the schema does not hold fails its stage rather
// than being patched.
func (p Prompt) Check(answer json.RawMessage) error {
	instance, err := jsonschema.UnmarshalJSON(bytes.NewReader(answer))
	if err != nil {
		return fmt.Errorf("the answer is not JSON: %w", err)
	}
	if err := p.schema.Validate(instance); err != nil {
		return fmt.Errorf("the answer does not hold to prompts/%s/answer.schema.json: %w", p.Stage, err)
	}
	return nil
}
