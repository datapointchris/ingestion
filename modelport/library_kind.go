package modelport

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/datapointchris/ingestion/isolatedprocess"
)

// DefaultLibraryDir is the library checkout that the claude-cli adapter
// renders a kind's template from where config names none, under the home
// directory.
const DefaultLibraryDir = ".local/share/terminal-library-fleet"

// renderPrompt is the library's script that renders a template, beside its
// inventory at the checkout's root.
const (
	renderPrompt = "render-prompt"
	inventory    = "agent-inventory.json"
	answerSchema = "answer.schema.json"
)

// renderInherits names the variables of this process's environment that the
// render keeps: where uv finds Python and keeps its cache. No credential of
// the worker reaches it.
var renderInherits = []string{"HOME", "XDG_CACHE_HOME", "XDG_DATA_HOME", "UV_*"}

// libraryCall is a kind's call as the library renders it: the prompt, its
// version, the headings its definition allows, the answer's schema, and the
// model and effort that the row or definition holds.
type libraryCall struct {
	text, version string
	sections      []string
	schema        json.RawMessage
	model, effort string
	row, template string
}

// inventoryRow is the part of an agent-inventory.json row that a render
// reads.
type inventoryRow struct {
	Agent            string  `json:"agent"`
	Prompt           string  `json:"prompt"`
	Definitions      string  `json:"definitions"`
	CoversKindsUnder bool    `json:"covers_kinds_under"`
	Model            *string `json:"model"`
	Effort           *string `json:"effort"`
}

// renderLibraryKind renders kind's template from the library checkout at dir
// with inputs, through the library's own render-prompt, which fills each
// input the row marks fleet: the nonce from callID. A kind that the library
// does not declare, and a render that fails, are refused, because sending the
// call again meets the same library.
func renderLibraryKind(ctx context.Context, dir, kind string, inputs map[string]any, callID string) (libraryCall, error) {
	raw, err := os.ReadFile(filepath.Join(dir, inventory))
	if err != nil {
		return libraryCall{}, refused("the library at %s holds no readable %s: %v", dir, inventory, err)
	}
	var inv struct {
		Agents []inventoryRow `json:"agents"`
	}
	if err := json.Unmarshal(raw, &inv); err != nil {
		return libraryCall{}, refused("%s does not parse: %v", inventory, err)
	}
	call, row, definition, err := templateOf(inv.Agents, kind)
	if err != nil {
		return libraryCall{}, err
	}
	call.model, call.effort = deref(row.Model), deref(row.Effort)
	if definition != "" {
		var settings struct {
			Model  string `yaml:"model"`
			Effort string `yaml:"effort"`
		}
		file := path.Join(row.Definitions, definition, "definition.yml")
		text, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(file)))
		if err != nil {
			return libraryCall{}, refused("the library holds no %s for %s: %v", file, kind, err)
		}
		if err := yaml.Unmarshal(text, &settings); err != nil {
			return libraryCall{}, refused("%s does not parse: %v", file, err)
		}
		call.model, call.effort = cmp.Or(settings.Model, call.model), cmp.Or(settings.Effort, call.effort)
	}
	schemaFile := path.Join(path.Dir(row.Prompt), answerSchema)
	if call.schema, err = os.ReadFile(filepath.Join(dir, filepath.FromSlash(schemaFile))); err != nil {
		return libraryCall{}, refused("the library holds no %s for %s: %v", schemaFile, kind, err)
	}
	values, err := json.Marshal(inputs)
	if err != nil {
		return libraryCall{}, refused("the inputs of %s do not encode: %v", kind, err)
	}
	var out bytes.Buffer
	_, err = isolatedprocess.Run(ctx, isolatedprocess.Command{
		Path: filepath.Join(dir, renderPrompt), Args: []string{call.template, "--nonce-from", callID},
		Stdin: bytes.NewReader(values), Inherit: append([]string{"PATH"}, renderInherits...),
		Stdout: func(r io.Reader) error { _, err := io.Copy(&out, r); return err },
	})
	if exit := (*isolatedprocess.ExitError)(nil); errors.As(err, &exit) {
		return libraryCall{}, refused("render-prompt did not render %s: %s", call.template, kept(exit.Stderr))
	}
	if err != nil {
		return libraryCall{}, fmt.Errorf("run render-prompt on %s: %w", call.template, err)
	}
	var rendered struct {
		Text     string   `json:"text"`
		Version  string   `json:"version"`
		Sections []string `json:"sections"`
	}
	if err := json.Unmarshal(out.Bytes(), &rendered); err != nil || rendered.Version == "" {
		return libraryCall{}, refused("render-prompt's answer for %s is not its JSON", call.template)
	}
	call.text, call.version, call.sections = rendered.Text, rendered.Version, rendered.Sections
	return call, nil
}

// templateOf is the template that kind renders under rows: the prompt of the
// row named kind, or the prompt.md of the definition that kind's last segment
// names under a row that covers the kinds under it.
func templateOf(rows []inventoryRow, kind string) (libraryCall, inventoryRow, string, error) {
	for _, row := range rows {
		if row.Agent == kind {
			return libraryCall{row: row.Agent, template: row.Prompt}, row, "", nil
		}
		definition, under := strings.CutPrefix(kind, row.Agent+".")
		if under && row.CoversKindsUnder && row.Definitions != "" && definition != "" && !strings.Contains(definition, "/") {
			return libraryCall{row: row.Agent, template: path.Join(row.Definitions, definition, "prompt.md")}, row, definition, nil
		}
	}
	return libraryCall{}, inventoryRow{}, "", refused("the library's %s declares no row that runs %s", inventory, kind)
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
