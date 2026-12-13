package modelport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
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
// version, the headings allowed by its definition, the answer's schema, and the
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
	Agent            string            `json:"agent"`
	Prompt           string            `json:"prompt"`
	Definitions      string            `json:"definitions"`
	CoversKindsUnder bool              `json:"covers_kinds_under"`
	ReadsOutsideText bool              `json:"reads_outside_text"`
	Model            *string           `json:"model"`
	Effort           *string           `json:"effort"`
	Inputs           map[string]string `json:"inputs"`
}

func (r inventoryRow) runsDefinitions() bool { return r.CoversKindsUnder && r.Definitions != "" }

// libraryKind is a kind as the library checkout declares it: its row, the
// definition its last segment names under a row that runs definitions, the
// template it renders, and the model and effort it runs on.
type libraryKind struct {
	row           inventoryRow
	definition    string
	template      string
	model, effort string
}

// errUndeclared marks a kind that the library declares no row or definition
// for, as fleet's daemon answers 404 for one.
var errUndeclared = errors.New("the library declares no such kind")

// readLibraryKind is kind as the library at dir declares it, resolved as
// fleet's daemon resolves a dispatch: the row named kind, or the nearest row
// above it that runs its definitions, with one segment below that row. It
// refuses a row that reads no outside text, a row holding definitions that
// covers no kind under it, and the name of a row that runs its definitions.
// The model and effort are the definition's where there is one, and the
// row's otherwise.
func readLibraryKind(dir, kind string) (libraryKind, error) {
	raw, err := os.ReadFile(filepath.Join(dir, inventory))
	if err != nil {
		return libraryKind{}, fmt.Errorf("the library at %s holds no readable %s: %w", dir, inventory, err)
	}
	var inv struct {
		Agents []inventoryRow `json:"agents"`
	}
	if err := json.Unmarshal(raw, &inv); err != nil {
		return libraryKind{}, fmt.Errorf("%s does not parse: %w", inventory, err)
	}
	row, definition, ok := covering(inv.Agents, kind)
	switch {
	case !ok || !row.ReadsOutsideText:
		return libraryKind{}, fmt.Errorf("%w: no row of the library's %s reads outside text as the kind %s", errUndeclared, inventory, kind)
	case row.Definitions != "" && !row.CoversKindsUnder:
		return libraryKind{}, fmt.Errorf("%w: %s holds the definitions under %s and covers no kind under it", errUndeclared, row.Agent, row.Definitions)
	case row.runsDefinitions() && definition == "":
		return libraryKind{}, fmt.Errorf("%w: %s covers the kinds under it, so a call names one of its definitions, as %s.<definition>", errUndeclared, row.Agent, row.Agent)
	case definition == "":
		return libraryKind{row: row, template: row.Prompt, model: deref(row.Model), effort: deref(row.Effort)}, nil
	}
	var settings struct {
		Model  string `yaml:"model"`
		Effort string `yaml:"effort"`
	}
	file := path.Join(row.Definitions, definition, "definition.yml")
	text, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(file)))
	if errors.Is(err, os.ErrNotExist) {
		return libraryKind{}, fmt.Errorf("%w: %s names no definition %s, which would be %s", errUndeclared, row.Agent, definition, file)
	}
	if err != nil {
		return libraryKind{}, err
	}
	if err := yaml.Unmarshal(text, &settings); err != nil {
		return libraryKind{}, fmt.Errorf("%s does not parse: %w", file, err)
	}
	return libraryKind{
		row: row, definition: definition, template: path.Join(row.Definitions, definition, "prompt.md"),
		model: settings.Model, effort: settings.Effort,
	}, nil
}

// covering is the row that kind runs under among rows: the row named kind,
// or the nearest row above it where that row runs its definitions, and what
// kind names below that row. A definition is one directory, so a name two
// segments under the row runs under none.
func covering(rows []inventoryRow, kind string) (inventoryRow, string, bool) {
	named := make(map[string]inventoryRow, len(rows))
	for _, row := range rows {
		named[row.Agent] = row
	}
	for above := kind; ; {
		if row, ok := named[above]; ok {
			if above == kind {
				return row, "", true
			}
			rest := strings.TrimPrefix(kind, above+".")
			if !row.runsDefinitions() || strings.Contains(rest, ".") {
				return inventoryRow{}, "", false
			}
			return row, rest, true
		}
		i := strings.LastIndexByte(above, '.')
		if i < 0 {
			return inventoryRow{}, "", false
		}
		above = above[:i]
	}
}

// renderLibraryKind renders kind's template from the library checkout at dir
// with inputs, through the library's own render-prompt. That fills each
// input marked fleet in the row, as the nonce from callID. A kind that the library
// does not declare, and a render that fails, are refused, because sending the
// call again meets the same library.
func renderLibraryKind(ctx context.Context, dir, kind string, inputs map[string]any, callID string) (libraryCall, error) {
	k, err := readLibraryKind(dir, kind)
	if err != nil {
		return libraryCall{}, refused("%v", err)
	}
	call := libraryCall{row: k.row.Agent, template: k.template, model: k.model, effort: k.effort}
	schemaFile := path.Join(path.Dir(k.row.Prompt), answerSchema)
	if call.schema, err = os.ReadFile(filepath.Join(dir, filepath.FromSlash(schemaFile))); err != nil {
		return libraryCall{}, refused("the library holds no %s for %s: %v", schemaFile, kind, err)
	}
	values, err := json.Marshal(inputs)
	if err != nil {
		return libraryCall{}, refused("the inputs of %s do not encode: %v", kind, err)
	}
	out, err := runRenderPrompt(ctx, dir, bytes.NewReader(values), k.template, "--nonce-from", callID)
	if exit := (*isolatedprocess.ExitError)(nil); errors.As(err, &exit) {
		return libraryCall{}, refused("render-prompt did not render %s: %s", k.template, kept(exit.Stderr))
	}
	if err != nil {
		return libraryCall{}, err
	}
	var rendered struct {
		Text     string   `json:"text"`
		Version  string   `json:"version"`
		Sections []string `json:"sections"`
	}
	if err := json.Unmarshal(out, &rendered); err != nil || rendered.Version == "" {
		return libraryCall{}, refused("render-prompt's answer for %s is not its JSON", k.template)
	}
	call.text, call.version, call.sections = rendered.Text, rendered.Version, rendered.Sections
	return call, nil
}

// KindTemplate reads kind's template from the library checkout, as fleet's
// daemon answers it at its library's head: the version that render-prompt
// derives from the expanded template, the headings and read commands that its
// definition declares, the row's inputs, and the template's text. A kind that
// the library does not declare answers ErrNoKindTemplate.
func (c claudeCLI) KindTemplate(ctx context.Context, kind string) (KindTemplate, error) {
	k, err := readLibraryKind(c.library, kind)
	if errors.Is(err, errUndeclared) {
		return KindTemplate{}, fmt.Errorf("%w %s: %w", ErrNoKindTemplate, kind, err)
	}
	if err != nil {
		return KindTemplate{}, err
	}
	text, err := os.ReadFile(filepath.Join(c.library, filepath.FromSlash(k.template)))
	if errors.Is(err, os.ErrNotExist) {
		return KindTemplate{}, fmt.Errorf("%w %s: the library holds no %s", ErrNoKindTemplate, kind, k.template)
	}
	if err != nil {
		return KindTemplate{}, err
	}
	out, err := runRenderPrompt(ctx, c.library, nil, k.template, "--version-only")
	if exit := (*isolatedprocess.ExitError)(nil); errors.As(err, &exit) {
		return KindTemplate{}, fmt.Errorf("render-prompt did not read %s: %s", k.template, kept(exit.Stderr))
	}
	if err != nil {
		return KindTemplate{}, err
	}
	var read struct {
		Version     string         `json:"version"`
		Sections    []string       `json:"sections"`
		Commit      *string        `json:"commit"`
		Frontmatter map[string]any `json:"frontmatter"`
		Reach       *struct {
			ReadCommands []string `json:"read_commands"`
		} `json:"reach"`
	}
	if err := json.Unmarshal(out, &read); err != nil || read.Version == "" {
		return KindTemplate{}, fmt.Errorf("render-prompt's version of %s is not its JSON", k.template)
	}
	t := KindTemplate{
		Kind: kind, Row: k.row.Agent, Definition: k.definition, Source: k.template, SourceText: string(text),
		PromptVersion: read.Version, Inputs: maps.Clone(k.row.Inputs), Sections: read.Sections, LibraryCommit: deref(read.Commit),
	}
	if relabel, ok := read.Frontmatter["relabel"]; ok && relabel != nil {
		t.Relabel = fmt.Sprint(relabel)
	}
	if read.Reach != nil {
		t.ReadCommands = read.Reach.ReadCommands
	}
	return t, nil
}

// runRenderPrompt runs the library's render-prompt at dir with args, and
// answers what it printed.
func runRenderPrompt(ctx context.Context, dir string, stdin io.Reader, args ...string) ([]byte, error) {
	var out bytes.Buffer
	_, err := isolatedprocess.Run(ctx, isolatedprocess.Command{
		Path: filepath.Join(dir, renderPrompt), Args: args,
		Stdin: stdin, Inherit: append([]string{"PATH"}, renderInherits...),
		Stdout: func(r io.Reader) error { _, err := io.Copy(&out, r); return err },
	})
	if err != nil && !errors.As(err, new(*isolatedprocess.ExitError)) {
		return nil, fmt.Errorf("run render-prompt on %s: %w", args[0], err)
	}
	return out.Bytes(), err
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
