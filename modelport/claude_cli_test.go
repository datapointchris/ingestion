package modelport_test

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/store"
)

// standInClaude writes the argv, stdin and environment it ran with under
// $HOME, then prints an init frame and a result frame as claude -p
// --output-format stream-json does.
const standInClaude = `#!/bin/sh
printf '%s\0' "$@" > "$HOME/argv"
cat > "$HOME/stdin"
env > "$HOME/env"
printf '%s\n' '{"type":"system","subtype":"init","model":"claude-haiku-4-5","tools":["StructuredOutput"]}'
printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"result":"","session_id":"session-1","structured_output":{"verdict":"pass"},"usage":{"input_tokens":9,"cache_creation_input_tokens":2900,"cache_read_input_tokens":0,"output_tokens":40},"modelUsage":{"claude-haiku-4-5":{"inputTokens":10,"cacheCreationInputTokens":3000,"cacheReadInputTokens":0,"outputTokens":50}}}'
`

// standInLibrary writes a library checkout that declares the quality judge's
// row on haiku at medium effort, its answer schema, and a render-prompt that
// prints the prompt "Judge this opening." at version sha256:stand-in.
func standInLibrary(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	files := map[string]string{
		"agent-inventory.json": `{"agents":[{"agent":"` + store.KindQualityJudge + `","prompt":"agent-prompts/judge/prompt.md",` +
			`"reads_outside_text":true,"model":"haiku","effort":"medium"}]}`,
		"agent-prompts/judge/answer.schema.json": `{"$schema":"https://json-schema.org/draft/2020-12/schema","$id":"https://example.com/a.json","type":"object"}`,
		"render-prompt":                          "#!/bin/sh\ncat > /dev/null\n" + `printf '%s\n' '{"text":"Judge this opening.","version":"sha256:stand-in","sections":[]}'` + "\n",
	}
	for name, text := range files {
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// The claude-cli adapter runs claude -p with no tools, no settings, no
// session kept, the row's model and effort, and the kind's schema less its
// $schema and $id, the rendered prompt on stdin and none of the worker's
// secrets in its environment. It answers the result frame's structured
// output, its session as the run, the init frame's model, the render's
// version and the tokens of every model the session used.
func TestTheClaudeCLIAdapterRunsClaudeWithNoToolsAndReadsItsAnswer(t *testing.T) {
	home, bin := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "claude"), []byte(standInClaude), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("HOME", home)
	t.Setenv("INGESTION_CLIENT_SECRET", "worker-secret")
	port, err := modelport.NewClaudeCLI("", standInLibrary(t))
	if err != nil {
		t.Fatal(err)
	}
	r := modelport.Request{Subject: "reddit/t3_aa1", Stage: store.StageQuality, Kind: store.KindQualityJudge, Inputs: map[string]any{"opening": "A post."}, CallID: "task-1"}
	progress, err := port.Start(t.Context(), r)
	if err != nil {
		t.Fatal(err)
	}

	argv, _ := os.ReadFile(filepath.Join(home, "argv"))
	got := strings.Split(strings.TrimSuffix(string(argv), "\x00"), "\x00")
	if want := modelport.ClaudeArgs(modelport.Request{Model: "haiku", Effort: "medium"}, `{"type":"object"}`); !slices.Equal(got, want) {
		t.Errorf("claude ran with %q, want %q", got, want)
	}
	for _, flag := range []string{"--safe-mode", "--no-session-persistence"} {
		if !slices.Contains(got, flag) {
			t.Errorf("claude ran without %s", flag)
		}
	}
	if i := slices.Index(got, "--tools"); i < 0 || got[i+1] != "" {
		t.Errorf("claude ran with tools %q, want none", got)
	}
	if stdin, _ := os.ReadFile(filepath.Join(home, "stdin")); string(stdin) != "Judge this opening." {
		t.Errorf("claude read %q on stdin, want the rendered prompt", stdin)
	}
	env, _ := os.ReadFile(filepath.Join(home, "env"))
	if bytes.Contains(env, []byte("worker-secret")) || !bytes.Contains(env, []byte("CLAUDE_CODE_ENABLE_TELEMETRY=0")) {
		t.Errorf("claude's environment holds the worker's secret or leaves telemetry on:\n%s", env)
	}

	a := progress.Answer
	if a == nil || a.State != modelport.Succeeded || string(a.Output) != `{"verdict":"pass"}` || a.Run != "session-1" || a.Model != "claude-haiku-4-5" ||
		a.PromptVersion != "sha256:stand-in" || a.Tokens == nil || *a.Tokens != (store.Tokens{UncachedInput: 10, CacheWrite: 3000, Output: 50}) {
		t.Errorf("the adapter answered %+v, want the structured output of session-1 on claude-haiku-4-5 at the render's version with its model's tokens", a)
	}
}

// A call that the account's usage limit refused exits 1 with the cause only on
// stdout. The adapter answers it as a limit that resets, not a failed run, so
// the stage waits for the reset rather than failing the item.
func TestTheClaudeCLIAdapterAnswersAUsageLimitAsAWaitForItsReset(t *testing.T) {
	bin := t.TempDir()
	script := "#!/bin/sh\ncat > /dev/null\n" +
		`printf '%s\n' '{"type":"rate_limit_event","rate_limit_info":{"status":"rejected","resetsAt":1900000000,"rateLimitType":"five_hour"}}'` + "\n" +
		`printf '%s\n' '{"type":"result","subtype":"success","is_error":true,"result":"You have hit your limit","session_id":"s"}'` + "\nexit 1\n"
	if err := os.WriteFile(filepath.Join(bin, "claude"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	port, err := modelport.NewClaudeCLI("", standInLibrary(t))
	if err != nil {
		t.Fatal(err)
	}
	_, err = port.Start(t.Context(), modelport.Request{Stage: store.StageQuality, Kind: store.KindQualityJudge})
	var limit *modelport.LimitError
	if !errors.As(err, &limit) || limit.Window != "five_hour" || !limit.ResetsAt.Equal(time.Unix(1900000000, 0)) || errors.Is(err, modelport.ErrRefused) {
		t.Errorf("the adapter answered %v, want the five_hour limit until its reset", err)
	}
}

// On a desk with the fleet library checked out, the claude-cli adapter renders
// a kind through the library's render-prompt under isolatedprocess. The
// prompt on claude's stdin quotes the item between markers that carry the
// nonce of the call's id, claude runs on the row's model, and the answer
// carries the render's version and a definition's sections. The adapter's
// read of the kind's template carries that same version and the template's
// text, and a kind that the library does not declare answers
// ErrNoKindTemplate. It skips in short mode and where no checkout is found at
// $INGESTION_LIBRARY_DIR or the default path.
func TestTheClaudeCLIAdapterRendersAKindFromTheLibrary(t *testing.T) {
	if testing.Short() {
		t.Skip("runs the library's render-prompt")
	}
	realHome, err := os.UserHomeDir()
	if err != nil {
		t.Skip("no home directory")
	}
	library := cmp.Or(os.Getenv("INGESTION_LIBRARY_DIR"), filepath.Join(realHome, modelport.DefaultLibraryDir))
	if _, err := os.Stat(filepath.Join(library, "render-prompt")); err != nil {
		t.Skipf("no library checkout at %s", library)
	}
	home, bin := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "claude"), []byte(standInClaude), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("UV_CACHE_DIR", cmp.Or(os.Getenv("UV_CACHE_DIR"), filepath.Join(realHome, ".cache", "uv")))
	t.Setenv("UV_PYTHON_INSTALL_DIR", cmp.Or(os.Getenv("UV_PYTHON_INSTALL_DIR"), filepath.Join(realHome, ".local", "share", "uv", "python")))
	t.Setenv("HOME", home)
	port, err := modelport.NewClaudeCLI("", library)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("task-1"))
	nonce := hex.EncodeToString(sum[:])[:12]
	for _, c := range []struct {
		kind, quoted, model string
		inputs              map[string]any
		sections            bool
	}{
		{kind: store.KindQualityJudge, quoted: "opening", model: "haiku", inputs: map[string]any{"opening": "Tracing across services."}},
		{kind: store.KindCritiquePrefix + "technical", quoted: "text", model: "opus", inputs: map[string]any{"text": "Tracing across services."}, sections: true},
	} {
		inputs := map[string]any{"title": "A post", "url": "https://example.com/a", "media_type": "text/html", "truncated": false, "shown": 0, "total": 24}
		maps.Copy(inputs, c.inputs)
		progress, err := port.Start(t.Context(), modelport.Request{Subject: "reddit/t3_aa1", Stage: store.StageQuality, Kind: c.kind, Inputs: inputs, CallID: "task-1"})
		if err != nil {
			t.Fatalf("%s: %v", c.kind, err)
		}
		stdin, _ := os.ReadFile(filepath.Join(home, "stdin"))
		if !strings.Contains(string(stdin), nonce) || !strings.Contains(string(stdin), "Tracing across services.") {
			t.Errorf("%s's prompt lacks the nonce %s or the item's %s:\n%s", c.kind, nonce, c.quoted, stdin)
		}
		argv, _ := os.ReadFile(filepath.Join(home, "argv"))
		if c.model != "" && !slices.Contains(strings.Split(string(argv), "\x00"), c.model) {
			t.Errorf("%s's claude ran with %q, want the row's model %s", c.kind, argv, c.model)
		}
		a := progress.Answer
		if a == nil || !strings.HasPrefix(a.PromptVersion, "sha256:") || (len(a.Sections) > 0) != c.sections {
			t.Errorf("%s answered %+v, want render-prompt's version, with sections only for a definition", c.kind, a)
		}
		template, err := port.(modelport.KindTemplateReader).KindTemplate(t.Context(), c.kind)
		if err != nil || a == nil || template.PromptVersion != a.PromptVersion || template.SourceText == "" || (len(template.Sections) > 0) != c.sections {
			t.Errorf("%s's template read %+v, %v, want the render's version, its text, and sections only for a definition", c.kind, template, err)
		}
	}
	if _, err := port.(modelport.KindTemplateReader).KindTemplate(t.Context(), store.KindCritiquePrefix+"poetic"); !errors.Is(err, modelport.ErrNoKindTemplate) {
		t.Errorf("a definition that the library lacks read %v, want ErrNoKindTemplate", err)
	}
}
