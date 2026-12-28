package cmd

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// auth status --json prints where the machine is pointed as one JSON object
// a script reads, and keeps the exit that the text status gives: a file that
// names token_command exits 0 with no session, and a file that names nothing
// prints configured false and exits non-zero.
func TestAuthStatusJSONReportsTheDeploymentAndKeepsItsExit(t *testing.T) {
	dir := t.TempDir()
	handed := filepath.Join(dir, "handed.toml")
	empty := filepath.Join(dir, "empty.toml")
	for path, body := range map[string]string{
		handed: `api = "https://ingestion.example.com"` + "\n" + `token_command = ["cat", "token.json"]` + "\n",
		empty:  "",
	} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	type report struct {
		Configured   bool   `json:"configured"`
		ConfigFile   string `json:"config_file"`
		API          struct{ Value string }
		TokenCommand []string `json:"token_command"`
		Session      *string  `json:"session"`
	}

	out, err := runCLI(t, "auth", "status", "--json", "--config", handed)
	var got report
	if err != nil || json.Unmarshal([]byte(out), &got) != nil {
		t.Fatalf("auth status --json over a handed token printed %q, %v; want its JSON and exit 0", out, err)
	}
	if !got.Configured || got.ConfigFile != handed || got.API.Value != "https://ingestion.example.com" ||
		!slices.Equal(got.TokenCommand, []string{"cat", "token.json"}) || got.Session != nil {
		t.Errorf("auth status --json over a handed token reported %+v", got)
	}

	out, err = runCLI(t, "auth", "status", "--json", "--config", empty)
	got = report{}
	if err == nil || json.Unmarshal([]byte(out), &got) != nil || got.Configured || got.ConfigFile != empty {
		t.Errorf("auth status --json over an empty file printed %q, %v; want configured false naming the file, and an error", out, err)
	}
}
