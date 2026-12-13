package cmd

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/datapointchris/goapiauth/authtest"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/landing"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

// connectors apply sends the example set from a git checkout, and connectors
// list prints its commit on every connector. A checkout behind the set in
// force is refused until --replacing names it. A directory holding no
// declarations exits 2. A set naming an unknown mode, zone or destination, a
// root the service does not hold, or a zone its connector's format does not
// land, is refused whole, naming each invalid declaration, exits 3, and leaves
// the set in force. So is a set that declares a rule under an accepted rule's
// name, or that drops the connector an accepted rule matches. A Reddit export dropped into reddit-exports lands as one
// item and a child per save. Dropped twice, it lands once, and a copy under
// another name adds no item. An export the bookmarklet did not finish is
// refused with the bookmarklet's error, and lands nothing.
func TestConnectorsApplyTheExampleSetAndAnInvalidSetChangesNothing(t *testing.T) {
	ctx := t.Context()
	dir, books := t.TempDir(), t.TempDir()
	st, err := store.Open(ctx, filepath.Join(dir, "ingestion.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	blobs, err := landing.OpenBlobs(filepath.Join(dir, "blobs"))
	if err != nil {
		t.Fatal(err)
	}
	lander, err := landing.New(landing.Config{Store: st, Blobs: blobs, Homes: map[string]string{"books": books}})
	if err != nil {
		t.Fatal(err)
	}
	provider := authtest.NewProvider(t)
	gate := verifiedGate{provider.Verifier(t, "ingestion-cli-", "ingestion-svc-")}
	log := slog.New(slog.DiscardHandler)
	api := httptest.NewServer(answersHoldToTheDocument(t, server.Handler(server.Config{Store: st, Gate: gate, Issuer: provider.URL, Version: "test", Log: log},
		server.ConnectorRoutes(server.ConnectorConfig{
			Store: st, Lander: lander, Scheduler: connectors.NewScheduler(st, lander, log), Roots: []string{"books"}, Log: log,
		}))))
	t.Cleanup(api.Close)
	tokenFile := filepath.Join(dir, "token.json")
	config := filepath.Join(dir, "config.toml")
	for path, body := range map[string]string{
		tokenFile: `{"access_token":"` + provider.Person(t, "ingestion-cli-test", "person") + `","token_type":"Bearer","expires_in":300}`,
		config: `api = "` + api.URL + `"` + "\n" + `issuer = "` + provider.URL + `"` + "\n" +
			`client_id = "ingestion-cli-test"` + "\n" + `token_command = ["cat", "` + tokenFile + `"]` + "\n",
	} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	library := filepath.Join(dir, "library")
	if err := os.CopyFS(library, os.DirFS(filepath.Join("..", "examples", "declarations"))); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	gitIn, err := gitAt(ctx, library)
	if err != nil {
		t.Fatal(err)
	}
	git := func(args ...string) string {
		t.Helper()
		out, err := gitIn(append([]string{"-c", "user.name=test", "-c", "user.email=test@example.com"}, args...)...).Output()
		if err != nil {
			t.Fatalf("git %v: %v", args, err)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-q")
	git("add", ".")
	git("commit", "-q", "-m", "declarations")
	commit := git("rev-parse", "--short=7", "HEAD")

	declared, err := filepath.Glob(filepath.Join(library, "connectors", "*.yml"))
	if err != nil {
		t.Fatal(err)
	}
	out, err := runCLI(t, "connectors", "apply", library, "--config", config)
	if want := fmt.Sprintf("Applied %s: %d connectors, 2 routing rules, 6 destinations.\n", commit, len(declared)); err != nil || out != want {
		t.Fatalf("connectors apply printed %q, %v; want %q", out, err, want)
	}
	listed := func() {
		t.Helper()
		out, err := runCLI(t, "connectors", "list", "--config", config)
		if err != nil || strings.Count(out, " "+commit+" ") != len(declared) {
			t.Errorf("connectors list printed %q, %v; want commit %s on each of %d connectors", out, err, commit, len(declared))
		}
	}
	listed()

	git("commit", "-q", "--allow-empty", "-m", "a later commit")
	later := git("rev-parse", "--short=7", "HEAD")
	if out, err := runCLI(t, "connectors", "apply", library, "--config", config); err != nil || !strings.HasPrefix(out, "Applied "+later) {
		t.Fatalf("applying a later commit printed %q, %v", out, err)
	}
	git("checkout", "-q", "HEAD~1")
	_, err = runCLI(t, "connectors", "apply", library, "--config", config)
	if code := exitCode(io.Discard, err); code != 3 || !strings.Contains(err.Error(), "--replacing "+later) {
		t.Errorf("an apply from a checkout behind the set in force exited %d: %v; want 3 naming --replacing %s", code, err, later)
	}
	if out, err := runCLI(t, "connectors", "apply", library, "--replacing", later, "--config", config); err != nil || !strings.HasPrefix(out, "Applied "+commit) {
		t.Errorf("a rollback with --replacing printed %q, %v; want %s applied", out, err, commit)
	}
	listed()
	_, err = runCLI(t, "connectors", "apply", filepath.Join(library, "connectors"), "--config", config)
	if code := exitCode(io.Discard, err); code != 2 {
		t.Errorf("a directory holding no declarations exited %d, want 2: %v", code, err)
	}

	if err := st.Update(ctx, func(tx *store.Tx) error {
		quiet := "feed-reader"
		_, err := tx.AddRoutingRule(ctx, store.RoutingRule{
			Name: "quiet-feed", Action: store.RuleBlock, MatchConnector: &quiet, ReviewShare: 0.1, DecidedBy: store.DecidedByPerson("person"),
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	invalid := map[string]string{
		"connectors/stream.yml": "name: stream\nmode: stream\nsource: a-feed\nschedule: '@daily'\nzone: public\n",
		"routing-rules.yml":     "rules:\n  - name: to-nowhere\n    match: {tag: book}\n    destination: nowhere\n",
	}
	for _, refused := range []struct {
		files   map[string]string
		removed []string
		names   []string
	}{
		{invalid, nil, []string{"connector stream", "routing rule to-nowhere"}},
		{map[string]string{"connectors/music.yml": "name: music\nmode: folder\nsource: local-music\nschedule: '@daily'\nzone: outside\nroot: music\n"}, nil, []string{"connector music"}},
		{map[string]string{"connectors/reddit-exports.yml": "name: reddit-exports\nmode: drop\nsource: reddit-bookmarklet-exports\n" +
			"due_interval: 30d\nzone: owner\nformat: reddit-export\n"}, nil, []string{"connector reddit-exports"}},
		{
			map[string]string{"routing-rules.yml": "rules:\n  - name: quiet-feed\n    match: {connector: feed-reader}\n    destination: reading-list\n"},
			nil,
			[]string{"routing rule quiet-feed"},
		},
		{nil, []string{"connectors/feed-reader.yml"}, []string{"accepted routing rule quiet-feed"}},
	} {
		edited := filepath.Join(t.TempDir(), "library")
		if err := os.CopyFS(edited, os.DirFS(filepath.Join("..", "examples", "declarations"))); err != nil {
			t.Fatal(err)
		}
		for name, body := range refused.files {
			if err := os.WriteFile(filepath.Join(edited, filepath.FromSlash(name)), []byte(body), fs.FileMode(0o600)); err != nil {
				t.Fatal(err)
			}
		}
		for _, name := range refused.removed {
			if err := os.Remove(filepath.Join(edited, filepath.FromSlash(name))); err != nil {
				t.Fatal(err)
			}
		}
		_, err := runCLI(t, "connectors", "apply", edited, "--replacing", commit, "--config", config)
		if code := exitCode(io.Discard, err); code != 3 {
			t.Errorf("an invalid set exited %d, want 3: %v", code, err)
		}
		for _, name := range refused.names {
			if err == nil || !strings.Contains(err.Error(), "\n  "+name+"\n") {
				t.Errorf("the refusal %v does not name %s", err, name)
			}
		}
	}
	listed()

	export, copied := filepath.Join(dir, "export.json"), filepath.Join(dir, "export (1).json")
	for _, file := range []string{export, copied} {
		if err := os.WriteFile(file, redditExport(redditSave("t3_aa1", "Cooking"), redditSave("t3_bb2", "golang")), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, drop := range []struct{ file, want string }{
		{export, "Dropped export.json into reddit-exports: it holds 3 items, 3 of them new.\n"},
		{export, "export.json was already dropped into reddit-exports, so nothing landed: it holds 3 items.\n"},
		{copied, "Dropped export (1).json into reddit-exports: it holds 3 items, 0 of them new.\n"},
	} {
		if out, err := runCLI(t, "items", "drop", drop.file, "--connector", "reddit-exports", "--config", config); err != nil || out != drop.want {
			t.Errorf("items drop printed %q, %v; want %q", out, err, drop.want)
		}
	}
	unfinished, reason := filepath.Join(dir, "reddit-saved-2026-11-25.json"), "/user/undefined/saved.json returned HTTP 404"
	if err := os.WriteFile(unfinished, []byte(`{"kind":"reddit-saved","complete":false,"error":"`+reason+`",`+
		`"exported_at":"2026-11-25T09:00:00Z","items":[`+redditSave("t3_cc3", "golang")+`]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = runCLI(t, "items", "drop", unfinished, "--connector", "reddit-exports", "--config", config)
	var items int
	if scanErr := st.Reader().QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&items); scanErr != nil {
		t.Fatal(scanErr)
	}
	var refused *refusal
	if !errors.As(err, &refused) || refused.Code != server.CodeInvalidDrop || !strings.Contains(refused.Message, reason) || items != 3 {
		t.Errorf("dropping an export the bookmarklet did not finish answered %v and left %d items, "+
			"want it refused naming the bookmarklet's error and the 3 items alone", err, items)
	}
}

// A set that drops a connector keeps its first fill's hold. connectors list
// names the connector, marked not in the set in force with the tasks it
// holds, and show answers it as the last set that declared it rather than
// 404. A name that no set declared still answers 404. Once released, the
// connector holds nothing and leaves the list.
func TestADroppedConnectorIsListedWhileItsFirstFillHoldsTasks(t *testing.T) {
	examples := mustAbs(t, "../examples/declarations")
	p := newGatedPipeline(t, examples)
	p.landExports(t, map[string][]byte{"first": redditExport(redditSave("t3_aa1", "misc"), redditSave("t3_bb2", "golang"), redditSave("t3_cc3", "funny"))})
	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)

	set, err := connectors.Read(examples, nil)
	if err != nil {
		t.Fatal(err)
	}
	set.Connectors = slices.DeleteFunc(set.Connectors, func(c connectors.Connector) bool { return c.Name == "reddit-exports" })
	set.RoutingRules = slices.DeleteFunc(set.RoutingRules, func(r connectors.RoutingRule) bool { return r.Match.Connector == "reddit-exports" })
	replaces := "test"
	if _, err := connectors.Apply(t.Context(), p.st, set, "drops-reddit-exports", &replaces, "person:test", nil, route.AfterApply(quiet)); err != nil {
		t.Fatal(err)
	}

	listed := func() (server.ConnectorView, bool) {
		t.Helper()
		out, err := runCLI(t, "connectors", "list", "--json", "--config", p.config)
		var answer server.ConnectorsAnswer
		if err != nil || json.Unmarshal([]byte(out), &answer) != nil {
			t.Fatalf("connectors list --json printed %q, %v", out, err)
		}
		holdsTo(t, []byte(out), "connectors-list.schema.json")
		i := slices.IndexFunc(answer.Connectors, func(c server.ConnectorView) bool { return c.Name == "reddit-exports" })
		if i < 0 {
			return server.ConnectorView{}, false
		}
		return answer.Connectors[i], true
	}
	c, found := listed()
	if !found || !c.Undeclared || c.AppliedCommit != "test" || c.HeldTasks != 2 || c.Overdue {
		t.Errorf("connectors list gives the dropped connector %s, want it undeclared, last applied in test, holding 2 tasks and not overdue", jsonOf(c))
	}
	out, err := runCLI(t, "connectors", "list", "--config", p.config)
	if err != nil || !slices.ContainsFunc(strings.Split(out, "\n"), func(line string) bool {
		return strings.Contains(line, "reddit-exports") && strings.Contains(line, "2 tasks") && strings.Contains(line, "not in the set in force")
	}) {
		t.Errorf("connectors list printed %q, %v, want reddit-exports marked not in the set in force with its 2 tasks", out, err)
	}

	out, err = runCLI(t, "connectors", "show", "reddit-exports", "--json", "--config", p.config)
	var shown server.ConnectorView
	if err != nil || json.Unmarshal([]byte(out), &shown) != nil || shown.FirstFill == nil {
		t.Fatalf("connectors show printed %q, %v", out, err)
	}
	if !shown.Undeclared || shown.HeldTasks != 2 || shown.FirstFill.State != store.FirstFillHeld {
		t.Errorf("connectors show gives the dropped connector %s, want it undeclared with its held first fill and 2 tasks", jsonOf(shown))
	}
	if _, err := runCLI(t, "connectors", "show", "never-declared", "--config", p.config); err == nil || !strings.Contains(err.Error(), "no set applied has declared") {
		t.Errorf("connectors show of a name no set declared answered %v, want the 404 naming it", err)
	}

	if out, err := runCLI(t, "connectors", "release", "reddit-exports", "--config", p.config); err != nil || !strings.Contains(out, "the 2 tasks") {
		t.Fatalf("connectors release printed %q, %v, want the 2 tasks it held queued", out, err)
	}
	if c, found := listed(); found {
		t.Errorf("after its release connectors list still gives the dropped connector %s", jsonOf(c))
	}
}
