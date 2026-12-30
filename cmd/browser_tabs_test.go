package cmd

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/datapointchris/ingestion/browsertabs"
	"github.com/datapointchris/ingestion/extract"
)

// browserEnv names a Chromium-family browser's binary, for the test that
// drives the tab button in it headless. Without it that test skips.
const browserEnv = "INGESTION_TEST_BROWSER"

// newBrowserTabsPipeline is the service with the browser-tabs push connector
// declared, whose extractors land a web page's link as a page. No parse runs.
func newBrowserTabsPipeline(t *testing.T) *pipeline {
	t.Helper()
	article := extract.Program(extract.ArticleTrafilatura.Name, extract.ArticleTrafilatura.Version, extract.MediaTypeHTML, "article-trafilatura")
	article.FetchesPage = true
	extractors, err := extract.NewRegistry(article)
	if err != nil {
		t.Fatal(err)
	}
	p := newPipeline(t, extractors, nil)
	set := t.TempDir()
	if err := os.MkdirAll(filepath.Join(set, "connectors"), 0o755); err != nil {
		t.Fatal(err)
	}
	declaration := "name: browser-tabs\nmode: push\nsource: browser-tab-sends\ndue_interval: 7d\n"
	if err := os.WriteFile(filepath.Join(set, "connectors", "browser-tabs.yml"), []byte(declaration), 0o600); err != nil {
		t.Fatal(err)
	}
	p.apply(t, set)
	return p
}

// thisBinarysExtension is the state of an extension's directory that holds
// this binary's copy.
func thisBinarysExtension(t *testing.T) browsertabs.ExtensionState {
	t.Helper()
	own, err := browsertabs.ExtensionVersion()
	if err != nil {
		t.Fatal(err)
	}
	return browsertabs.ExtensionState{Version: own}
}

// hostAnswer runs the host over one message of req, saying extension of the
// extension's directory, and answers its answer, which it checks against the
// answer's schema. Every answer names this binary's extension, refreshed.
func hostAnswer(t *testing.T, config string, extension browsertabs.ExtensionState, req browsertabs.Request) browsertabs.Answer {
	t.Helper()
	var in, out, stderr bytes.Buffer
	if err := browsertabs.WriteMessage(&in, req); err != nil {
		t.Fatal(err)
	}
	if err := runBrowserTabsHost(t.Context(), config, extension, &in, &out, &stderr); err != nil {
		t.Fatal(err)
	}
	raw, err := browsertabs.ReadMessage(&out)
	if err != nil || out.Len() != 0 {
		t.Fatalf("the host wrote %v with %d bytes after its one answer", err, out.Len())
	}
	holdsTo(t, raw, "browser-tabs-answer.schema.json")
	var answer browsertabs.Answer
	if err := json.Unmarshal(raw, &answer); err != nil {
		t.Fatal(err)
	}
	if want, _ := browsertabs.ExtensionVersion(); answer.ExtensionVersion != want || answer.RefreshError != "" {
		t.Errorf("the host named extension version %q and refresh error %q, want this binary's %s and none",
			answer.ExtensionVersion, answer.RefreshError, want)
	}
	if stderr.Len() > 0 {
		t.Errorf("the host wrote to stderr: %s", stderr.String())
	}
	return answer
}

// droppedFile is a file that an older binary's copy of the extension shipped,
// and this binary's dropped.
const droppedFile = "old-view.js"

// olderCopy makes the copy of the extension in dir one that an older binary
// wrote: its manifest names another version, outcome.html holds other bytes,
// and it holds and lists droppedFile.
func olderCopy(t *testing.T, dir string) {
	t.Helper()
	manifest := filepath.Join(dir, "manifest.json")
	raw, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	version, _ := browsertabs.ExtensionVersion()
	older := bytes.Replace(raw, []byte(`"`+version+`"`), []byte(`"1.0.0"`), 1)
	if bytes.Equal(older, raw) {
		t.Fatalf("%s names no version %s to make older", manifest, version)
	}
	files, err := browsertabs.ExtensionFiles()
	if err != nil {
		t.Fatal(err)
	}
	list, _ := json.Marshal(map[string][]string{"files": append(files, droppedFile)})
	for name, raw := range map[string][]byte{
		"manifest.json":              older,
		"outcome.html":               []byte("<!doctype html><title>An older page</title>"),
		droppedFile:                  []byte("// A file that an older copy shipped.\n"),
		browsertabs.WrittenFilesName: list,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// holdsThisCopy checks that dir holds each of the extension's files as this
// binary writes it, and no file that an older copy listed and this one dropped.
func holdsThisCopy(t *testing.T, dir string) {
	t.Helper()
	files, err := browsertabs.ExtensionFiles()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range files {
		want, err := browsertabs.ExtensionFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(name))); err != nil || !bytes.Equal(got, want) {
			t.Errorf("%s holds %s other than this binary's copy: %v", dir, name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, droppedFile)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("%s still holds %s, which this binary's copy dropped: %v", dir, droppedFile, err)
	}
}

// The host lands each web page's link through the push route and answers a
// refusal for each link that the route refuses, in the message's order. A
// second tab of the same page lands on the first one's item. A message that
// names no connector, as the extension sends until its options name one,
// pushes through the host's default.
func TestTheBrowserHostPushesEachTabAndAnswersEachRefusal(t *testing.T) {
	p := newBrowserTabsPipeline(t)
	page := "https://example.com/an-article"
	answer := hostAnswer(t, p.config, thisBinarysExtension(t), browsertabs.Request{URLs: []string{
		page, page + "?utm_source=newsletter", "https://www.reddit.com/r/golang/comments/aq7ggd/a_post/", "ftp://example.com/a",
	}})
	outcomes := make([]string, 0, len(answer.Tabs))
	for _, tab := range answer.Tabs {
		outcomes = append(outcomes, tab.Outcome+" "+tab.Code)
	}
	want := []string{"landed ", "landed ", "refused link_not_read", "refused invalid_link"}
	if !slices.Equal(outcomes, want) || answer.Tabs[0].Key != answer.Tabs[1].Key || !*answer.Tabs[0].Created {
		t.Errorf("the host answered %s, want %q with both tabs of the page on one created item", jsonOf(answer), want)
	}
	if n := p.count(t, `SELECT count(*) FROM sightings WHERE connector = 'browser-tabs' AND item_key = $1`, answer.Tabs[0].Key); n != 1 {
		t.Errorf("the page holds %d sightings through browser-tabs, want 1", n)
	}

	answer = hostAnswer(t, p.config, thisBinarysExtension(t), browsertabs.Request{Connector: "undeclared", URLs: []string{page}})
	if len(answer.Tabs) != 1 || answer.Tabs[0].Code != "connector_not_found" {
		t.Errorf("a push through an undeclared connector answered %s, want connector_not_found", jsonOf(answer))
	}
}

// install declares the host in each browser whose profile directory exists,
// naming this binary and admitting only the extension, and writes the
// extension's files and the record of their directory. --dry-run writes
// nothing, and uninstall removes all three. The host that a browser starts
// brings an older copy in the recorded directory to this binary's. A
// directory that --extension-dir names, such as a folder of other unpacked
// extensions, keeps every file that install did not write.
func TestInstallDeclaresTheHostInEachBrowserPresentAndUninstallRemovesIt(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "config"))
	t.Setenv("XDG_DATA_HOME", filepath.Join(home, "data"))
	t.Setenv("XDG_STATE_HOME", filepath.Join(home, "state"))
	record := filepath.Join(home, "state", product, installRecordName)
	profileDir := func(b browsertabs.Browser) string {
		t.Helper()
		dir, err := b.ProfileDir(runtime.GOOS, home, os.Getenv)
		if err != nil {
			t.Fatal(err)
		}
		return dir
	}
	present := []browsertabs.Browser{browsertabs.Browsers[0], browsertabs.Browsers[2]}
	for _, b := range present {
		if err := os.MkdirAll(profileDir(b), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	others := filepath.Join(home, "extensions")
	if err := os.MkdirAll(others, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(others, "notes.txt"), []byte("mine"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := runCLI(t, "browser-tabs", "install", "--extension-dir", others); err == nil {
		t.Error("install into a directory of other files succeeded, want a refusal")
	}
	if entries, _ := os.ReadDir(others); len(entries) != 1 {
		t.Errorf("install into a directory of other files left %d entries in it, want notes.txt alone", len(entries))
	}
	extension := filepath.Join(home, "data", "ingestion", "browser-tabs-extension")
	if _, err := runCLI(t, "browser-tabs", "install", "--dry-run"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(extension); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("install --dry-run left the extension's directory as %v, want none", err)
	}
	if _, err := runCLI(t, "browser-tabs", "install"); err != nil {
		t.Fatal(err)
	}
	binary, _ := os.Executable()
	id, _ := browsertabs.ExtensionID()
	for _, b := range browsertabs.Browsers {
		raw, err := os.ReadFile(browsertabs.ManifestPath(profileDir(b)))
		if !slices.Contains(present, b) {
			if !errors.Is(err, os.ErrNotExist) {
				t.Errorf("install wrote a host manifest for %s, whose profile directory is absent", b.Name)
			}
			continue
		}
		var manifest struct {
			Name, Path     string
			AllowedOrigins []string `json:"allowed_origins"`
		}
		if err != nil || json.Unmarshal(raw, &manifest) != nil || manifest.Name != browsertabs.HostName || manifest.Path != binary ||
			!slices.Equal(manifest.AllowedOrigins, []string{"chrome-extension://" + id + "/"}) {
			t.Errorf("%s's host manifest reads %s (%v), want %s naming %s for the extension alone", b.Name, raw, err, browsertabs.HostName, binary)
		}
	}
	holdsThisCopy(t, extension)

	// An update leaves the copy that install wrote older than the binary that
	// the browser starts next, which brings it back to its own copy.
	olderCopy(t, extension)
	refreshed, err := refreshInstalledExtension()
	if err != nil {
		t.Fatal(err)
	}
	hostAnswer(t, "", refreshed, browsertabs.Request{URLs: []string{}})
	holdsThisCopy(t, extension)

	if _, err := runCLI(t, "browser-tabs", "uninstall"); err != nil {
		t.Fatal(err)
	}
	for _, b := range present {
		if _, err := os.Stat(browsertabs.ManifestPath(profileDir(b))); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("uninstall left %s's host manifest: %v", b.Name, err)
		}
	}
	if _, err := os.Stat(extension); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("uninstall left the extension's directory: %v", err)
	}

	beside := filepath.Join(others, "ingestion")
	if _, err := runCLI(t, "browser-tabs", "install", "--extension-dir", beside); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(beside, "notes.txt"), []byte("mine"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := runCLI(t, "browser-tabs", "uninstall"); err != nil {
		t.Fatal(err)
	}
	if entries, _ := os.ReadDir(beside); len(entries) != 1 || entries[0].Name() != "notes.txt" {
		t.Errorf("uninstall left %v in the directory that install recorded, want notes.txt alone", entries)
	}
	if _, err := os.Stat(record); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("uninstall left the record of the extension's directory: %v", err)
	}
}

// devtools drives a browser over --remote-debugging-pipe: each command is JSON
// ended by a NUL byte on the browser's fd 3, and each reply comes back the
// same way on its fd 4.
type devtools struct {
	commands *os.File
	replies  *bufio.Reader
	next     int
}

// call sends method with params, in session where it names one, and reads its
// reply into into, passing over every event that comes before it. Where the
// session's target goes away first, as a reloaded extension's worker does, it
// answers an error rather than wait on a reply that never comes.
func (d *devtools) call(session, method string, params, into any) error {
	d.next++
	msg := map[string]any{"id": d.next, "method": method, "params": params}
	if session != "" {
		msg["sessionId"] = session
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	if _, err := d.commands.Write(append(raw, 0)); err != nil {
		return err
	}
	for {
		frame, err := d.replies.ReadBytes(0)
		if err != nil {
			return fmt.Errorf("%s: %w", method, err)
		}
		var reply struct {
			ID     int    `json:"id"`
			Method string `json:"method"`
			Params struct {
				SessionID string `json:"sessionId"`
			} `json:"params"`
			Result json.RawMessage `json:"result"`
			Error  *struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(frame[:len(frame)-1], &reply) != nil {
			continue
		}
		if session != "" && reply.Method == "Target.detachedFromTarget" && reply.Params.SessionID == session {
			return fmt.Errorf("%s: the target detached before it replied", method)
		}
		if reply.ID != d.next {
			continue
		}
		if reply.Error != nil {
			return fmt.Errorf("%s: %s", method, reply.Error.Message)
		}
		if into == nil {
			return nil
		}
		return json.Unmarshal(reply.Result, into)
	}
}

// evaluate runs expression in session, awaits the promise it makes, and reads
// the value into into.
func (d *devtools) evaluate(session, expression string, into any) error {
	var reply struct {
		Result struct {
			Value json.RawMessage `json:"value"`
		} `json:"result"`
		ExceptionDetails *struct {
			Exception struct {
				Description string `json:"description"`
			} `json:"exception"`
		} `json:"exceptionDetails"`
	}
	params := map[string]any{"expression": expression, "awaitPromise": true, "returnByValue": true}
	if err := d.call(session, "Runtime.evaluate", params, &reply); err != nil {
		return err
	}
	if reply.ExceptionDetails != nil {
		return errors.New(reply.ExceptionDetails.Exception.Description)
	}
	return json.Unmarshal(reply.Result.Value, into)
}

// attachToWorker waits for the extension's service worker in a target other
// than not, and answers that target and a session attached to it.
func (d *devtools) attachToWorker(t *testing.T, not string) (target, session string) {
	t.Helper()
	id, _ := browsertabs.ExtensionID()
	worker := "chrome-extension://" + id + "/background.js"
	for deadline := time.Now().Add(30 * time.Second); target == "" && time.Now().Before(deadline); {
		var targets struct {
			TargetInfos []struct{ TargetID, Type, URL string } `json:"targetInfos"`
		}
		if err := d.call("", "Target.getTargets", map[string]any{}, &targets); err != nil {
			t.Fatal(err)
		}
		for _, info := range targets.TargetInfos {
			if info.Type == "service_worker" && info.URL == worker && info.TargetID != not {
				target = info.TargetID
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	if target == "" {
		t.Fatalf("the browser ran no service worker at %s, so it did not load the extension unpacked", worker)
	}
	var attached struct{ SessionID string }
	if err := d.call("", "Target.attachToTarget", map[string]any{"targetId": target, "flatten": true}, &attached); err != nil {
		t.Fatal(err)
	}
	return target, attached.SessionID
}

// startBrowser starts the browser at binary headless on a scratch profile,
// with the extension loaded unpacked from extension, the environment env, and
// every host name but 127.0.0.1 unresolved, and answers its devtools. The
// profile has developer mode on, as a person's must to load the extension
// unpacked, because a reload of an unpacked extension starts nothing without it.
func startBrowser(t *testing.T, binary, profile, extension string, env []string) *devtools {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(profile, "Default"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(profile, "Default", "Preferences"), []byte(`{"extensions": {"ui": {"developer_mode": true}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	commandsRead, commands, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	replies, repliesWrite, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	browser := exec.CommandContext(ctx, binary, "--headless=new", "--user-data-dir="+profile, "--remote-debugging-pipe",
		"--no-first-run", "--no-default-browser-check", "--load-extension="+extension,
		"--disable-features=DisableLoadExtensionCommandLineSwitch", "--host-resolver-rules=MAP * ~NOTFOUND , EXCLUDE 127.0.0.1",
		"about:blank")
	browser.ExtraFiles = []*os.File{commandsRead, repliesWrite}
	browser.Env = env
	var stderr bytes.Buffer
	browser.Stderr = &stderr
	if err := browser.Start(); err != nil {
		t.Fatal(err)
	}
	_ = commandsRead.Close()
	_ = repliesWrite.Close()
	t.Cleanup(func() {
		cancel()
		_ = browser.Wait()
		_ = commands.Close()
		_ = replies.Close()
		if t.Failed() {
			t.Logf("the browser's stderr:\n%s", stderr.String())
		}
	})
	return &devtools{commands: commands, replies: bufio.NewReader(replies)}
}

// The tab button's handler, run in a headless browser on a scratch profile,
// sends each open web tab's link to ingestion through the CLI as its native
// messaging host. Each tab that landed closes. A refused tab stays open with
// its reason on its button, and a page of the extension's own lists it. A
// pinned tab, a tab that is not a web page and a tab of another Vivaldi
// workspace are never sent.
func TestTheTabButtonSendsEachWebTabAndClosesEachThatLanded(t *testing.T) {
	binary := os.Getenv(browserEnv)
	if binary == "" {
		t.Skipf("%s names no browser to drive", browserEnv)
	}
	p := newBrowserTabsPipeline(t)
	pages := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, "<!doctype html><title>%s</title><p>A page.</p>", r.URL.Path)
	}))
	t.Cleanup(pages.Close)

	// The host reads its config where a browser-started CLI reads it, and the
	// browser reads the host manifest below its --user-data-dir.
	scratch := t.TempDir()
	profile, extension := filepath.Join(scratch, "profile"), filepath.Join(scratch, "extension")
	config, err := os.ReadFile(p.config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(scratch, "config", product), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(scratch, "config", product, "config.toml"), config, 0o600); err != nil {
		t.Fatal(err)
	}
	// The browser loads a copy that an older binary wrote, in the directory that
	// install recorded where the host reads it.
	if _, _, err := browsertabs.WriteExtension(extension, false); err != nil {
		t.Fatal(err)
	}
	olderCopy(t, extension)
	if err := browsertabs.WriteInstallRecord(filepath.Join(scratch, "state", product, installRecordName), extension); err != nil {
		t.Fatal(err)
	}
	env := append(os.Environ(), "HOME="+scratch, "XDG_CONFIG_HOME="+filepath.Join(scratch, "config"),
		"XDG_DATA_HOME="+filepath.Join(scratch, "data"), "XDG_STATE_HOME="+filepath.Join(scratch, "state"),
		"XDG_CACHE_HOME="+filepath.Join(scratch, "cache"))
	browser := startBrowser(t, binary, profile, extension, env)

	// A browser reads the host manifest each time it starts the host, so one
	// written after the browser started needs no restart.
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := browsertabs.HostManifest(self)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := browsertabs.WriteHostManifest(profile, manifest); err != nil {
		t.Fatal(err)
	}

	target, session := browser.attachToWorker(t, "")

	// Two pages land, a Reddit post is refused, and a pinned page and the blank
	// tab are never sent. The first page is the active tab, as it is where a
	// person presses the button while reading a page that they send.
	opened := fmt.Sprintf(`(async () => {
		const [blank] = await chrome.tabs.query({});
		const open = (url, active = false) => chrome.tabs.create({windowId: blank.windowId, url, active});
		const tabs = {
			first: await open(%[1]q, true), second: await open(%[2]q), pinned: await open(%[3]q),
			reddit: await open("https://www.reddit.com/r/golang/comments/aq7ggd/a_post/"),
		};
		await chrome.tabs.update(tabs.pinned.id, {pinned: true});
		const ids = Object.fromEntries(Object.entries(tabs).map(([name, tab]) => [name, tab.id]));
		return {windowId: blank.windowId, vivaldi: "vivExtData" in blank, ids};
	})()`, pages.URL+"/first", pages.URL+"/second", pages.URL+"/pinned")
	var setup struct {
		WindowID int            `json:"windowId"`
		Vivaldi  bool           `json:"vivaldi"`
		IDs      map[string]int `json:"ids"`
	}
	if err := browser.evaluate(session, opened, &setup); err != nil {
		t.Fatal(err)
	}
	// Vivaldi keeps a tab's workspace in the JSON of its vivExtData, and no
	// extension can set it, so the selection reads tabs shaped as Vivaldi's.
	var kept []string
	workspaces := `tabsToSend([
		{url: "https://a.example/", active: true, vivExtData: JSON.stringify({workspaceId: 7.5})},
		{url: "https://b.example/", vivExtData: JSON.stringify({workspaceId: 7.5, panelId: "x"})},
		{url: "https://c.example/", vivExtData: JSON.stringify({workspaceId: 9})},
		{url: "https://d.example/", vivExtData: "{}"},
		{url: "https://e.example/", pinned: true, vivExtData: JSON.stringify({workspaceId: 7.5})},
	]).map((tab) => tab.url)`
	if err := browser.evaluate(session, workspaces, &kept); err != nil {
		t.Fatal(err)
	}
	if want := []string{"https://a.example/", "https://b.example/"}; !slices.Equal(kept, want) {
		t.Errorf("of Vivaldi's tabs the button keeps %q, want the active workspace's unpinned tabs %q", kept, want)
	}

	var sent struct {
		Landed  int    `json:"landed"`
		Error   string `json:"error"`
		Refused []struct {
			Code    string `json:"code"`
			Message string `json:"message"`
			TabID   int    `json:"tabId"`
		} `json:"refused"`
	}
	// The popup's press hands it the result before the extension reloads.
	if err := browser.evaluate(session, fmt.Sprintf("new Promise((reply) => press(%d, reply))", setup.WindowID), &sent); err != nil {
		t.Fatal(err)
	}
	if sent.Error != "" || sent.Landed != 2 || len(sent.Refused) != 1 || sent.Refused[0].Code != "link_not_read" ||
		sent.Refused[0].TabID != setup.IDs["reddit"] {
		t.Fatalf("the button answered %s, want the two pages landed and the Reddit post refused as link_not_read", jsonOf(sent))
	}

	// The loaded copy was older than the host's, so the host brought the files
	// on disk to its own copy, and the extension reloaded at that copy's
	// version once the press's tabs were handled.
	holdsThisCopy(t, extension)
	_, session = browser.attachToWorker(t, target)
	var version string
	if err := browser.evaluate(session, "chrome.runtime.getManifest().version", &version); err != nil {
		t.Fatal(err)
	}
	if want, _ := browsertabs.ExtensionVersion(); version != want {
		t.Errorf("the extension runs version %s after the press, want the host's %s", version, want)
	}

	// Closing the active tab once it landed closes the popup, so a page of the
	// extension's own lists the refused tab. The reload closed that page and
	// cleared the tab's mark, and the version that it started opened and marked
	// them again. Headless Vivaldi loads no tab's page, so the outcome is read
	// from the page's URL.
	var left struct {
		IDs     []int  `json:"ids"`
		Badge   string `json:"badge"`
		Title   string `json:"title"`
		Outcome *struct {
			Landed  int `json:"landed"`
			Refused []struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"refused"`
		} `json:"outcome"`
	}
	remaining := fmt.Sprintf(`(async () => {
		const tabs = await chrome.tabs.query({windowId: %d});
		const outcome = tabs.map((tab) => new URL(tab.url || tab.pendingUrl || "about:blank"))
			.find((url) => url.href.startsWith(chrome.runtime.getURL("outcome.html")));
		return {
			ids: tabs.map((tab) => tab.id),
			badge: await chrome.action.getBadgeText({tabId: %d}),
			title: await chrome.action.getTitle({tabId: %[2]d}),
			outcome: outcome ? JSON.parse(decodeURIComponent(outcome.hash.slice(1))) : null,
		};
	})()`, setup.WindowID, setup.IDs["reddit"])
	for deadline := time.Now().Add(10 * time.Second); left.Outcome == nil && time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if err := browser.evaluate(session, remaining, &left); err != nil {
			t.Fatal(err)
		}
	}
	// Vivaldi clears a tab's mark once more just after the reloaded extension
	// starts, so the mark is read again a second after the page opened.
	time.Sleep(time.Second)
	if err := browser.evaluate(session, remaining, &left); err != nil {
		t.Fatal(err)
	}
	for name, id := range setup.IDs {
		closed := !slices.Contains(left.IDs, id)
		if want := name == "first" || name == "second"; closed != want {
			t.Errorf("the %s tab closed is %t, want %t", name, closed, want)
		}
	}
	reason := sent.Refused[0].Message
	if left.Badge != "!" || reason == "" || !strings.Contains(left.Title, reason) {
		t.Errorf("the refused tab's button reads %q titled %q, want ! and the route's reason %q", left.Badge, left.Title, reason)
	}
	if left.Outcome == nil || left.Outcome.Landed != 2 || len(left.Outcome.Refused) != 1 ||
		left.Outcome.Refused[0].Code != "link_not_read" || left.Outcome.Refused[0].Message != reason {
		t.Errorf("the outcome page opened on %s, want the two landed and the Reddit post refused with its reason", jsonOf(left.Outcome))
	}
	for _, path := range []string{"/first", "/second"} {
		if n := p.count(t, `SELECT count(*) FROM sightings s JOIN items i ON i.key = s.item_key WHERE s.connector = 'browser-tabs' AND i.url = $1`,
			pages.URL+path); n != 1 {
			t.Errorf("the service holds %d sightings of %s through browser-tabs, want 1", n, path)
		}
	}
	t.Logf("drove %s, whose tabs carry vivExtData: %t", binary, setup.Vivaldi)
}
