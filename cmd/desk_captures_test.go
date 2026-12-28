package cmd

import (
	"cmp"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/deskcapture"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

// deskCapturePipeline is a gated pipeline that declares the desk-capture
// connector, and a desk whose state and runtime directories are the test's
// own. It answers the pipeline and each notification that a send posts.
func deskCapturePipeline(t *testing.T) (*pipeline, *[]string) {
	t.Helper()
	dir := exampleSetWith(t, captureDestinations)
	if err := os.WriteFile(filepath.Join(dir, connectors.ConnectorsDir, "desk-capture.yml"), []byte(deskCaptureConnector), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	var mu sync.Mutex
	var posted []string
	notify := deskcapture.PostNotification
	deskcapture.PostNotification = func(_ context.Context, title, body string) error {
		mu.Lock()
		defer mu.Unlock()
		posted = append(posted, title+": "+body)
		return nil
	}
	t.Cleanup(func() { deskcapture.PostNotification = notify })
	return newGatedPipeline(t, dir), &posted
}

// heldAnswer runs a held verb with --json and reads its answer, held to its
// schema.
func heldAnswer(t *testing.T, args ...string) (deskcapture.HeldAnswer, error) {
	t.Helper()
	out, err := runCLI(t, append(args, "--json")...)
	var answer deskcapture.HeldAnswer
	if out != "" {
		holdsTo(t, []byte(out), "captures-held.schema.json")
		if jerr := json.Unmarshal([]byte(out), &answer); jerr != nil {
			t.Fatalf("%v printed %q: %v", args, out, jerr)
		}
	}
	return answer, err
}

// takeStatus runs `captures status --json` and reads its answer, held to its
// schema.
func takeStatus(t *testing.T) deskcapture.Status {
	t.Helper()
	out, err := runCLI(t, "captures", "status", "--json")
	if err != nil {
		t.Fatal(err)
	}
	holdsTo(t, []byte(out), "captures-status.schema.json")
	var st deskcapture.Status
	if err := json.Unmarshal([]byte(out), &st); err != nil {
		t.Fatal(err)
	}
	return st
}

// A take records a generated tone in one-second parts while a second record
// starts nothing. Its stop pushes through a proxy that lands the push in the
// service and loses the answer, so the take stays held, with a notification.
// A record during that push starts the next take, because the stop holds the
// desk only while ffmpeg ends. `captures held send` then pushes the first
// take again under the same Idempotency-Key: the service answers what it
// first landed, and one item holds the take. Its bytes are an M4A as long as
// the take ran.
func TestCapturesHeldSendLandsARecordedTakeOnceAfterItsPushFailed(t *testing.T) {
	if testing.Short() {
		t.Skip("records a take of a few seconds through ffmpeg")
	}
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("a take records through ffmpeg, which is not on PATH")
	}
	p, posted := deskCapturePipeline(t)
	device, parts := deskcapture.DeviceInput, deskcapture.PartSeconds
	deskcapture.DeviceInput = []string{"-re", "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000"}
	deskcapture.PartSeconds = 1
	t.Cleanup(func() { deskcapture.DeviceInput, deskcapture.PartSeconds = device, parts })

	var mu sync.Mutex
	var pushed [][]byte
	target, err := url.Parse(p.api.URL)
	if err != nil {
		t.Fatal(err)
	}
	forward := httputil.NewSingleHostReverseProxy(target)
	pushing, release := make(chan struct{}), make(chan struct{})
	lossy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/items" {
			forward.ServeHTTP(w, r)
			return
		}
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		pushed = append(pushed, body)
		first := len(pushed) == 1
		mu.Unlock()
		r.Body = io.NopCloser(strings.NewReader(string(body)))
		if !first {
			forward.ServeHTTP(w, r)
			return
		}
		close(pushing)
		<-release
		forward.ServeHTTP(httptest.NewRecorder(), r)
		http.Error(w, "the answer was lost on its way back", http.StatusInternalServerError)
	}))
	t.Cleanup(lossy.Close)
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	pointed, err := os.ReadFile(p.config)
	if err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(os.Getenv("XDG_CONFIG_HOME"), "ingestion", "config.toml")
	if err := os.MkdirAll(filepath.Dir(config), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(config, []byte(strings.Replace(string(pointed), p.api.URL, lossy.URL, 1)), 0o600); err != nil {
		t.Fatal(err)
	}

	began := time.Now()
	out, err := runCLI(t, "captures", "record", "--json")
	if err != nil {
		t.Fatalf("captures record failed: %v", err)
	}
	holdsTo(t, []byte(out), "captures-status.schema.json")
	var first, second deskcapture.Status
	again, err := runCLI(t, "captures", "record", "--json")
	if err != nil || json.Unmarshal([]byte(out), &first) != nil || json.Unmarshal([]byte(again), &second) != nil ||
		first.Take == nil || second.Take == nil || *second.Take != *first.Take || second.State != deskcapture.StateRecording {
		t.Fatalf("a second record printed %q, %v, want the first take %q recording", again, err, out)
	}
	time.Sleep(2500 * time.Millisecond)
	if st := takeStatus(t); st.State != deskcapture.StateRecording || st.Parts < 2 || st.Take == nil {
		t.Fatalf("status reads %s, want the take recording in two parts or more", jsonOf(st))
	}
	ran := time.Since(began)
	// A person records the next take while the stop still pushes to a slow ingestion.
	stopped := make(chan error, 1)
	go func() {
		_, err := runCLI(t, "captures", "stop")
		stopped <- err
	}()
	<-pushing
	desk := deskcapture.Store{Dir: filepath.Join(os.Getenv("XDG_STATE_HOME"), "ingestion", "captures")}
	next, err := deskcapture.DefaultRecorder(desk).Start(t.Context(), deskcapture.Capture{}, "")
	if err != nil || next.Running || next.Take == nil || *next.Take == *first.Take {
		t.Errorf("a record during the stop's push answered %s, %v, want the next take started", jsonOf(next), err)
	}
	close(release)
	if err := <-stopped; err == nil {
		t.Fatal("the stop whose answer was lost exited 0, want the take held")
	}
	list, err := heldAnswer(t, "captures", "held", "list")
	if err != nil || len(list.Captures) != 2 || list.Captures[0].State != deskcapture.OutcomeHeld || list.Captures[0].LastAttempt == nil ||
		!strings.Contains(list.Captures[0].LastAttempt.Error, "500") || list.Captures[1].State != deskcapture.OutcomeRecording {
		t.Fatalf("held list answered %s, %v, want the first take held after the push that answered 500, and the next recording", jsonOf(list), err)
	}
	if len(*posted) != 1 {
		t.Errorf("the failed push posted %q, want one notification", *posted)
	}

	sent, err := heldAnswer(t, "captures", "held", "send")
	if err != nil || len(sent.Captures) != 2 || sent.Captures[0].State != deskcapture.OutcomeSent || sent.Captures[0].Key == nil ||
		sent.Captures[1].State != deskcapture.OutcomeRecording {
		t.Fatalf("held send answered %s, %v, want the first take sent and the next passed", jsonOf(sent), err)
	}
	key := *sent.Captures[0].Key
	if _, err := runCLI(t, "captures", "stop"); err != nil {
		t.Errorf("the next take's stop failed: %v", err)
	}
	if st := takeStatus(t); st.State != deskcapture.StateIdle || st.Outcome == nil || *st.Outcome != deskcapture.OutcomeSent {
		t.Errorf("after the next take's stop, status reads %s, want idle with the take sent", jsonOf(st))
	}
	if n := p.count(t, `SELECT count(*) FROM items i JOIN sightings s ON s.item_key = i.key
		WHERE i.key LIKE 'memo/%' AND i.zone = 'owner' AND i.media_type = ? AND s.connector = ?`, store.MediaTypeAudioMP4, deskcapture.Connector); n != 2 {
		t.Errorf("%d owner memos landed through %s, want the two takes'", n, deskcapture.Connector)
	}
	if n := p.count(t, `SELECT count(*) FROM items WHERE key = ?`, key); n != 1 || len(pushed) != 3 {
		t.Errorf("the item %s is held %d times after %d pushes through the proxy, want once after three", key, n, len(pushed))
	}
	if left, err := heldAnswer(t, "captures", "held", "list"); err != nil || len(left.Captures) != 0 {
		t.Errorf("after the sends, held list answered %s, %v, want nothing held", jsonOf(left), err)
	}

	if media, ok := server.SniffMemo(pushed[0]); !ok || media != store.MediaTypeAudioMP4 {
		t.Fatalf("the take's push opened %q, want an M4A", pushed[0][:min(len(pushed[0]), 32)])
	}
	file := filepath.Join(t.TempDir(), "take.m4a")
	if err := os.WriteFile(file, pushed[0], 0o600); err != nil {
		t.Fatal(err)
	}
	decoded, err := exec.CommandContext(t.Context(), "ffmpeg", "-hide_banner", "-nostdin", "-i", file, "-f", "null", "-").CombinedOutput()
	if err != nil {
		t.Fatalf("ffmpeg decoded the take with %v: %s", err, decoded)
	}
	times := regexp.MustCompile(`time=(\d+):(\d+):(\d+\.\d+)`).FindAllStringSubmatch(string(decoded), -1)
	if len(times) == 0 {
		t.Fatalf("ffmpeg's decode named no time: %s", decoded)
	}
	last := times[len(times)-1]
	length, _ := time.ParseDuration(last[1] + "h" + last[2] + "m" + last[3] + "s")
	if length < ran-1500*time.Millisecond || length > ran+time.Second {
		t.Errorf("the take decodes to %s, want about the %s it recorded", length, ran.Round(100*time.Millisecond))
	}
}

// A fleet capture's screenshot ships through fleet before the capture's push.
// Where fleet withholds it, or its ship fails, the push names no
// screen_sha256, and its context names the screen in its unread list with the
// reason. Where fleet sends it, the push names its hash. A ship that exits 1
// keeps the capture held with its screenshot, so the next send ships it
// again. A link that ingestion
// refuses stays on the desk, refused, with a notification that names the
// refusal, and no send pushes it again until `held send <id>` names it. `held
// drop` removes it.
func TestAHeldFleetCaptureNamesItsScreenshotOnlyWhereTheShipSentIt(t *testing.T) {
	p, posted := deskCapturePipeline(t)
	bin, answers := t.TempDir(), t.TempDir()
	fleet := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> " + filepath.Join(answers, "calls") + "\ncat " + filepath.Join(answers, "answer.json") +
		"\ncat " + filepath.Join(answers, "stderr") + " >&2\nexit $(cat " + filepath.Join(answers, "exit") + ")\n"
	if err := os.WriteFile(filepath.Join(bin, deskcapture.FleetProgram), []byte(fleet), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	screen := filepath.Join(t.TempDir(), deskcapture.MomentScreenFile)
	if err := os.WriteFile(screen, []byte("\x89PNG a screenshot"), 0o600); err != nil {
		t.Fatal(err)
	}
	held := deskcapture.Store{Dir: filepath.Join(os.Getenv("XDG_STATE_HOME"), "ingestion", "captures")}
	const sha = "8d3a6c5b0e4f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d5e6f70819203"
	fleetAnswers := func(t *testing.T, answer, stderr, exit string) {
		t.Helper()
		for name, content := range map[string]string{"answer.json": answer, "stderr": stderr, "exit": cmp.Or(exit, "0")} {
			if err := os.WriteFile(filepath.Join(answers, name), []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}

	for _, row := range []struct {
		name, answer, stderr, exit string
		sha                        *string
		unread                     []string
	}{
		{
			name: "A withheld screenshot is named in unread", answer: `{"outcome": "withheld_unscanned", "reason": "tesseract is not installed on this box"}`,
			unread: []string{"tmux: no server", "screen: withheld_unscanned: tesseract is not installed on this box"},
		},
		{
			name: "A desk whose fleet refuses the ship's --file loses only the screenshot", stderr: "unknown flag: --file", exit: "2",
			unread: []string{"tmux: no server", "screen: not_shipped: fleet's ship exited 2: unknown flag: --file"},
		},
		{name: "A sent screenshot is named by its hash", answer: `{"outcome": "sent", "screen_sha256": "` + sha + `", "blob_owner": "capture/x"}`, sha: new(sha), unread: []string{"tmux: no server"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			fleetAnswers(t, row.answer, row.stderr, row.exit)
			h, err := held.Hold(deskcapture.Capture{
				Kind: deskcapture.KindNote, Label: deskcapture.FleetLabel, Text: "The waybar buttons are unreadable", RecordedAt: time.Now().UTC(),
				Context: json.RawMessage(`{"desk":"archlinux","intent":"bug","now":true,"unread":["tmux: no server"]}`),
			}, screen)
			if err != nil {
				t.Fatal(err)
			}
			sent, err := heldAnswer(t, "captures", "held", "send", "--config", p.config)
			if err != nil || len(sent.Captures) != 1 || sent.Captures[0].Key == nil || sent.Captures[0].Screen == nil {
				t.Fatalf("held send answered %s, %v, want the note sent", jsonOf(sent), err)
			}
			var kept string
			if err := p.st.Reader().QueryRowContext(t.Context(), `SELECT context FROM sightings WHERE item_key = ? AND connector = ?`,
				*sent.Captures[0].Key, deskcapture.Connector).Scan(&kept); err != nil {
				t.Fatal(err)
			}
			var context struct {
				Desk         string   `json:"desk"`
				Intent       string   `json:"intent"`
				Now          bool     `json:"now"`
				ScreenSHA256 *string  `json:"screen_sha256"`
				Unread       []string `json:"unread"`
			}
			if err := json.Unmarshal([]byte(kept), &context); err != nil {
				t.Fatal(err)
			}
			if context.Desk != "archlinux" || context.Intent != "bug" || !context.Now || !slices.Equal(context.Unread, row.unread) ||
				(context.ScreenSHA256 == nil) != (row.sha == nil) || (row.sha != nil && *context.ScreenSHA256 != *row.sha) {
				t.Errorf("the sighting keeps the context %s, want the desk, intent and now, screen_sha256 %v and unread %q", kept, row.sha, row.unread)
			}
			calls, _ := os.ReadFile(filepath.Join(answers, "calls"))
			lines := strings.Split(strings.TrimSpace(string(calls)), "\n")
			want := "inbox capture-screens ship --file " + filepath.Join(h.Dir, "screen.png") + " --blob-owner capture/" + h.ID + " --json"
			if lines[len(lines)-1] != want {
				t.Errorf("fleet ran as %q, want %q", lines[len(lines)-1], want)
			}
		})
	}

	fleetAnswers(t, "", "", "1")
	unfinished, err := held.Hold(deskcapture.Capture{Kind: deskcapture.KindNote, Label: deskcapture.FleetLabel, Text: "The scan timed out", RecordedAt: time.Now().UTC()}, screen)
	if err != nil {
		t.Fatal(err)
	}
	kept, _ := heldAnswer(t, "captures", "held", "send", unfinished.ID, "--config", p.config)
	if len(kept.Captures) != 1 || kept.Captures[0].State != "held" || kept.Captures[0].Screen == nil || *kept.Captures[0].Screen != "kept" {
		t.Fatalf("a send whose ship exited 1 answered %s, want the capture held with its screenshot kept", jsonOf(kept))
	}
	fleetAnswers(t, `{"outcome": "sent", "screen_sha256": "`+sha+`", "blob_owner": "capture/x"}`, "", "0")
	if sent, err := heldAnswer(t, "captures", "held", "send", unfinished.ID, "--config", p.config); err != nil || len(sent.Captures) != 1 || sent.Captures[0].Key == nil ||
		sent.Captures[0].Screen == nil || *sent.Captures[0].Screen != deskcapture.ShipSent {
		t.Fatalf("the send after the ship answered sent %s, %v, want the capture landed with its screenshot sent", jsonOf(sent), err)
	}

	refused, err := held.Hold(deskcapture.Capture{Kind: deskcapture.KindLink, URL: "https://www.reddit.com/r/golang/comments/aq7ggd/a_post/"}, "")
	if err != nil {
		t.Fatal(err)
	}
	*posted = nil
	for _, send := range []struct {
		name   string
		failed bool
	}{{"first", true}, {"second", false}} {
		answer, err := heldAnswer(t, "captures", "held", "send", "--config", p.config)
		if (err != nil) != send.failed || len(answer.Captures) != 1 || answer.Captures[0].State != deskcapture.OutcomeRefused ||
			answer.Captures[0].Refusal == nil || answer.Captures[0].Refusal.Code != server.CodeLinkNotRead {
			t.Errorf("the %s send answered %s, %v, want the link refused as %s, failing only the send that met the refusal",
				send.name, jsonOf(answer), err, server.CodeLinkNotRead)
		}
	}
	// A person clears the Reddit link that the window's l took and ingestion refused.
	if answer, err := heldAnswer(t, "captures", "held", "send", "--config", p.config, refused.ID); err == nil || len(answer.Captures) != 1 ||
		answer.Captures[0].State != deskcapture.OutcomeRefused || answer.Captures[0].Refusal == nil {
		t.Errorf("held send naming the refused link answered %s, %v, want it pushed again and refused again", jsonOf(answer), err)
	}
	if n := p.count(t, `SELECT count(*) FROM keyed_requests WHERE idempotency_key = ?`, refused.ID); n != 0 {
		t.Errorf("the refused link left %d keyed requests, want none", n)
	}
	if len(*posted) != 2 || !strings.Contains((*posted)[1], server.CodeLinkNotRead) {
		t.Errorf("the refusals posted %q, want one notification for each, naming the link's refusal", *posted)
	}
	if _, err := runCLI(t, "captures", "held", "drop", refused.ID); err != nil {
		t.Errorf("held drop of the refused link failed: %v", err)
	}
	if left, err := heldAnswer(t, "captures", "held", "list"); err != nil || len(left.Captures) != 0 {
		t.Errorf("after the drop, held list answered %s, %v, want nothing held", jsonOf(left), err)
	}
}
