package cmd

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/oauth2/clientcredentials"

	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

// studioClient is the service client that studio's desk worker signs in as.
const studioClient = "ingestion-svc-worker-studio"

// deskClient registers the desk's service client, which holds the task scope,
// and answers a worker client under its token.
func deskClient(t *testing.T, p *pipeline) *worker.Client {
	t.Helper()
	p.provider.Register(studioClient, "studio-secret", server.ScopeTasksClaim)
	return worker.NewClient(p.api.URL, (&clientcredentials.Config{
		ClientID: studioClient, ClientSecret: "studio-secret", TokenURL: p.provider.URL + "/token", Scopes: []string{server.ScopeTasksClaim},
	}).Client(t.Context()))
}

// writeProgram writes script as an executable program in a directory of its
// own, and answers its path.
func writeProgram(t *testing.T, script string) string {
	t.Helper()
	program := filepath.Join(t.TempDir(), "audio-whisper")
	if err := os.WriteFile(program, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return program
}

// heard is what the stand-in transcribers hear of a desk's memo.
var heard = extract.TranscriptInfo{Language: "en", LanguageProbability: 0.97, DurationMs: 2000, VoicedMs: 2000}

// A recording waits for a desk, and the k3s worker takes it after
// claim_after. The k3s worker's claim leases nothing while the memo is fresh.
// The desk's worker, signed in as a client of its own, leases it at once. Its
// transcriber crashes, so the desk hands the task back, naming its client,
// and gives the claim's attempt back. The desk's next claim leases nothing.
// A person's tasks retry clears the decline, so the desk leases the task
// again, and declines it again. The k3s worker's claim leases nothing until
// the memo has waited claim_after since it was queued. The k3s worker then
// takes it and transcribes it.
func TestARecordingWaitsForADeskAndTheK3sWorkerTakesItAfterClaimAfter(t *testing.T) {
	ctx := t.Context()
	p := newGatedPipeline(t, mustAbs(t, "../examples/declarations"))
	memo := m4aMemo("desk")
	status, raw := send(t, p.person, http.MethodPost, p.api.URL+"/api/v1/items?connector=phone", "desk-1", memo)
	if status != http.StatusCreated {
		t.Fatalf("the memo's push answered %d %s, want 201", status, raw)
	}
	key := pushedKey(t, raw)
	capability := extract.Capability(extract.AudioWhisper)
	k3sClaim := func() []server.LeasedTask {
		t.Helper()
		answer, err := p.worker.Claim(ctx, server.ClaimRequest{
			WorkerID: "k3s", Capabilities: []string{capability}, Version: "test", Max: 5, LeaseSeconds: 60,
			ClaimAfter: map[string]int{capability: int((15 * time.Minute).Seconds())},
		})
		if err != nil {
			t.Fatal(err)
		}
		return answer.Tasks
	}
	if leased := k3sClaim(); len(leased) != 0 {
		t.Fatalf("the k3s worker leased %d tasks of a fresh memo, want none before claim_after", len(leased))
	}

	desk := deskClient(t, p)
	crashed := extract.ImageTranscriber
	crashed.Command = []string{writeProgram(t, "#!/bin/sh\necho 'the GPU went away' >&2\nexit 1\n")}
	crashing, err := extract.NewRegistry(extract.AudioWhisperBy(crashed))
	if err != nil {
		t.Fatal(err)
	}
	deskCtx, stopDesk := context.WithCancel(ctx)
	defer stopDesk()
	ran := make(chan error, 1)
	go func() {
		ran <- worker.Run(deskCtx, desk, worker.Config{
			ID: "studio-1", Version: "test", Slots: 1, Lease: time.Minute, Poll: 20 * time.Millisecond, HandsBackFailures: true, Log: quiet,
		}, crashing.Handlers(desk, noPages, quiet)...)
	}()
	for deadline := time.Now().Add(20 * time.Second); p.count(t,
		`SELECT count(*) FROM tasks WHERE item_key = $1 AND capability = $2 AND declined_by != '[]'`, key, capability) == 0; {
		if time.Now().After(deadline) {
			t.Fatal("the desk's worker did not hand its failed transcription back")
		}
		time.Sleep(20 * time.Millisecond)
	}
	stopDesk()
	if err := <-ran; err != nil {
		t.Fatal(err)
	}
	for _, task := range p.tasks(t) {
		if task.Capability == capability && text(task.ItemKey) == key &&
			(task.State != store.TaskQueued || !slices.Equal(task.DeclinedBy, []string{studioClient}) || task.Attempts != 0 || !task.HasError) {
			t.Errorf("the declined task is %s, declined by %q, after %d attempts, keeping an error %t, want queued, declined by %s, after none, keeping one",
				task.State, task.DeclinedBy, task.Attempts, task.HasError, studioClient)
		}
	}
	if answer, err := desk.Claim(ctx, server.ClaimRequest{
		WorkerID: "studio-2", Capabilities: []string{capability}, Version: "test", Max: 5, LeaseSeconds: 60,
	}); err != nil || len(answer.Tasks) != 0 {
		t.Errorf("the desk's next claim leased %d tasks, %v, want none of the task it declined", len(answer.Tasks), err)
	}

	// A person repairs the desk and runs tasks retry on the declined task.
	declined := func() server.TaskView {
		t.Helper()
		for _, task := range p.tasks(t) {
			if task.Capability == capability && text(task.ItemKey) == key {
				return task
			}
		}
		t.Fatal("the memo has no parse task")
		return server.TaskView{}
	}
	if _, err := runCLI(t, "tasks", "retry", declined().ID, "--config", p.config); err != nil {
		t.Fatal(err)
	}
	if task := declined(); task.State != store.TaskQueued || len(task.DeclinedBy) != 0 {
		t.Errorf("tasks retry left the declined task %s, declined by %q, want queued with no declines", task.State, task.DeclinedBy)
	}
	again, err := desk.Claim(ctx, server.ClaimRequest{
		WorkerID: "studio-3", Capabilities: []string{capability}, Version: "test", Max: 5, LeaseSeconds: 60,
	})
	if err != nil || len(again.Tasks) != 1 {
		t.Fatalf("the desk's claim after tasks retry leased %d tasks, %v, want the task it declined", len(again.Tasks), err)
	}
	if err := desk.Report(ctx, again.Tasks[0].ID, server.ReportRequest{
		Token: again.Tasks[0].LeaseToken, TaskResult: worker.Result{Outcome: server.OutcomeDeclined},
	}); err != nil {
		t.Fatal(err)
	}
	if leased := k3sClaim(); len(leased) != 0 {
		t.Errorf("the k3s worker leased %d tasks before claim_after passed, want none", len(leased))
	}

	p.advance(15 * time.Minute)
	leased := k3sClaim()
	if len(leased) != 1 {
		t.Fatalf("the k3s worker leased %d tasks once claim_after passed, want the memo's parse", len(leased))
	}
	whisper := extract.ImageTranscriber
	whisper.Command = []string{fakeTranscriber(t, memo, heard, []extract.Segment{{StartMs: 0, DurationMs: 2000, Text: "heard at last"}})}
	transcribing, err := extract.NewRegistry(extract.AudioWhisperBy(whisper))
	if err != nil {
		t.Fatal(err)
	}
	result := transcribing.Handlers(p.worker, noPages, quiet)[0].Run(ctx, leased[0])
	if err := p.worker.Report(ctx, leased[0].ID, server.ReportRequest{Token: leased[0].LeaseToken, TaskResult: result}); err != nil {
		t.Fatal(err)
	}
	if got := units(p.readParse(t, key, "").Units); !slices.Equal(got, []string{"00:00–00:02: heard at last"}) {
		t.Errorf("the k3s worker's parse holds %q, want the memo's one segment", got)
	}
}

// A desk's worker signs in with the secret in its client_secret_file where
// INGESTION_CLIENT_SECRET is unset, and leases only the capability that its
// config lists. Each parse names the version that its transcriber's
// --describe builds. It refuses to start on a capability that no handler
// holds, and on a secret file that its group may open.
func TestADesksWorkerSignsInWithItsSecretFileAndLeasesTheListedCapabilityAlone(t *testing.T) {
	t.Setenv(clientSecretEnv, "")
	p := newGatedPipeline(t, mustAbs(t, "../examples/declarations"))
	p.provider.Register(studioClient, "studio-secret", server.ScopeTasksClaim)
	dir := t.TempDir()
	secretFile := filepath.Join(dir, "client-secret")
	if err := os.WriteFile(secretFile, []byte("studio-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	memo := m4aMemo("studio")
	transcriber := fakeTranscriber(t, memo, heard, []extract.Segment{{StartMs: 0, DurationMs: 2000, Text: "on the desk"}})
	described := writeProgram(t, "#!/bin/sh\nif [ \"$1\" = --describe ]; then\n"+
		`echo '{"revision": 1, "engine": "mlx-whisper", "library_version": "0.4.3", "model": "whisper-large-v3-turbo",`+
		` "pins": ["mlx-whisper==0.4.3", "ffmpeg 8.0.1"], "pins_digest": "0123456789ab", "ffmpeg_version": "8.0.1"}'`+
		"\n  exit 0\nfi\nexec '"+transcriber+"'\n")
	config := filepath.Join(dir, "config.toml")
	writeConfig := func(capabilities string) {
		t.Helper()
		body := `api = "` + p.api.URL + `"` + "\n" + `issuer = "` + p.provider.URL + `"` + "\n" + `client_id = "` + studioClient + `"` + "\n" +
			"[worker]\n" + `poll = "20ms"` + "\n" + "capabilities = " + capabilities + "\n" + `client_secret_file = "` + secretFile + `"` + "\n" +
			"[worker.whisper]\n" + `command = ["` + described + `"]` + "\n"
		if err := os.WriteFile(config, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeConfig(`["parse:audio-whisper"]`)
	status, raw := send(t, p.person, http.MethodPost, p.api.URL+"/api/v1/items?connector=phone", "studio-1", memo)
	if status != http.StatusCreated {
		t.Fatalf("the memo's push answered %d %s, want 201", status, raw)
	}
	key := pushedKey(t, raw)

	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	ran := make(chan error, 1)
	go func() { ran <- workerRun(ctx, config, quiet) }()
	version := "1+mlx-whisper-0.4.3-whisper-large-v3-turbo-0123456789ab-ffmpeg-8.0.1"
	for deadline := time.Now().Add(20 * time.Second); p.count(t,
		`SELECT count(*) FROM outputs WHERE item_key = $1 AND stage = 'parse' AND producer_version = $2 AND state = 'done'`, key, version) == 0; {
		if time.Now().After(deadline) {
			stop()
			t.Fatalf("the desk's worker wrote no parse of version %s, and it ended %v", version, <-ran)
		}
		time.Sleep(20 * time.Millisecond)
	}
	stop()
	if err := <-ran; err != nil {
		t.Fatal(err)
	}
	if n := p.count(t, `SELECT count(*) FROM workers WHERE capabilities = '["parse:audio-whisper"]'`); n != 1 {
		t.Errorf("%d workers claimed parse:audio-whisper alone, want the desk's", n)
	}

	refused, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	writeConfig(`["parse:audio-whisper", "parse:no-such-extractor"]`)
	if err := workerRun(refused, config, quiet); err == nil || !strings.Contains(err.Error(), "parse:no-such-extractor") {
		t.Errorf("a worker listing a capability that no handler holds ended %v, want a refusal naming it", err)
	}
	writeConfig(`["parse:audio-whisper"]`)
	if err := os.Chmod(secretFile, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := workerRun(refused, config, quiet); err == nil || !strings.Contains(err.Error(), "0640") {
		t.Errorf("a worker whose secret file its group may open ended %v, want a refusal naming its mode", err)
	}
}
