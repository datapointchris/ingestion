package cmd

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/datapointchris/goapiauth/authtest"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/deliver"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/topics"
)

// fleetCapturesClient is the service client that a worker files captures to
// the stand-in fleet as, with fleetCapturesSecret.
const (
	fleetCapturesClient = "fleet-svc-ingestion-captures"
	fleetCapturesSecret = "fleet-captures-secret"
)

// fleetCaptureDestinations add fleet-captures, the fleet side's destination
// labeled fleet, whose deliverer files each capture in fleet's inbox.
var fleetCaptureDestinations = strings.Replace(captureDestinations, "marks:\n",
	"  - name: fleet-captures\n    side: fleet\n    deliverer: fleet-captures\n"+
		"    capture_label: {name: fleet, key: f, help: a bug or an idea for the fleet}\nmarks:\n", 1)

// recordedCaptureContext is what `fleet inbox capture --print-context` printed
// on a desk, with its intent, its now mark and its screenshot's hash beside it.
const recordedCaptureContext = `{"at":"2026-12-27T14:41:09.187286Z","cwd":"/home/person/code/example","cwd_from":"tmux",` +
	`"pane":{"path":"/home/person/code/example","command":"fleet","session":"work","window_index":"2","window":"example"},` +
	`"repo":"example","checkout":"/home/person/code/example","branch":"main","commit":"0123456789abcdef0123456789abcdef01234567",` +
	`"commands":[{"time":"2026-12-25 11:49:50","exit":"-1","duration":"0s","dir":"/home/person/code/example","command":"go test ./..."}],` +
	`"commands_from":"session","window":{"app":"ghostty"},"claude_session":"00000000-0000-4000-8000-000000000000",` +
	`"theme":{"schema_version":1,"id":"flexoki-moon-purple","display_name":"Flexoki Moon Purple","neovim_colorscheme_name":"flexoki-moon-purple"},` +
	`"font":{"schema_version":1,"family":"Hack Nerd Font","size":17,"applied_at":"2026-12-27T09:00:26Z","trigger":"schedule"},` +
	`"desk":"studio","intent":"bug","now":true,"screen_sha256":"9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"}`

// standInFleet answers fleet's POST /api/v1/inbox/captures, whose body is
// fleet's capture, inbox-capture.schema.json, with text beside it. It admits a
// service token whose scp holds fleet.inbox.capture, and refuses any body
// whose fields beside text the copy of that schema refuses. A body needs an
// Idempotency-Key, its text and its at. A key already held answers 200 with
// its row where the body matches, and 409 key_filed_another_body otherwise. A
// new key files a row as the body's desk, else as ingestion, and answers 201.
type standInFleet struct {
	*httptest.Server
	mu sync.Mutex
	// posts holds each post's Idempotency-Key and body in the order they came.
	posts []fleetPost
	// filed holds each row's answer and body by its Idempotency-Key.
	filed map[string]fleetRow
	// failing counts the posts that answer 503 first.
	failing int
}

type fleetPost struct {
	key  string
	body map[string]any
}

type fleetRow struct {
	answer map[string]any
	body   string
}

func newStandInFleet(t *testing.T, provider *authtest.Provider) *standInFleet {
	t.Helper()
	provider.Register(fleetCapturesClient, fleetCapturesSecret, deliver.FleetCapturesScopes...)
	verifier := provider.Verifier(t, "fleet-cli-", "fleet-svc-")
	capture := fleetCaptureSchema(t)
	f := &standInFleet{filed: map[string]fleetRow{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/inbox/captures", func(w http.ResponseWriter, r *http.Request) {
		token, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		caller, err := verifier.Verify(r.Context(), token)
		if !bearer || err != nil || !caller.Service || !slices.Contains(caller.Scopes, "fleet.inbox.capture") {
			writeFleet(w, http.StatusForbidden, map[string]any{"error": "Forbidden", "message": "this token files no capture"})
			return
		}
		key := r.Header.Get("Idempotency-Key")
		if key == "" {
			writeFleet(w, http.StatusBadRequest, map[string]any{"error": "Bad Request", "message": "a capture carries an Idempotency-Key header"})
			return
		}
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		var body map[string]any
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Error(err)
			return
		}
		text, _ := body["text"].(string)
		if strings.TrimSpace(text) == "" || body["at"] == nil {
			writeFleet(w, http.StatusUnprocessableEntity, map[string]any{"error": "Unprocessable Entity", "message": "a capture needs its text and its at"})
			return
		}
		context := maps.Clone(body)
		delete(context, "text")
		if err := capture.Validate(context); err != nil {
			writeFleet(w, http.StatusUnprocessableEntity, map[string]any{"error": "Unprocessable Entity", "message": err.Error()})
			return
		}
		desk, _ := body["desk"].(string)
		f.mu.Lock()
		defer f.mu.Unlock()
		f.posts = append(f.posts, fleetPost{key: key, body: body})
		if f.failing > 0 {
			f.failing--
			writeFleet(w, http.StatusServiceUnavailable, map[string]any{"error": "Service Unavailable", "message": "the daemon is starting"})
			return
		}
		canonical, err := json.Marshal(body)
		if err != nil {
			t.Error(err)
			return
		}
		if held, ok := f.filed[key]; ok {
			if held.body != string(canonical) {
				writeFleet(w, http.StatusConflict, map[string]any{
					"error": "Conflict", "code": "key_filed_another_body", "message": "this key already filed another body, so nothing was filed",
				})
				return
			}
			writeFleet(w, http.StatusOK, held.answer)
			return
		}
		priority := "medium"
		if now, _ := body["now"].(bool); now {
			priority = "urgent"
		}
		n := len(f.filed) + 1
		answer := map[string]any{
			"schema_version": 1, "id": fmt.Sprintf("row-%d", n), "key": fmt.Sprintf("capture/%d", n),
			"title": strings.SplitN(text, "\n", 2)[0], "machine": cmp.Or(desk, "ingestion"), "priority": priority,
		}
		f.filed[key] = fleetRow{answer: answer, body: string(canonical)}
		writeFleet(w, http.StatusCreated, answer)
	})
	f.Server = httptest.NewServer(mux)
	t.Cleanup(f.Close)
	return f
}

func writeFleet(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// fleetCaptureSchema is fleet's capture, from the byte copy of
// inbox/inbox-capture.schema.json in deliver/testdata.
func fleetCaptureSchema(t *testing.T) *jsonschema.Schema {
	t.Helper()
	copied, err := os.ReadFile(mustAbs(t, "../deliver/testdata/inbox-capture.schema.json"))
	if err != nil {
		t.Fatal(err)
	}
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(copied))
	if err != nil {
		t.Fatal(err)
	}
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	const id = "urn:fleet:inbox:capture:v1"
	if err := compiler.AddResource(id, document); err != nil {
		t.Fatal(err)
	}
	return compiler.MustCompile(id)
}

// A typed note labeled fleet, pushed with the context that a desk printed,
// splits into one topic. The tag rung places the topic on fleet-captures, and
// the read gate reads it as is. The deliverer posts the topic's words to
// fleet's captures route with each field of the context: its desk, its intent,
// its now mark and its screenshot's hash. Its at is the note's source time,
// and fleet's schema admits the body. A first post that fleet answers 503
// tries again with the same Idempotency-Key and the same body. The delivery
// then keeps the key of the row that fleet filed as the desk.
func TestATypedFleetCaptureReachesFleetsCapturesRouteWithItsContextItsIntentAndItsNowMark(t *testing.T) {
	dir := exampleSetWith(t, fleetCaptureDestinations)
	if err := os.WriteFile(filepath.Join(dir, connectors.ConnectorsDir, "desk-capture.yml"), []byte(deskCaptureConnector), 0o600); err != nil {
		t.Fatal(err)
	}
	p := newGatedPipeline(t, dir)
	fleet := newStandInFleet(t, p.provider)
	phone := phoneClient(t, p)

	const written = "2026-12-27T14:41:09.187Z"
	note := []byte(`{"connector": "desk-capture", "text": "# The push fails on studio\nIt failed twice with a 503.", "label": "fleet", ` +
		`"context": ` + recordedCaptureContext + `, "recorded_at": "` + written + `"}`)
	status, raw := send(t, phone, http.MethodPost, p.api.URL+"/api/v1/items", "fleet-note-1", note)
	if status != http.StatusCreated {
		t.Fatalf("the note's push answered %d %s, want 201", status, raw)
	}
	capture := pushedKey(t, raw)
	parsers, err := extract.NewRegistry(extract.MarkdownSections)
	if err != nil {
		t.Fatal(err)
	}
	if parsed, scanned := p.parse(t, parsers), p.scanFindingNothing(t); parsed != 1 || scanned != 1 {
		t.Fatalf("%d parses and %d scans ran, want the note's", parsed, scanned)
	}
	stand := newStandInDispatch(t, p.provider)
	stand.answer = func(string) map[string]any {
		return map[string]any{"topics": []any{map[string]any{
			"first_unit": 1, "last_unit": 1, "title": "The push fails on studio", "idea": "The push failed twice.",
			"guess": map[string]any{"label": "fleet", "confidence": 0.9}, "mood": map[string]any{"valence": -0.3, "arousal": 0.4},
		}}}
	}
	p.run(t, p.modelHandler(t, stand.models(t), topics.Capability))
	if scanned := p.scanFindingNothing(t); scanned != 1 {
		t.Fatalf("%d scans ran, want the topic's", scanned)
	}
	part := capture + "#1"
	if _, side, read := p.decisions(t, part); side.DecidedBy != route.ByTag || text(side.Destination) != "fleet-captures" || read.Verdict != connectors.ReadAsIs {
		t.Fatalf("the topic is placed on %s by %s and read %s, want fleet-captures by its tag, read as is", text(side.Destination), side.DecidedBy, read.Verdict)
	}

	fleet.failing = 1
	deliverer := p.delivererHandler(t, deliver.FleetCaptures, fleet.URL, fleetCapturesClient, fleetCapturesSecret)
	if ran := p.run(t, deliverer); ran != 1 {
		t.Fatalf("%d deliveries ran, want the topic's first", ran)
	}
	p.advance(time.Hour)
	if ran := p.run(t, deliverer); ran != 1 {
		t.Fatalf("%d deliveries ran after the backoff, want the topic's retry", ran)
	}

	if len(fleet.posts) != 2 || fleet.posts[0].key != deliver.FleetCaptureIdempotencyKey(part) ||
		fleet.posts[1].key != fleet.posts[0].key || !reflect.DeepEqual(fleet.posts[0].body, fleet.posts[1].body) {
		t.Fatalf("fleet took %d posts, %v, want two of one body under %s", len(fleet.posts), fleet.posts, deliver.FleetCaptureIdempotencyKey(part))
	}
	var want map[string]any
	if err := json.Unmarshal([]byte(recordedCaptureContext), &want); err != nil {
		t.Fatal(err)
	}
	want["text"] = p.readParse(t, part, "").Text
	want["at"] = written
	if got := fleet.posts[1].body; !reflect.DeepEqual(got, want) {
		t.Errorf("fleet took %s, want %s", jsonOf(got), jsonOf(want))
	}
	if words, _ := want["text"].(string); !strings.Contains(words, "It failed twice with a 503.") {
		t.Errorf("the capture's text is %q, want the topic's words", want["text"])
	}
	shown := p.shown(t, part)
	if len(shown.Deliveries) != 1 || shown.Deliveries[0].Outcome != store.DeliveryDelivered ||
		text(shown.Deliveries[0].DestinationID) != "capture/1" || shown.Deliveries[0].Attempts != 2 {
		t.Errorf("the topic's deliveries are %s, want one delivered as capture/1 after two attempts", jsonOf(shown.Deliveries))
	}
}

// A person runs `ingestion review place <key> fleet-captures` on a typed note
// before its parse is done, as on a memo that waits on its transcript. The
// note was pushed with no context, as the phone's memo is. The delivery waits
// for a parse, and items show says why. The parse's own write then queues
// it, and the deliverer posts the note's words and its at alone.
func TestACapturePlacedOnFleetCapturesBeforeItsParseReachesFleetOnceTheParseIsDone(t *testing.T) {
	dir := exampleSetWith(t, fleetCaptureDestinations)
	if err := os.WriteFile(filepath.Join(dir, connectors.ConnectorsDir, "desk-capture.yml"), []byte(deskCaptureConnector), 0o600); err != nil {
		t.Fatal(err)
	}
	p := newGatedPipeline(t, dir)
	fleet := newStandInFleet(t, p.provider)
	phone := phoneClient(t, p)

	const written = "2026-12-27T15:02:11.000Z"
	note := []byte(`{"connector": "desk-capture", "text": "The waybar buttons are unreadable.", "recorded_at": "` + written + `"}`)
	status, raw := send(t, phone, http.MethodPost, p.api.URL+"/api/v1/items", "fleet-note-2", note)
	if status != http.StatusCreated {
		t.Fatalf("the note's push answered %d %s, want 201", status, raw)
	}
	capture := pushedKey(t, raw)
	if out, err := placeOnDestination(t, p, capture, "fleet-captures"); err != nil {
		t.Fatalf("place the note on fleet-captures: %s %v", out, err)
	}
	deliverer := p.delivererHandler(t, deliver.FleetCaptures, fleet.URL, fleetCapturesClient, fleetCapturesSecret)
	if ran := p.run(t, deliverer); ran != 0 {
		t.Fatalf("%d deliveries ran before the note's parse, want none", ran)
	}
	if waits := p.shown(t, capture).Undelivered; waits == nil || waits.Reason != connectors.UndeliveredCaptureUnparsed {
		t.Errorf("items show says the note reaches no deliverer because %s, want %s", jsonOf(waits), connectors.UndeliveredCaptureUnparsed)
	}

	parsers, err := extract.NewRegistry(extract.MarkdownSections)
	if err != nil {
		t.Fatal(err)
	}
	if parsed := p.parse(t, parsers); parsed != 1 {
		t.Fatalf("%d parses ran, want the note's", parsed)
	}
	if ran := p.run(t, deliverer); ran != 1 {
		t.Fatalf("%d deliveries ran once the note was parsed, want its one", ran)
	}
	want := map[string]any{"text": p.readParse(t, capture, "").Text, "at": written}
	if len(fleet.posts) != 1 || !reflect.DeepEqual(fleet.posts[0].body, want) {
		t.Errorf("fleet took %s, want one post of %s", jsonOf(fleet.posts), jsonOf(want))
	}
	if shown := p.shown(t, capture); len(shown.Deliveries) != 1 || shown.Deliveries[0].Outcome != store.DeliveryDelivered || shown.Undelivered != nil {
		t.Errorf("the note's deliveries are %s, waiting on %s, want one delivered", jsonOf(shown.Deliveries), jsonOf(shown.Undelivered))
	}
}
