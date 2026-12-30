package cmd

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/qualitygate"
	"github.com/datapointchris/ingestion/redditexport"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

// threadDestinations label the reading list for links, the fleet's inbox for
// fleet work, and a patterns destination.
const threadDestinations = "destinations:\n" +
	"  - name: life-articles\n    side: personal\n    default_for_side: true\n" +
	"    capture_label: {name: link, key: l, help: a page for the reading list, list: articles}\n" +
	"  - name: work-inbox\n    side: fleet\n    default_for_side: true\n" +
	"    capture_label: {name: fleet, key: f, help: work for the fleet}\n" +
	"  - name: patterns\n    side: personal\n" +
	"    capture_label: {name: pattern, key: t, help: a note on the day, list: patterns}\n"

// redditThread is a reddit-thread export of one self post, as the capture app
// writes it at exportedAt.
func redditThread(fullname, exportedAt string) string {
	post := `{"kind":"t3","data":{"name":"` + fullname + `","author":"op","subreddit":"golang","title":"A thread","selftext":"Its body",` +
		`"is_self":true,"created_utc":1562872000.0,"permalink":"/r/golang/comments/` + fullname[3:] + `/a_thread/"}}`
	return `{"kind":"reddit-thread","exporter":"capture-app","complete":true,"exported_at":"` + exportedAt + `","fullname":"` + fullname +
		`","listing":[{"data":{"children":[` + post + `]}},{"data":{"children":[]}}]}`
}

// captureContext is the moment that the capture app shares each thread in.
const captureContext = `{"app":"capture","shared_from":"reddit"}`

// threadPush is a push body that carries export through the phone connector,
// with captureContext, under label where it is not empty.
func threadPush(export, label string) []byte {
	body := `{"connector":"phone","context":` + captureContext + `,"reddit_export":` + export
	if label != "" {
		body += `,"label":"` + label + `"`
	}
	return []byte(body + "}")
}

// pushedThread is the keys of the save and its export that a thread's push
// answered, in that order, each outside.
func pushedThread(t *testing.T, raw []byte) (save, export string, created bool) {
	t.Helper()
	holdsTo(t, raw, "push.schema.json")
	var answer server.PushAnswer
	if err := json.Unmarshal(raw, &answer); err != nil || len(answer.Items) != 2 ||
		!strings.HasPrefix(answer.Items[0].Key, "reddit/") || answer.Items[0].Zone != store.Outside || answer.Items[1].Zone != store.Outside {
		t.Fatalf("the thread's push answered %s, want its save under reddit/ and then its export, both outside", raw)
	}
	return answer.Items[0].Key, answer.Items[1].Key, answer.Items[0].Created
}

// Each label that the capture app offers places a pushed thread where it
// places a link: link on the reading list, fleet on the fleet's inbox and
// pattern on patterns, each by its tag on the save's sighting, which keeps the
// capture's context. A thread under
// no label waits on the gate, which no tag outranks, and the gate's unsure
// side leaves it in review. The export that carries each thread holds no
// label. A second share of a thread lands no second save and keeps the first
// share's bytes, and its sighting names the second share's export.
func TestEachLabelPlacesAPushedRedditThreadWhereItPlacesALink(t *testing.T) {
	p := newGatedPipeline(t, exampleSetWith(t, threadDestinations))
	phone := phoneClient(t, p)
	items := p.api.URL + "/api/v1/items"
	rows := []struct {
		label, destination string
	}{{"link", "life-articles"}, {"fleet", "work-inbox"}, {"pattern", "patterns"}, {"", ""}}
	keys := make([]string, len(rows))
	for i, row := range rows {
		status, raw := send(t, phone, http.MethodPost, items, fmt.Sprintf("thread-%d", i), threadPush(redditThread(fmt.Sprintf("t3_th%d", i), "2026-12-27T10:00:00Z"), row.label))
		if status != http.StatusCreated {
			t.Fatalf("the thread's push under %q answered %d %s, want 201", row.label, status, raw)
		}
		keys[i], _, _ = pushedThread(t, raw)
		tags := "[]"
		if row.label != "" {
			tags = `["` + row.label + `"]`
		}
		if n := p.count(t, `SELECT count(*) FROM items i JOIN sightings s ON s.item_key = i.key JOIN items e ON e.key = i.parent_key
			WHERE i.key = $1 AND i.media_type = $2 AND s.connector = 'phone' AND s.tags = $3 AND s.context = $4 AND e.media_type = $5`,
			keys[i], redditexport.MediaTypeSave, tags, captureContext, redditexport.MediaTypeExport); n != 1 {
			t.Errorf("%d saves under %s hold the label %q and the context on the phone's sighting with their export as parent, want 1", n, keys[i], row.label)
		}
	}
	if n := p.count(t, `SELECT count(*) FROM items i JOIN sightings s ON s.item_key = i.key WHERE i.media_type = $1 AND s.tags != '[]'`,
		redditexport.MediaTypeExport); n != 0 {
		t.Errorf("%d exports hold a tag, want none, because the label places the save alone", n)
	}

	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)
	stand := newStandInDispatch(t, p.provider)
	stand.answer = func(string) map[string]any { return judged(qualitygate.AnswerPass, 0.9, connectors.SidePersonal, 0.3) }
	p.run(t, p.qualityGate(t, stand.models(t)))
	for i, row := range rows {
		_, side, _ := p.decisions(t, keys[i])
		if row.destination == "" {
			queue, err := p.st.ReviewQueue(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if side.DecidedBy == route.ByTag || !slices.ContainsFunc(queue, func(w store.Waiting) bool { return w.Item.Key == keys[i] }) {
				t.Errorf("the thread under no label is %s by %s, want it waiting in review", side.Verdict, side.DecidedBy)
			}
			continue
		}
		if side.DecidedBy != route.ByTag || side.Destination == nil || *side.Destination != row.destination {
			t.Errorf("the thread under %s is placed on %v by %s, want %s by its tag", row.label, side.Destination, side.DecidedBy, row.destination)
		}
	}

	first, _, err := p.st.ItemRow(t.Context(), keys[0])
	if err != nil {
		t.Fatal(err)
	}
	status, raw := send(t, phone, http.MethodPost, items, "thread-again", threadPush(redditThread("t3_th0", "2026-12-28T08:00:00Z"), "link"))
	if status != http.StatusCreated {
		t.Fatalf("the second share answered %d %s, want 201", status, raw)
	}
	again, export, created := pushedThread(t, raw)
	held, _, err := p.st.ItemRow(t.Context(), keys[0])
	if err != nil {
		t.Fatal(err)
	}
	if again != keys[0] || created || *held.BlobSHA256 != *first.BlobSHA256 ||
		p.count(t, `SELECT count(*) FROM items WHERE key = $1`, keys[0]) != 1 ||
		p.count(t, `SELECT count(*) FROM sightings WHERE item_key = $1 AND connector = 'phone' AND cursor_position = $2`, keys[0], export) != 1 {
		t.Errorf("the second share answered %s, want the one save %s, not created, keeping its first bytes, its sighting naming the export %s", raw, keys[0], export)
	}
}

// A thread's push lands its items in one write, so a push that stopped after
// its bytes reached the volume landed no item, and its retry lands the save
// and its export once. A retry under the same key answers the first answer,
// and one that changes the label answers 409. A body that is not one thread
// is refused and stores nothing. So is a thread whose save a dropped export
// landed with no thread, as the bookmarklet writes a thread that Reddit
// refused, because the save keeps its first bytes.
func TestAThreadPushLandsWholeOnceAndRefusesWhatIsNotOneThread(t *testing.T) {
	p := newGatedPipeline(t, exampleSetWith(t, threadDestinations))
	phone := phoneClient(t, p)
	items := p.api.URL + "/api/v1/items"
	export := redditThread("t3_once", "2026-12-27T10:00:00Z")
	if _, err := redditexport.Prepare(t.Context(), p.lander, redditexport.Drop{Connector: "phone", Name: "t3_once", Raw: []byte(export)}); err != nil {
		t.Fatal(err)
	}
	if n := p.count(t, `SELECT count(*) FROM items`); n != 0 {
		t.Fatalf("the store holds %d items once the bytes alone were kept, want none", n)
	}
	status, first := send(t, phone, http.MethodPost, items, "once", threadPush(export, "link"))
	if status != http.StatusCreated {
		t.Fatalf("the retry after the stop answered %d %s, want 201", status, first)
	}
	if status, again := send(t, phone, http.MethodPost, items, "once", threadPush(export, "link")); status != http.StatusOK || string(again) != string(first) {
		t.Errorf("a retry under the same key answered %d %s, want 200 with the first answer", status, again)
	}
	if status, raw := send(t, phone, http.MethodPost, items, "once", threadPush(export, "pattern")); status != http.StatusConflict {
		t.Errorf("a retry under another label answered %d %s, want 409", status, raw)
	}
	if saves, exports, answers := p.count(t, `SELECT count(*) FROM items WHERE key = 'reddit/t3_once'`),
		p.count(t, `SELECT count(*) FROM items WHERE media_type = $1`, redditexport.MediaTypeExport),
		p.count(t, `SELECT count(*) FROM keyed_requests WHERE idempotency_key = 'once'`); saves != 1 || exports != 1 || answers != 1 {
		t.Errorf("the store holds %d saves, %d exports and %d answers, want one each", saves, exports, answers)
	}

	post := redditSave("t3_aa1", "golang")
	child, _, _ := strings.Cut(post, `,"thread":`)
	bare, _, _ := strings.Cut(redditSave("t3_bare", "golang"), `,"thread":`)
	if _, err := redditexport.Land(t.Context(), p.lander, redditexport.Drop{
		Connector: "reddit-exports", Name: "bare", Raw: redditExport(bare + `,"thread":null,"thread_error":"HTTP 503"}`),
	}); err != nil {
		t.Fatal(err)
	}
	refused := []struct {
		name, body, code, says string
	}{
		{"an export that carries no save", `{"connector":"phone","reddit_export":` + string(redditExport()) + `}`, server.CodeInvalidRedditExport, ""},
		{
			"an export that carries two saves", `{"connector":"phone","reddit_export":` + string(redditExport(post, redditSave("t3_aa2", "golang"))) + `}`,
			server.CodeInvalidRedditExport, "2",
		},
		{
			"a save whose thread Reddit refused", `{"connector":"phone","reddit_export":` +
				string(redditExport(child+`,"thread":null,"thread_error":"403 Forbidden"}`)) + `}`,
			server.CodeInvalidRedditExport, "403 Forbidden",
		},
		{
			"an export that stopped partway", `{"connector":"phone","reddit_export":` +
				strings.Replace(redditThread("t3_aa3", "2026-12-27T10:00:00Z"), `"complete":true`, `"complete":false,"error":"rate limited"`, 1) + `}`,
			server.CodeInvalidRedditExport, "rate limited",
		},
		{
			"a thread beside a link", `{"connector":"phone","url":"https://example.com/a","reddit_export":` + redditThread("t3_aa4", "2026-12-27T10:00:00Z") + `}`,
			server.CodeInvalidBody, "",
		},
		{
			"a thread that names a destination", `{"connector":"phone","destination":"patterns","reddit_export":` + redditThread("t3_aa5", "2026-12-27T10:00:00Z") + `}`,
			server.CodeInvalidBody, "",
		},
		{
			"a thread whose save a dropped export landed with no thread", string(threadPush(redditThread("t3_bare", "2026-12-27T10:00:00Z"), "link")),
			server.CodeSaveHeldWithoutThread, "reddit/t3_bare",
		},
	}
	for i, c := range refused {
		status, raw := send(t, phone, http.MethodPost, items, fmt.Sprintf("refused-%d", i), []byte(c.body))
		var refusal server.Refusal
		if err := json.Unmarshal(raw, &refusal); err != nil || status/100 != 4 || refusal.Code != c.code || !strings.Contains(refusal.Message, c.says) {
			t.Errorf("%s answered %d %s, want %s saying %q", c.name, status, raw, c.code, c.says)
		}
	}
	if n := p.count(t, `SELECT count(*) FROM items`); n != 4 {
		t.Errorf("the store holds %d items after the refusals, want the first push's two and the drop's two", n)
	}
}

// A save taken from a stored export, with its thread, and pushed as the
// capture app pushes a thread, lands as dropping the stored export lands it:
// the same key, media type, zone, title, link, source time and bytes. It
// names no save and quotes no text, because a real export is outsider text.
func TestAThreadPushedFromAStoredExportLandsAsItsDropDoes(t *testing.T) {
	var file string
	var save redditexport.Save
	var e redditexport.Export
	var count int
	for _, path := range storedExportFiles(t) {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if e, err = redditexport.Parse(raw); err != nil || !e.Complete {
			continue
		}
		saves, err := e.Saves()
		if err != nil {
			continue
		}
		i := slices.IndexFunc(saves, func(s redditexport.Save) bool {
			_, err := redditexport.OneThread(oneSaveExport(t, e, s))
			return err == nil
		})
		if i >= 0 {
			file, save, count = path, saves[i], len(saves)
			break
		}
	}
	if file == "" {
		t.Fatalf("no stored export under %s holds a save with its thread", os.Getenv(redditExportsEnv))
	}
	key, err := save.Key()
	if err != nil {
		t.Fatal(err)
	}

	dropped := newGatedPipeline(t, exampleSetWith(t, threadDestinations))
	stored, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := redditexport.Land(t.Context(), dropped.lander, redditexport.Drop{Connector: "reddit-exports", Name: "stored", Raw: stored}); err != nil {
		t.Fatalf("the stored export failed to land: %v", errorClass(err))
	}
	pushed := newGatedPipeline(t, exampleSetWith(t, threadDestinations))
	status, raw := send(t, phoneClient(t, pushed), http.MethodPost, pushed.api.URL+"/api/v1/items", "stored-thread",
		threadPush(string(oneSaveExport(t, e, save)), "link"))
	if status != http.StatusCreated {
		t.Fatalf("the thread's push answered %d, want 201", status)
	}
	if got, _, _ := pushedThread(t, raw); got != key {
		t.Fatalf("the push landed another key than the save's")
	}
	want, _, err := dropped.st.ItemRow(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := pushed.st.ItemRow(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	same := func(a, b *string) bool { return (a == nil) == (b == nil) && (a == nil || *a == *b) }
	if got.MediaType != want.MediaType || got.Zone != want.Zone || !same(got.Title, want.Title) || !same(got.URL, want.URL) ||
		!same(got.SourceTS, want.SourceTS) || !same(got.BlobSHA256, want.BlobSHA256) || got.BlobSHA256 == nil {
		t.Errorf("the pushed save's row differs from the dropped save's in its media type, zone, title, link, source time or bytes")
	}
	t.Logf("one save of %d in a %s export pushed and dropped alike", count, e.Kind)
}

// oneSaveExport is a reddit-saved export of e that carries s alone, with the
// save's entry as e holds it.
func oneSaveExport(t *testing.T, e redditexport.Export, s redditexport.Save) []byte {
	t.Helper()
	at, err := json.Marshal(e.ExportedAt)
	if err != nil {
		t.Fatal(err)
	}
	return []byte(`{"kind":"reddit-saved","complete":true,"exported_at":` + string(at) + `,"items":[` + string(s.Bytes) + `]}`)
}
