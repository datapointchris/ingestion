package cmd

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/handover"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

// captureDestinations label the reading list for links and a patterns
// destination for typed patterns, and declare the psyche mark.
const captureDestinations = "destinations:\n" +
	"  - name: life-articles\n    side: personal\n    default_for_side: true\n" +
	"    capture_label: {name: link, key: l, help: a page for the reading list, list: articles}\n" +
	"  - name: work-inbox\n    side: fleet\n    default_for_side: true\n" +
	"  - name: patterns\n    side: personal\n" +
	"    capture_label: {name: pattern, key: t, help: a note on the day, list: patterns}\n" +
	"marks:\n  - name: psyche\n    key: m\n    list: psyche\n"

// deskCaptureConnector is the push connector that a desk's captures land
// through, which reads each item it lands as is.
const deskCaptureConnector = "name: desk-capture\nmode: push\nsource: desk-captures\ndue_interval: 30d\nread_rule: as-is\ntags: []\n"

// The label list, read under the push scope alone, names each label and mark
// of the set in force. A typed note pushed under the pattern label lands as
// the owner's markdown under note/, tagged with its label and its marks, with
// its context kept whole on its sighting and recorded_at as its source time.
// Once it parses and scans, the tag rung places it on patterns, and its
// connector reads it as is. A retry answers the first landing, and one that
// changes the label answers 409. A note under a label that the set does not
// declare lands with that tag and waits in review. A memo carries its label
// and marks in the query and its context in Capture-Context.
func TestATypedPatternCaptureLandsPlaced(t *testing.T) {
	dir := exampleSetWith(t, captureDestinations)
	if err := os.WriteFile(filepath.Join(dir, connectors.ConnectorsDir, "desk-capture.yml"), []byte(deskCaptureConnector), 0o600); err != nil {
		t.Fatal(err)
	}
	p := newGatedPipeline(t, dir)
	phone := phoneClient(t, p)

	status, raw := send(t, phone, http.MethodGet, p.api.URL+"/api/v1/captures/labels", "", nil)
	if status != http.StatusOK {
		t.Fatalf("the label list answered %d %s, want 200 under the push scope", status, raw)
	}
	holdsTo(t, raw, "capture-labels.schema.json")
	var labels server.CaptureLabelsAnswer
	if err := json.Unmarshal(raw, &labels); err != nil {
		t.Fatal(err)
	}
	wantLabels := []server.CaptureLabelView{
		{Name: "link", Key: "l", Help: "a page for the reading list", Destination: "life-articles", Side: "personal", List: "articles"},
		{Name: "pattern", Key: "t", Help: "a note on the day", Destination: "patterns", Side: "personal", List: "patterns"},
	}
	if !reflect.DeepEqual(labels.Labels, wantLabels) || !reflect.DeepEqual(labels.Marks, []server.CaptureMarkView{{Name: "psyche", Key: "m", List: "psyche"}}) ||
		labels.Commit == nil || *labels.Commit != "test" {
		t.Errorf("the label list answered %s, want link and pattern, the psyche mark, and commit test", raw)
	}

	items := p.api.URL + "/api/v1/items"
	const context = `{"commands":["git status"],"window":{"class":"ghostty","title":"~/code"}}`
	note := func(label string) []byte {
		return []byte(`{"connector": "desk-capture", "text": "# Tuesday\nA good day.\n\n# Later\nA walk.", "label": "` + label +
			`", "marks": ["psyche"], "context": ` + context + `, "recorded_at": "2026-12-26T21:14:00-05:00"}`)
	}
	status, first := send(t, phone, http.MethodPost, items, "note-1", note("pattern"))
	if status != http.StatusCreated {
		t.Fatalf("the note's push answered %d %s, want 201", status, first)
	}
	holdsTo(t, first, "push.schema.json")
	key := pushedKey(t, first)
	written, _ := time.Parse(time.RFC3339, "2026-12-26T21:14:00-05:00")
	if n := p.count(t, `SELECT count(*) FROM items i JOIN sightings s ON s.item_key = i.key
		WHERE i.key = ? AND i.key LIKE 'note/%' AND i.zone = 'owner' AND i.media_type = ? AND i.source_ts = ?
		AND s.connector = 'desk-capture' AND s.tags = '["pattern","psyche"]' AND s.context = ?`,
		key, store.MediaTypeMarkdown, store.Stamp(written), context); n != 1 {
		t.Errorf("%d owner notes under %s hold the label and mark as tags, the context and the source time, want 1", n, key)
	}
	if status, again := send(t, phone, http.MethodPost, items, "note-1", note("pattern")); status != http.StatusOK || string(again) != string(first) {
		t.Errorf("the repeat answered %d %s, want 200 with the first answer", status, again)
	}
	if status, raw := send(t, phone, http.MethodPost, items, "note-1", note("link")); status != http.StatusConflict {
		t.Errorf("a repeat under another label answered %d %s, want 409", status, raw)
	}
	status, raw = send(t, phone, http.MethodPost, items, "note-2", note("someday"))
	if status != http.StatusCreated {
		t.Fatalf("a note under an undeclared label answered %d %s, want 201", status, raw)
	}
	undeclared := pushedKey(t, raw)

	if ran := p.parse(t, extract.Builtin()); ran != 2 {
		t.Fatalf("%d parses ran, want each note's markdown-sections parse", ran)
	}
	if parse := p.readParse(t, key, ""); parse.Extractor != extract.MarkdownSections.Name || len(parse.Units) != 2 {
		t.Errorf("the note parsed by %s into %d units, want markdown-sections's unit per heading", parse.Extractor, len(parse.Units))
	}
	p.scanFindingNothing(t)
	_, side, read := p.decisions(t, key)
	if phase := p.phase(t, key); side.DecidedBy != route.ByTag || side.Destination == nil || *side.Destination != "patterns" ||
		read.Verdict != connectors.ReadAsIs || phase != store.PhaseRead {
		t.Errorf("the note's side is %s by %s on %v, its read %s and its phase %s, want patterns by its tag, read as is",
			side.Verdict, side.DecidedBy, side.Destination, read.Verdict, phase)
	}
	p.holdDecisionRecordsToSchema(t, key)
	if _, side, _ := p.decisions(t, undeclared); side.Verdict != route.VerdictReview || side.Cause != route.CauseOwnersWords {
		t.Errorf("the note under an undeclared label is %s for %s, want it waiting in review as %s", side.Verdict, side.Cause, route.CauseOwnersWords)
	}
	if n := p.count(t, `SELECT count(*) FROM sightings WHERE item_key = ? AND tags = '["psyche","someday"]'`, undeclared); n != 1 {
		t.Errorf("the note under an undeclared label holds %d sightings tagged someday and psyche, want 1", n)
	}

	memos := items + "?connector=desk-capture&label=pattern&mark=psyche"
	memo := func(label string) *http.Request {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, strings.Replace(memos, "label=pattern", "label="+label, 1),
			strings.NewReader(string(m4aMemo("take"))))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set(server.IdempotencyKey, "take-1")
		req.Header.Set(server.CaptureContextHeader, base64.StdEncoding.EncodeToString([]byte(context)))
		return req
	}
	for _, c := range []struct {
		label string
		want  int
	}{{"pattern", http.StatusCreated}, {"link", http.StatusConflict}} {
		resp, err := phone.Do(memo(c.label))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != c.want {
			t.Errorf("a memo under label %s answered %d, want %d", c.label, resp.StatusCode, c.want)
		}
	}
	if n := p.count(t, `SELECT count(*) FROM sightings WHERE item_key LIKE 'memo/%' AND connector = 'desk-capture'
		AND tags = '["pattern","psyche"]' AND context = ?`, context); n != 1 {
		t.Errorf("%d memo sightings hold the query's label and mark and the header's context, want 1", n)
	}
}

// Each typed note's label and marks against the destination that places it
// and the library's lists that its hand-over takes it onto, as a note. The
// label's destination gives its capture label's list, and each declared mark
// adds its own. A person's decision that names marks takes the place of the
// push's, as review's mark toggle writes one. A note under a label that the
// set does not declare waits in review, so nothing hands it over.
func TestEachCaptureLabelAndMarkTakesItsDestinationAndLists(t *testing.T) {
	dir := exampleSetWith(t, captureDestinations)
	if err := os.WriteFile(filepath.Join(dir, connectors.ConnectorsDir, "desk-capture.yml"), []byte(deskCaptureConnector), 0o600); err != nil {
		t.Fatal(err)
	}
	p := newGatedPipeline(t, dir)
	library := newStandInLibrary(t, p.provider)
	phone := phoneClient(t, p)
	rows := []struct {
		name        string
		label       string
		marks       []string
		personMarks []string
		destination string
		lists       []string
	}{
		{
			name: "A placed pattern reaches the library's patterns list as a note", label: "pattern",
			destination: "patterns", lists: []string{"patterns"},
		},
		{
			name: "The psyche mark adds the psyche list and keeps the home list", label: "pattern", marks: []string{"psyche"},
			destination: "patterns", lists: []string{"patterns", "psyche"},
		},
		{
			name: "A link takes the articles list that its label names", label: "link",
			destination: "life-articles", lists: []string{"articles"},
		},
		{
			name: "A marked link takes the articles and psyche lists", label: "link", marks: []string{"psyche"},
			destination: "life-articles", lists: []string{"articles", "psyche"},
		},
		{
			name: "A person's decision with no marks takes the push's psyche list away", label: "pattern", marks: []string{"psyche"},
			personMarks: []string{}, destination: "patterns", lists: []string{"patterns"},
		},
		{
			name: "A person's decision that marks psyche adds the psyche list", label: "pattern",
			personMarks: []string{"psyche"}, destination: "patterns", lists: []string{"patterns", "psyche"},
		},
		{name: "An undeclared label waits in review and is handed over to no list", label: "someday", marks: []string{"psyche"}},
	}
	keys := make([]string, len(rows))
	for i, row := range rows {
		note := map[string]any{"connector": "desk-capture", "text": "# A pattern\nNoticed it again.", "label": row.label}
		if row.marks != nil {
			note["marks"] = row.marks
		}
		body, err := json.Marshal(note)
		if err != nil {
			t.Fatal(err)
		}
		status, raw := send(t, phone, http.MethodPost, p.api.URL+"/api/v1/items", fmt.Sprintf("row-%d", i), body)
		if status != http.StatusCreated {
			t.Fatalf("%s: the note's push answered %d %s, want 201", row.name, status, raw)
		}
		keys[i] = pushedKey(t, raw)
	}
	p.parse(t, extract.Builtin())
	p.scanFindingNothing(t)
	for i, row := range rows {
		if row.personMarks == nil {
			continue
		}
		if err := p.st.Update(t.Context(), func(tx *store.Tx) error {
			_, err := tx.AddDecision(t.Context(), store.Decision{
				ItemKey: keys[i], Gate: store.GateSide, Verdict: connectors.SidePersonal, DecidedBy: "person:a-person",
				Cause: "unstated", Destination: &row.destination, Marks: row.personMarks,
			})
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	p.run(t, p.handOverSender(t, library))

	for i, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			_, side, _ := p.decisions(t, keys[i])
			held, handed := library.held(keys[i])
			if row.destination == "" {
				if side.Verdict != route.VerdictReview || handed {
					t.Errorf("the note's side is %s, and the library holds it %v, want it waiting in review and held nowhere", side.Verdict, handed)
				}
				return
			}
			if side.Destination == nil || *side.Destination != row.destination {
				t.Errorf("the note's side places it on %v, want %s", side.Destination, row.destination)
			}
			if !handed || held.Type != handover.TypeNote || held.Outcome != store.OutcomePlaced || !slices.Equal(held.Lists, row.lists) {
				t.Errorf("the library holds %s as %s, want a placed note on %q", keys[i], jsonOf(held), row.lists)
			}
			if row.personMarks != nil && !slices.Equal(side.Marks, row.personMarks) {
				t.Errorf("the person's decision reads marks %q, want %q", side.Marks, row.personMarks)
			}
			p.holdDecisionRecordsToSchema(t, keys[i])
		})
	}
}
