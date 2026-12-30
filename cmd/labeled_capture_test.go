package cmd

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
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
	"github.com/datapointchris/ingestion/topics"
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
// A retry answers the first landing, and one that changes the label answers
// 409. A note under a label that the set does not declare lands with that
// tag. A memo carries its label and marks in the query and its context in
// Capture-Context.
func TestACaptureLandsWithItsLabelMarksAndContext(t *testing.T) {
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

// Each typed note's label and marks against the destination that places its
// part and the library's lists that the part's hand-over takes it onto, as a
// note. Each note splits into one part, which takes the note's label and
// marks as its tags. The label's destination gives its capture label's list,
// and each declared mark adds its own. A part under a label that the set does
// not declare waits in review, so nothing hands it over.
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
	parsers, err := extract.NewRegistry(extract.MarkdownSections)
	if err != nil {
		t.Fatal(err)
	}
	if parsed, scanned := p.parse(t, parsers), p.scanFindingNothing(t); parsed != len(rows) || scanned != len(rows) {
		t.Fatalf("%d parses and %d scans ran, want each note's", parsed, scanned)
	}
	stand := newStandInDispatch(t, p.provider)
	stand.answer = func(string) map[string]any {
		return map[string]any{"topics": []any{map[string]any{
			"first_unit": 1, "last_unit": 1, "title": "A pattern", "idea": "Noticed it again.",
			"guess": map[string]any{"label": "pattern", "confidence": 0.9}, "mood": map[string]any{"valence": 0, "arousal": 0.2},
		}}}
	}
	p.run(t, p.modelHandler(t, stand.models(t), topics.Capability))
	if scanned := p.scanFindingNothing(t); scanned != len(rows) {
		t.Fatalf("%d scans ran, want each note's part", scanned)
	}
	p.run(t, p.handOverSender(t, library))

	for i, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			part := keys[i] + "#1"
			_, side, _ := p.decisions(t, part)
			held, handed := library.held(part)
			if _, whole := library.held(keys[i]); whole {
				t.Errorf("the library holds the whole note %s, want only its part", keys[i])
			}
			if row.destination == "" {
				if !inReview(t, p, part, route.CauseOwnersWords) || handed {
					t.Errorf("the part holds %q, and the library holds it %v, want it waiting in review as owners-words and held nowhere",
						decisionLines(t, p, part), handed)
				}
				return
			}
			if side.DecidedBy != route.ByTag || side.Destination == nil || *side.Destination != row.destination {
				t.Errorf("the part's side places it on %v by %s, want %s by its tag", side.Destination, side.DecidedBy, row.destination)
			}
			if !handed || held.Type != handover.TypeNote || held.Outcome != store.OutcomePlaced || !slices.Equal(held.Lists, row.lists) {
				t.Errorf("the library holds %s as %s, want a placed note on %q", part, jsonOf(held), row.lists)
			}
			p.holdDecisionRecordsToSchema(t, part)
		})
	}
}

// A labeled take, a memo pushed under the pattern label, splits once it parses
// and scans, and so does a typed note under that label and a note under a
// label that the set does not declare. The split's call quotes the take's
// spans and no span of a note, and each capture label of the set in force.
// Each part lands under its capture, as a memo's topic or a note's, sighted
// with the capture's tags and context, at its first unit's time or the
// note's. The tag rung places each part of a labeled capture on
// patterns and reads it as is, so its guess goes unread, and the kept answer
// holds each part's guess and mood. The unlabeled note's part waits in review
// as owners-words, and each capture reads split.
func TestALabeledTakeSplitsAndEachPartKeepsTheLabelWithItsMood(t *testing.T) {
	dir := exampleSetWith(t, captureDestinations)
	if err := os.WriteFile(filepath.Join(dir, connectors.ConnectorsDir, "desk-capture.yml"), []byte(deskCaptureConnector), 0o600); err != nil {
		t.Fatal(err)
	}
	p := newGatedPipeline(t, dir)
	phone := phoneClient(t, p)
	items := p.api.URL + "/api/v1/items"
	const context = `{"window":{"class":"ghostty","title":"~/code"}}`

	take := m4aMemo("take")
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		items+"?connector=desk-capture&label=pattern&mark=psyche&recorded_at=2026-12-26T21:20:00Z", strings.NewReader(string(take)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(server.IdempotencyKey, "take-1")
	req.Header.Set(server.CaptureContextHeader, base64.StdEncoding.EncodeToString([]byte(context)))
	resp, err := phone.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("the take's push answered %d %s, want 201", resp.StatusCode, raw)
	}
	takeKey := pushedKey(t, raw)
	status, raw := send(t, phone, http.MethodPost, items, "note-1", []byte(`{"connector": "desk-capture", "text": "# Tuesday\nA good day.\n\n# Later\nA walk.",
		"label": "pattern", "marks": ["psyche"], "context": `+context+`, "recorded_at": "2026-12-26T21:14:00-05:00"}`))
	if status != http.StatusCreated {
		t.Fatalf("the note's push answered %d %s, want 201", status, raw)
	}
	noteKey := pushedKey(t, raw)
	status, raw = send(t, phone, http.MethodPost, items, "note-2", []byte(`{"connector": "desk-capture", "text": "Buy a bike lock.", "label": "someday"}`))
	if status != http.StatusCreated {
		t.Fatalf("the undeclared note's push answered %d %s, want 201", status, raw)
	}
	undeclaredKey := pushedKey(t, raw)

	transcriber := extract.ImageTranscriber
	transcriber.Command = []string{fakeTranscriber(t, take,
		extract.TranscriptInfo{Language: "en", LanguageProbability: 0.98, DurationMs: 20000, VoicedMs: 9000},
		[]extract.Segment{{StartMs: 0, DurationMs: 4000, Text: "water the tomatoes at dawn"}, {StartMs: 6000, DurationMs: 5000, Text: "the deploy broke again"}})}
	parsers, err := extract.NewRegistry(extract.AudioWhisperBy(transcriber), extract.MarkdownSections)
	if err != nil {
		t.Fatal(err)
	}
	if ran := p.parse(t, parsers); ran != 3 {
		t.Fatalf("%d parses ran, want the take's and each note's", ran)
	}
	if ran := p.scanFindingNothing(t); ran != 3 {
		t.Fatalf("%d scans ran, want the take's and each note's", ran)
	}
	if split, quality := p.count(t, `SELECT count(*) FROM tasks WHERE stage = 'topics'`), p.count(t, `SELECT count(*) FROM tasks WHERE stage = 'quality'`); split != 3 || quality != 0 {
		t.Errorf("the scans queued %d topics and %d quality tasks, want 3 and none", split, quality)
	}

	stand := newStandInDispatch(t, p.provider)
	topic := func(first, last int, title, label string, confidence, valence, arousal float64) map[string]any {
		return map[string]any{
			"first_unit": first, "last_unit": last, "title": title, "idea": "The point of " + title + ".",
			"guess": map[string]any{"label": label, "confidence": confidence}, "mood": map[string]any{"valence": valence, "arousal": arousal},
		}
	}
	offered := []topics.Label{{Name: "link", Help: "a page for the reading list"}, {Name: "pattern", Help: "a note on the day"}}
	stand.answer = func(prompt string) map[string]any {
		var inputs struct {
			Segments []topics.Segment `json:"segments"`
			Labels   []topics.Label   `json:"labels"`
		}
		if err := json.Unmarshal([]byte(prompt), &inputs); err != nil || !slices.Equal(inputs.Labels, offered) {
			t.Errorf("the split's inputs offer the labels otherwise:\n%s", prompt)
		}
		switch {
		case slices.Equal(inputs.Segments, []topics.Segment{{Span: "00:00–00:04", Text: "water the tomatoes at dawn"}, {Span: "00:06–00:11", Text: "the deploy broke again"}}):
			return map[string]any{"topics": []any{
				topic(1, 1, "Water the tomatoes", "pattern", 0.8, 0.4, 0.3), topic(2, 2, "The deploy broke", "link", 0.3, -0.6, 0.7),
			}}
		case slices.Equal(inputs.Segments, []topics.Segment{{Text: "# Tuesday\nA good day."}, {Text: "# Later\nA walk."}}):
			return map[string]any{"topics": []any{topic(1, 2, "A good Tuesday", "pattern", 0.9, 0.7, 0.2)}}
		case slices.Equal(inputs.Segments, []topics.Segment{{Text: "Buy a bike lock."}}):
			return map[string]any{"topics": []any{topic(1, 1, "Buy a bike lock", "link", 0.4, 0, 0.1)}}
		}
		t.Errorf("the split's inputs quote segments of no capture pushed:\n%s", prompt)
		return nil
	}
	p.run(t, p.modelHandler(t, stand.models(t), topics.Capability))

	noteAt, _ := time.Parse(time.RFC3339, "2026-12-26T21:14:00-05:00")
	takeAt := time.Date(2026, 12, 26, 21, 20, 0, 0, time.UTC)
	for _, want := range []struct {
		key, mediaType, tags string
		context              *string
		units                []string
		at                   time.Time
	}{
		{takeKey + "#1", store.MediaTypeMemoTopic, `["pattern","psyche"]`, new(context), []string{"00:00–00:04: water the tomatoes at dawn"}, takeAt},
		{takeKey + "#2", store.MediaTypeMemoTopic, `["pattern","psyche"]`, new(context), []string{"00:06–00:11: the deploy broke again"}, takeAt.Add(6 * time.Second)},
		{noteKey + "#1", store.MediaTypeNoteTopic, `["pattern","psyche"]`, new(context), []string{": # Tuesday\nA good day.", ": # Later\nA walk."}, noteAt},
		{undeclaredKey + "#1", store.MediaTypeNoteTopic, `["someday"]`, nil, []string{": Buy a bike lock."}, time.Time{}},
	} {
		var mediaType, tags string
		var kept, source *string
		if err := p.st.Reader().QueryRowContext(t.Context(), `SELECT i.media_type, i.source_ts, s.tags, s.context FROM items i
			JOIN sightings s ON s.item_key = i.key WHERE i.key = ? AND s.connector = 'desk-capture' AND i.zone = 'owner'`, want.key).
			Scan(&mediaType, &source, &tags, &kept); err != nil {
			t.Fatalf("part %s: %v", want.key, err)
		}
		at := time.Time{}
		if source != nil {
			at, _ = time.Parse(time.RFC3339Nano, *source)
		}
		if mediaType != want.mediaType || tags != want.tags || !reflect.DeepEqual(kept, want.context) || !at.Equal(want.at) {
			t.Errorf("part %s is %s tagged %s with context %v at %v, want %s tagged %s with context %v at %s",
				want.key, mediaType, tags, kept, source, want.mediaType, want.tags, want.context, want.at)
		}
		if got := units(p.readParse(t, want.key, "").Units); !slices.Equal(got, want.units) {
			t.Errorf("part %s's parse holds %q, want %q", want.key, got, want.units)
		}
	}

	if ran := p.scanFindingNothing(t); ran != 4 {
		t.Fatalf("%d scans ran, want each part's", ran)
	}
	for _, part := range []string{takeKey + "#1", takeKey + "#2", noteKey + "#1"} {
		_, side, read := p.decisions(t, part)
		if phase := p.phase(t, part); side.DecidedBy != route.ByTag || side.Destination == nil || *side.Destination != "patterns" ||
			read.Verdict != connectors.ReadAsIs || phase != store.PhaseRead {
			t.Errorf("part %s's side is %s by %s on %v, its read %s and its phase %s, want patterns by its tag, read as is",
				part, side.Verdict, side.DecidedBy, side.Destination, read.Verdict, phase)
		}
	}
	p.holdDecisionRecordsToSchema(t, noteKey+"#1")
	if !inReview(t, p, undeclaredKey+"#1", route.CauseOwnersWords) {
		t.Errorf("the undeclared note's part holds %q, want a wait in review as owners-words", decisionLines(t, p, undeclaredKey+"#1"))
	}
	for _, capture := range []string{takeKey, noteKey, undeclaredKey} {
		if phase := p.phase(t, capture); phase != store.PhaseSplit {
			t.Errorf("capture %s's phase is %s, want %s", capture, phase, store.PhaseSplit)
		}
	}

	var kept string
	if err := p.st.Reader().QueryRowContext(t.Context(), `SELECT answer FROM outputs WHERE item_key = ? AND stage = 'topics' AND state = 'done'`, takeKey).
		Scan(&kept); err != nil {
		t.Fatal(err)
	}
	answer, err := topics.ReadAnswer(json.RawMessage(kept))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, part := range answer.Topics {
		got = append(got, fmt.Sprintf("%s %v %.1f %+.1f %.1f", part.Title, *part.Guess.Label, part.Guess.Confidence, part.Mood.Valence, part.Mood.Arousal))
	}
	if want := []string{"Water the tomatoes pattern 0.8 +0.4 0.3", "The deploy broke link 0.3 -0.6 0.7"}; !slices.Equal(got, want) {
		t.Errorf("the take's kept answer holds %q, want %q", got, want)
	}
}

// A labeled note whose split failed, as every split does while the library's
// template reads none of the split's inputs, is placed whole by its tag at the
// next set apply. It then stays whole. A topics replay counts no capture, and
// the claim withdraws the task that `tasks retry` queued before it spends a
// model call.
func TestANotePlacedWholeAfterItsSplitFailedStaysWhole(t *testing.T) {
	dir := exampleSetWith(t, captureDestinations)
	if err := os.WriteFile(filepath.Join(dir, connectors.ConnectorsDir, "desk-capture.yml"), []byte(deskCaptureConnector), 0o600); err != nil {
		t.Fatal(err)
	}
	p := newGatedPipeline(t, dir)
	status, raw := send(t, phoneClient(t, p), http.MethodPost, p.api.URL+"/api/v1/items", "note-1",
		[]byte(`{"connector": "desk-capture", "text": "# Tuesday\nA good day.\n\n# Later\nA walk.", "label": "pattern"}`))
	if status != http.StatusCreated {
		t.Fatalf("the note's push answered %d %s, want 201", status, raw)
	}
	key := pushedKey(t, raw)
	parsers, err := extract.NewRegistry(extract.MarkdownSections)
	if err != nil {
		t.Fatal(err)
	}
	if parsed, scanned := p.parse(t, parsers), p.scanFindingNothing(t); parsed != 1 || scanned != 1 {
		t.Fatalf("%d parses and %d scans ran, want the note's", parsed, scanned)
	}

	stand := newStandInDispatch(t, p.provider)
	calls := 0
	stand.answer = func(string) map[string]any {
		calls++
		return map[string]any{"topics": []any{map[string]any{
			"first_unit": 1, "last_unit": 1, "title": "Tuesday", "idea": "A good day.",
			"guess": map[string]any{"label": "pattern", "confidence": 0.9}, "mood": map[string]any{"valence": 0.6, "arousal": 0.2},
		}}}
	}
	splitter := p.modelHandler(t, stand.models(t), topics.Capability)
	p.run(t, splitter)
	var failed string
	if err := p.st.Reader().QueryRowContext(t.Context(), `SELECT id FROM tasks WHERE item_key = ? AND stage = 'topics' AND state = 'failed'`, key).
		Scan(&failed); err != nil {
		t.Fatalf("the answer that leaves unit 2 out failed no topics task: %v", err)
	}

	second := strings.ReplaceAll(deskCaptureConnector, "desk-capture", "desk-capture-2")
	if err := os.WriteFile(filepath.Join(dir, connectors.ConnectorsDir, "desk-capture-2.yml"), []byte(second), 0o600); err != nil {
		t.Fatal(err)
	}
	set, err := connectors.Read(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := connectors.Apply(t.Context(), p.st, set, "test-second", new("test"), "person:test", nil, route.AfterApply(quiet)); err != nil {
		t.Fatal(err)
	}
	if _, side, _ := p.decisions(t, key); side.DecidedBy != route.ByTag || side.Destination == nil || *side.Destination != "patterns" {
		t.Fatalf("after the apply the note's side is %s by %s on %v, want patterns by its tag", side.Verdict, side.DecidedBy, side.Destination)
	}

	out, err := runCLI(t, "items", "replay", "--stage", store.StageTopics, "--json", "--config", p.config)
	var estimate server.ReplayAnswer
	if err != nil || json.Unmarshal([]byte(out), &estimate) != nil || estimate.Items != 0 {
		t.Errorf("a topics replay printed %q, %v, want an estimate over no capture", out, err)
	}
	if _, err := runCLI(t, "tasks", "retry", failed, "--config", p.config); err != nil {
		t.Fatal(err)
	}
	p.run(t, splitter)
	var state, why string
	if err := p.st.Reader().QueryRowContext(t.Context(), `SELECT state, error FROM tasks WHERE id = ?`, failed).Scan(&state, &why); err != nil {
		t.Fatal(err)
	}
	if topicRows := p.count(t, `SELECT count(*) FROM topics WHERE item_key = ?`, key); calls != 1 || state != store.TaskDone ||
		!strings.Contains(why, "placed whole") || topicRows != 0 {
		t.Errorf("the retried split made %d calls in all and ended %s, %q, with %d topics, want 1 call and a withdrawal naming the placement",
			calls, state, why, topicRows)
	}
	if phase := p.phase(t, key); phase != store.PhaseRead {
		t.Errorf("the note's phase is %s, want %s", phase, store.PhaseRead)
	}
}

// sortDestinations label fleet captures, patterns and links, keep the fleet
// side's default, which a suggestion takes, with no label, and declare the
// psyche mark.
const sortDestinations = "destinations:\n" +
	"  - name: life-articles\n    side: personal\n    default_for_side: true\n" +
	"    capture_label: {name: link, key: l, help: a page for the reading list, list: articles}\n" +
	"  - name: fleet-inbox\n    side: fleet\n    default_for_side: true\n" +
	"  - name: fleet-captures\n    side: fleet\n" +
	"    capture_label: {name: fleet, key: f, help: a bug or an idea for the fleet}\n" +
	"  - name: patterns\n    side: personal\n" +
	"    capture_label: {name: pattern, key: t, help: a note on the day, list: patterns}\n" +
	"marks:\n  - name: psyche\n    key: m\n    list: psyche\n"

// An unlabeled typed note splits into one part, which waits in review as
// owners-words beside the split's guess and mood, the set's labels and marks,
// and no sort counted. The person sorts it under pattern with the psyche mark,
// read as is, and the sort keeps the guess beside the label. A sort that
// clears the mark writes again, and one that names no marks repeats. The
// review list then counts one matched guess of one sort. A second unlabeled
// note splits, and its prompt quotes the first one's part under its label.
func TestAnUnlabeledCaptureWaitsInReviewWithItsGuessAndTheSortTeachesTheNextGuess(t *testing.T) {
	dir := exampleSetWith(t, sortDestinations)
	if err := os.WriteFile(filepath.Join(dir, connectors.ConnectorsDir, "desk-capture.yml"), []byte(deskCaptureConnector), 0o600); err != nil {
		t.Fatal(err)
	}
	p := newGatedPipeline(t, dir)
	phone := phoneClient(t, p)
	push := func(key, text string) string {
		body, err := json.Marshal(map[string]any{"connector": "desk-capture", "text": text})
		if err != nil {
			t.Fatal(err)
		}
		status, raw := send(t, phone, http.MethodPost, p.api.URL+"/api/v1/items", key, body)
		if status != http.StatusCreated {
			t.Fatalf("the note's push answered %d %s, want 201", status, raw)
		}
		return pushedKey(t, raw)
	}
	parsers, err := extract.NewRegistry(extract.MarkdownSections)
	if err != nil {
		t.Fatal(err)
	}
	stand := newStandInDispatch(t, p.provider)
	var quoted [][]topics.Example
	stand.answer = func(prompt string) map[string]any {
		var inputs struct {
			Examples []topics.Example `json:"examples"`
		}
		if err := json.Unmarshal([]byte(prompt), &inputs); err != nil {
			t.Errorf("the split's inputs do not decode: %v\n%s", err, prompt)
		}
		quoted = append(quoted, inputs.Examples)
		return map[string]any{"topics": []any{map[string]any{
			"first_unit": 1, "last_unit": 1, "title": "New garden watering schedule", "idea": "The tomatoes need water before noon.",
			"guess": map[string]any{"label": "pattern", "confidence": 0.82}, "mood": map[string]any{"valence": -0.1, "arousal": 0.2},
		}}}
	}
	split := func(key, text string) string {
		capture := push(key, text)
		if parsed, scanned := p.parse(t, parsers), p.scanFindingNothing(t); parsed != 1 || scanned != 1 {
			t.Fatalf("%d parses and %d scans ran, want the note's", parsed, scanned)
		}
		p.run(t, p.modelHandler(t, stand.models(t), topics.Capability))
		if scanned := p.scanFindingNothing(t); scanned != 1 {
			t.Fatalf("%d scans ran, want the part's", scanned)
		}
		return capture + "#1"
	}
	list := func() server.ReviewAnswer {
		out, err := runCLI(t, "review", "list", "--json", "--config", p.config)
		var answer server.ReviewAnswer
		if err != nil || json.Unmarshal([]byte(out), &answer) != nil {
			t.Fatalf("review list printed %q, %v", out, err)
		}
		holdsTo(t, []byte(out), "review-list.schema.json")
		return answer
	}

	const garden = "The garden needs a new watering schedule. The tomatoes along the south fence dry out by noon."
	part := split("note-1", garden)
	answer := list()
	i := slices.IndexFunc(answer.Items, func(it server.ReviewItem) bool { return it.Key == part })
	wantPart := &server.ReviewPart{
		Capture: strings.TrimSuffix(part, "#1"), N: 1,
		Guess: &server.ReviewPartGuess{Label: new("pattern"), Confidence: 0.82}, Mood: &server.ReviewMood{Valence: -0.1, Arousal: 0.2},
	}
	if i < 0 || answer.Items[i].Reason != route.CauseOwnersWords || !reflect.DeepEqual(answer.Items[i].Part, wantPart) || len(answer.Items[i].Marks) != 0 {
		t.Fatalf("review lists %s, want %s waiting as owners-words with its guess and mood and no mark", jsonOf(answer.Items), part)
	}
	if len(answer.Labels) != 3 || len(answer.Marks) != 1 || answer.GuessRecord != (store.GuessRecord{}) {
		t.Errorf("review lists the labels %s, the marks %s and the record %+v, want link, fleet and pattern, psyche, and no sort",
			jsonOf(answer.Labels), jsonOf(answer.Marks), answer.GuessRecord)
	}

	sort := func(marks ...string) []server.DecisionView {
		args := []string{"review", "place", part, "--label", "pattern", "--json", "--config", p.config}
		for _, m := range marks {
			args = append(args, "--mark="+m)
		}
		out, err := runCLI(t, args...)
		var placed server.PlacementAnswer
		if err != nil || json.Unmarshal([]byte(out), &placed) != nil || len(placed.Decisions) != 2 {
			t.Fatalf("review place --label printed %q, %v, want the side and read decisions", out, err)
		}
		holdsTo(t, []byte(out), "review-placement.schema.json")
		return placed.Decisions
	}
	made := sort("psyche")
	side, read := made[0], made[1]
	if side.Destination == nil || *side.Destination != "patterns" || !reflect.DeepEqual(side.SortedLabel, new("pattern")) ||
		!reflect.DeepEqual(side.GuessedLabel, new("pattern")) || !slices.Equal(side.Marks, []string{"psyche"}) ||
		read.Verdict != connectors.ReadAsIs || read.Cause != route.CauseLabel {
		t.Errorf("the sort decided %s, want patterns under pattern, guessed pattern, marked psyche, and read as is by label", jsonOf(made))
	}
	if phase := p.phase(t, part); phase != store.PhaseRead {
		t.Errorf("the sorted part's phase is %s, want %s", phase, store.PhaseRead)
	}
	sort("")
	sort()
	if marks := decisionMarks(t, p, part); !slices.Equal(marks, []string{`["psyche"]`, `[]`}) {
		t.Errorf("the part's side decisions name the marks %q, want psyche, then the cleared list, and no repeat", marks)
	}
	p.holdDecisionRecordsToSchema(t, part)
	if record := list().GuessRecord; record != (store.GuessRecord{Matched: 1, Sorts: 1}) {
		t.Errorf("review counts %+v, want 1 matched guess of 1 sort", record)
	}

	split("note-2", "Watering the tomatoes again: the garden schedule slipped this week.")
	if want := [][]topics.Example{{}, {{Label: "pattern", Text: garden}}}; !reflect.DeepEqual(quoted, want) {
		t.Errorf("the splits quoted the examples %s, want none, then the first part under pattern", jsonOf(quoted))
	}
}

// decisionMarks is the marks column of each side decision that a person made
// on the item under key, in order.
func decisionMarks(t *testing.T, p *pipeline, key string) []string {
	t.Helper()
	rows, err := p.st.Reader().QueryContext(t.Context(),
		`SELECT coalesce(marks, 'null') FROM decisions WHERE item_key = ? AND gate = 'side' AND decided_by LIKE 'person:%' ORDER BY sequence`, key)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var marks []string
	for rows.Next() {
		var m string
		if err := rows.Scan(&m); err != nil {
			t.Fatal(err)
		}
		marks = append(marks, m)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return marks
}
