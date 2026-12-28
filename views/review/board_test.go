package review

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/datapointchris/gotermboard"
	"github.com/datapointchris/gotermstyle"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/critique"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/ypl"
)

// fakeService answers the queue and the playlists it holds, and keeps each placement and
// archive it is sent.
type fakeService struct {
	answer    server.ReviewAnswer
	playlists []Playlist
	placed    []server.PlaceRequest
	archived  []server.ArchiveRequest
	// parse is every item's parse, and nil for none.
	parse *server.ParseAnswer
}

func (f *fakeService) Archive(_ context.Context, key string, body server.ArchiveRequest) (string, error) {
	f.archived = append(f.archived, body)
	return "archived " + key, nil
}

func (f *fakeService) Playlists(context.Context) ([]Playlist, error) { return f.playlists, nil }

func (f *fakeService) Queue(context.Context) (server.ReviewAnswer, error) { return f.answer, nil }
func (f *fakeService) Parse(context.Context, string) (server.ParseAnswer, bool, error) {
	if f.parse == nil {
		return server.ParseAnswer{}, false, nil
	}
	return *f.parse, true, nil
}

func (f *fakeService) Place(_ context.Context, key string, body server.PlaceRequest) (string, error) {
	f.placed = append(f.placed, body)
	return "placed " + key, nil
}

func (f *fakeService) Drop(_ context.Context, key string, _ server.DropRequest) (string, error) {
	return "dropped " + key, nil
}

func (f *fakeService) Comments(context.Context, string) (server.ReviewComments, error) {
	return server.ReviewComments{State: server.CommentsReading}, nil
}

func (f *fakeService) Critique(context.Context, string) (server.ReviewCritique, error) {
	return server.ReviewCritique{State: server.CritiqueWriting}, nil
}

// video is a video waiting in review, as the queue answers it: made on day of November 2026,
// viewed views times, liked likes times and seconds long, with a critique that recommends it at
// score. Its sighting carries its channel's fields, which a drop decided by the channel stands for.
func video(id, title, channel, connector, reason string, day, views, likes, seconds int64, recommendation string, score int) server.ReviewItem {
	answer, _ := json.Marshal(critique.Answer{
		Category: "technical", Recommendation: recommendation, Score: score, Reason: "The whole of " + id + " decided it.",
		Sections: []critique.Section{{Heading: "Summary", Text: "What " + id + " shows."}}, Tags: []string{"energy", "tag-" + id, "a theme"},
	})
	made := time.Date(2026, 11, int(day), 10, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	comments := int64(42)
	return server.ReviewItem{
		Key: "youtube/" + id, Zone: store.Outside, Title: &title, Reason: reason, QualityAnswer: json.RawMessage("null"),
		MediaType: ypl.MediaTypeVideo, SourceTS: &made, Connectors: []string{connector}, WaitingSinceTS: "2026-11-25T00:00:00.000Z",
		Channel: &channel, ChannelFields: []string{"channel_title", "channel_id"},
		LengthS: &seconds, Views: &views, Likes: &likes, CommentCount: &comments,
		Comments: &server.ReviewComments{State: server.CommentsUnread},
		Critique: &server.ReviewCritique{State: server.CritiqueDone, Answer: answer},
		Sightings: []server.ReviewSighting{{
			Connector: connector, Fields: map[string]string{"channel_title": channel, "channel_id": "UC" + id},
		}},
	}
}

// deck is four items: three videos critiqued, two from one channel, and a Reddit save with no
// critique, no metrics and no source time, which began to wait before the rest.
func deck() server.ReviewAnswer {
	save, subreddit := "A post about sourdough", "r/baking"
	fleet, personal := connectors.SideFleet, connectors.SidePersonal
	inbox, watch, psyche, later := "work-inbox", "watch", "psyche", "Later"
	return server.ReviewAnswer{
		SchemaVersion: server.ReviewListVersion,
		Choices: []server.ReviewChoice{
			{Choice: route.ChoiceSuggestion, Side: &fleet, Destination: &inbox},
			{Choice: route.ChoiceWatch, Side: &personal, Destination: &watch, Playlist: true},
			{Choice: route.ChoicePsyche, Side: &personal, Destination: &psyche},
			{Choice: route.ChoiceArchive},
			{Choice: route.ChoiceDrop},
		},
		WatchDefaultPlaylist: &later,
		Items: []server.ReviewItem{
			video("vida", "Gardening with robots", "Allotment Lab", "ypl-capture", store.ReasonQualityReview, 20, 10_000, 900, 300, critique.RecommendSkim, 5),
			video("vidb", "Tidal power explained", "Sea Notes", "ypl-channel", store.ReasonQualityReview, 24, 50_000, 1000, 1800, critique.RecommendSkim, 6),
			video("vidc", "Robots in the greenhouse", "Allotment Lab", "ypl-capture", route.CauseGateWouldDrop, 10, 2000, 300, 600, critique.RecommendRead, 8),
			{
				Key: "reddit/t3_dd4", Zone: store.Outside, Title: &save, Reason: route.CausePersonSorts, QualityAnswer: json.RawMessage("null"),
				Connectors: []string{"reddit-exports"}, WaitingSinceTS: "2026-11-01T00:00:00.000Z", Channel: &subreddit, ChannelFields: []string{},
				Sightings: []server.ReviewSighting{{Connector: "reddit-exports", Fields: map[string]string{"subreddit": "baking"}}},
			},
		},
	}
}

func readBoard(t *testing.T, service Service) *Board {
	t.Helper()
	b := NewBoard(t.Context(), service, Outside{})
	if err := b.ReadAll(t.Context()); err != nil {
		t.Fatal(err)
	}
	return b
}

// drawn is each group the frame draws under grouping, as its key and its rows' keys.
func drawn(b *Board, grouping string) [][]string {
	var out [][]string
	for _, g := range b.Frame(time.Now(), grouping).Groups {
		out = append(out, append([]string{g.Key}, rowKeys(g.Rows)...))
	}
	return out
}

func rowKeys(rows []gotermboard.Row) []string {
	var keys []string
	for _, r := range rows {
		keys = append(keys, strings.TrimPrefix(strings.TrimPrefix(r.Key, "youtube/"), "reddit/"))
	}
	return keys
}

// The tab sorts the queue by when each item was made at its source, the critique's score, likes
// per view, and shortest first, each item with no value last. It groups by channel or connector,
// each group in the sort's order, or draws one list, and its filter reads the title and the
// channel.
func TestTheReviewTabSortsGroupsAndFiltersTheQueue(t *testing.T) {
	b := readBoard(t, &fakeService{answer: deck()})
	for i, want := range [][]string{
		{"vidb", "vida", "vidc", "t3_dd4"},
		{"vidc", "vidb", "vida", "t3_dd4"},
		{"vidc", "vida", "vidb", "t3_dd4"},
		{"vida", "vidc", "vidb", "t3_dd4"},
	} {
		b.sortAt = i
		var got []string
		for _, row := range b.ordered(store.GroupByNone) {
			got = append(got, strings.TrimPrefix(strings.TrimPrefix(row.Key, "youtube/"), "reddit/"))
		}
		if !slices.Equal(got, want) {
			t.Errorf("under %s the queue runs %v, want %v", sorts[i], got, want)
		}
	}

	b.sortAt = slices.Index(sorts, store.SortCritique)
	for grouping, want := range map[string][][]string{
		store.GroupByConnector: {{"connector/ypl-capture", "vidc", "vida"}, {"connector/reddit-exports", "t3_dd4"}, {"connector/ypl-channel", "vidb"}},
		store.GroupByChannel:   {{"channel/Allotment Lab", "vidc", "vida"}, {"channel/Sea Notes", "vidb"}, {"channel/r/baking", "t3_dd4"}},
		store.GroupByNone:      {{"all", "vidc", "vidb", "vida", "t3_dd4"}},
	} {
		if got := drawn(b, grouping); !slices.EqualFunc(got, want, slices.Equal) {
			t.Errorf("grouped by %s under the critique the frame draws %v, want %v", grouping, got, want)
		}
	}

	m := gotermboard.NewModel(b, gotermstyle.PaletteFor(nil))
	m.Update(tea.WindowSizeMsg{Width: 200, Height: 40})
	for _, filter := range []struct{ typed, shows, hides string }{
		{"robots", "Robots in the greenhouse", "Tidal power"},
		{"sea notes", "Tidal power", "Gardening with robots"},
	} {
		m.Update(letter('/'))
		m.Update(tea.PasteMsg{Content: filter.typed})
		m.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
		if view := m.View().Content; !strings.Contains(view, filter.shows) || strings.Contains(view, filter.hides) || strings.Contains(view, "sourdough") {
			t.Errorf("filtered by %q the tab draws:\n%s\nwant %q and neither %q nor the Reddit save", filter.typed, view, filter.shows, filter.hides)
		}
		m.Update(tea.KeyPressMsg{Code: tea.KeyEscape})
	}
}

// The card and the row show a video's length as m:ss or h:mm:ss and its likes per view as a
// percentage, and date an item by when its source made it, or by when it began to wait where its
// source gave no time.
func TestTheCardsNumbersAreTheItemsOwn(t *testing.T) {
	h := readBoard(t, &fakeService{answer: deck()}).queue.Value()
	vidc, _ := h.item("youtube/vidc")
	save, _ := h.item("reddit/t3_dd4")
	if got := length(*vidc.LengthS); got != "10:00" {
		t.Errorf("600 seconds read %q, want 10:00", got)
	}
	if got := length(3725); got != "1:02:05" {
		t.Errorf("3725 seconds read %q, want 1:02:05", got)
	}
	if ratio, ok := likesPerView(vidc); !ok || percent(ratio) != "15.0%" {
		t.Errorf("300 likes over 2000 views read %v, %v, want 15.0%%", ratio, ok)
	}
	if _, ok := likesPerView(save); ok {
		t.Error("a save with no views has likes per view")
	}
	if got := made(vidc); !got.Equal(time.Date(2026, 11, 10, 10, 0, 0, 0, time.UTC)) {
		t.Errorf("the video was made %v, want its upload", got)
	}
	if got := made(save); !got.Equal(time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("the save was made %v, want when it began to wait", got)
	}
}

// A person filters the tab to one row, then rates it and sends it to the fleet with a note. The
// decision keeps the rating, the note for the fleet, and the card as the tab showed it: the sort
// and grouping in force, the item's rank under the sort, its place among the rows that the filter
// left, and the critique's verdict beside it.
func TestAPlacementFromAFilteredTabKeepsTheCardAsTheTabShowedIt(t *testing.T) {
	service := &fakeService{answer: deck()}
	b := readBoard(t, service)
	m := gotermboard.NewModel(b, gotermstyle.PaletteFor(nil))
	m.Update(tea.WindowSizeMsg{Width: 200, Height: 40})
	runKey(m, letter('s'))
	runKey(m, letter('v'))
	runKey(m, letter('/'))
	m.Update(tea.PasteMsg{Content: "greenhouse"})
	runKey(m, tea.KeyPressMsg{Code: tea.KeyEnter})
	if m.Cursor() != "youtube/vidc" {
		t.Fatalf("filtered to the greenhouse video, the cursor rests on %q", m.Cursor())
	}
	suggestion := ChoiceBindings[route.ChoiceSuggestion].Key
	runKey(m, letter(suggestion[0]))
	runKey(m, letter('4'))
	m.Update(tea.PasteMsg{Content: "clear and worth the hour"})
	runKey(m, tea.KeyPressMsg{Code: tea.KeyEnter})
	m.Update(tea.PasteMsg{Content: "what would this change for retries?"})
	runKey(m, tea.KeyPressMsg{Code: tea.KeyEnter})
	if len(service.placed) != 1 {
		t.Fatalf("%s 4 sent %d placements, want one", suggestion, len(service.placed))
	}
	body := service.placed[0]
	if r := body.Rating; r == nil || r.Score != 4 || r.Reason != "clear and worth the hour" {
		t.Errorf("%s 4 sent the rating %+v, want 4 with the reason typed", suggestion, r)
	}
	if body.Note == nil || *body.Note != "what would this change for retries?" {
		t.Errorf("%s 4 sent the note %v, want the note for the fleet typed after the rating", suggestion, body.Note)
	}
	p := body.Presented
	if body.Choice != route.ChoiceSuggestion || body.Destination != "" || p == nil || p.Sort != store.SortCritique || p.Grouping != store.GroupByConnector || p.Rank != 1 || p.Position != 1 || p.Shown != 1 ||
		p.Critique == nil || *p.Critique != critique.RecommendRead || p.CritiqueScore == nil || *p.CritiqueScore != 8 || p.Quality != nil ||
		body.DecidedAfterMS == nil || *body.DecidedAfterMS < 0 {
		t.Errorf("%s placed by %s keeping %+v after %v ms, want suggestion with the one row shown, first under the critique, grouped by connector",
			suggestion, body.Choice, p, body.DecidedAfterMS)
	}
}

// A video's card leads with its critique and hides the transcript, which t shows.
func TestAVideosCardLeadsWithItsCritiqueAndTShowsItsTranscript(t *testing.T) {
	b := readBoard(t, &fakeService{answer: deck(), parse: &server.ParseAnswer{Text: "Words spoken on camera"}})
	m := gotermboard.NewModel(b, gotermstyle.PaletteFor(nil))
	m.Update(tea.WindowSizeMsg{Width: 200, Height: 40})
	key := m.Cursor()
	card := b.document(key)
	if id := strings.TrimPrefix(key, "youtube/"); !strings.Contains(card, "What "+id+" shows") || !strings.Contains(card, "### Summary") || strings.Contains(card, "Words spoken") {
		t.Errorf("the card of %s reads:\n%s\nwant the critique and no transcript", key, card)
	}
	runKey(m, letter(KeyTranscript[0]))
	if card := b.document(key); !strings.Contains(card, "Words spoken on camera") {
		t.Errorf("after t the card of %s reads:\n%s\nwant the transcript", key, card)
	}
}

// W asks which playlist once enter skips the rating, the service's default first and then each
// playlist this machine lists. Enter takes the default, which the placement leaves to the
// service, and a number its playlist's id.
func TestWatchAsksForThePlaylistWithTheDefaultFirst(t *testing.T) {
	service := &fakeService{answer: deck(), playlists: []Playlist{{ID: "PLb", Title: "Bench"}, {ID: "PLl", Title: "Later"}, {ID: "PLa", Title: "Audio"}}}
	b := readBoard(t, service)
	b.choiceKeys.wantPlaylists.Store(true)
	b.choiceKeys.playlists.Refresh(t.Context())
	m := gotermboard.NewModel(b, gotermstyle.PaletteFor(nil))
	m.Update(tea.WindowSizeMsg{Width: 200, Height: 40})
	first := m.Cursor()
	watch := ChoiceBindings[route.ChoiceWatch].Key
	enter := tea.KeyPressMsg{Code: tea.KeyEnter}
	runKey(m, letter(watch[0]))
	runKey(m, enter)
	runKey(m, enter)
	runKey(m, letter(watch[0]))
	runKey(m, enter)
	runKey(m, letter('3'))
	runKey(m, enter)
	if len(service.placed) != 2 || service.placed[0].Choice != route.ChoiceWatch || service.placed[0].Playlist != "" || service.placed[1].Playlist != "PLb" ||
		service.placed[0].Rating != nil {
		t.Fatalf("after W enter enter on %s, then W enter 3 enter, the placements are %+v, want the default unrated, then Bench by its id", first, service.placed)
	}
}

// P places the item at psyche and opens nothing, as every other choice's key does. E asks what
// was liked, and archives it with the like picked.
func TestPsycheOnlyPlacesAndArchiveAsksWhatWasLiked(t *testing.T) {
	service := &fakeService{answer: deck()}
	b := NewBoard(t.Context(), service, Outside{HandOver: func(_ *gotermboard.Model, cmd *exec.Cmd, _ func(*gotermboard.Model, error, []byte) tea.Cmd) tea.Cmd {
		t.Errorf("the terminal went to %v, want the board kept on screen", cmd.Args)
		return nil
	}})
	if err := b.ReadAll(t.Context()); err != nil {
		t.Fatal(err)
	}
	m := gotermboard.NewModel(b, gotermstyle.PaletteFor(nil))
	m.Update(tea.WindowSizeMsg{Width: 200, Height: 40})
	first, enter := m.Cursor(), tea.KeyPressMsg{Code: tea.KeyEnter}
	runKey(m, letter(ChoiceBindings[route.ChoicePsyche].Key[0]))
	runKey(m, enter)
	if len(service.placed) != 1 || service.placed[0].Choice != route.ChoicePsyche {
		t.Fatalf("P on %s placed %+v, want it placed by the psyche choice", first, service.placed)
	}
	next := m.Cursor()
	runKey(m, letter(ChoiceBindings[route.ChoiceArchive].Key[0]))
	runKey(m, enter)
	runKey(m, letter('h'))
	if len(service.archived) != 1 || service.archived[0].Liked != route.LikedTheme {
		t.Errorf("E h on %s archived %+v, want it archived for its theme", next, service.archived)
	}
}

func letter(r byte) tea.KeyPressMsg { return tea.KeyPressMsg{Code: rune(r), Text: string(r)} }

// runKey presses key on m and runs each command it starts, as Bubble Tea would.
func runKey(m *gotermboard.Model, key tea.KeyPressMsg) {
	_, cmd := m.Update(key)
	for cmd != nil {
		msg := cmd()
		cmd = nil
		if batch, ok := msg.(tea.BatchMsg); ok {
			for _, c := range batch {
				if c != nil {
					c()
				}
			}
		}
	}
	m.Rebuild()
}

// Each choice has one key, and no two choices share one. A choice with no
// binding would never be offered.
func TestEachChoiceHasItsOwnKey(t *testing.T) {
	var keys []string
	for _, c := range route.Choices {
		bound, ok := ChoiceBindings[c.Name]
		if !ok || bound.Key == "" || bound.Footer == "" {
			t.Errorf("choice %s has the binding %+v", c.Name, bound)
		}
		keys = append(keys, bound.Key)
	}
	if len(ChoiceBindings) != len(route.Choices) || len(slices.Compact(slices.Sorted(slices.Values(keys)))) != len(keys) {
		t.Errorf("the bindings %v give the choices %v keys %v, want one key each", ChoiceBindings, route.ChoiceNames(), keys)
	}
}

// The watch's question lists what ypl playlists list --json prints, each an
// entry of ypl's own playlists answer. A field that ypl renames would list a
// blank row, so each field that Playlist reads is in ypl's document.
func TestAPlaylistReadsTheFieldsThatYPLPrints(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "ypl", "testdata", "wire", "playlists.json"))
	if err != nil {
		t.Fatal(err)
	}
	var answer struct {
		Data []map[string]json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &answer); err != nil || len(answer.Data) == 0 {
		t.Fatalf("ypl's playlists answer holds %d playlists: %v", len(answer.Data), err)
	}
	fields := reflect.TypeFor[Playlist]()
	for i := range fields.NumField() {
		if name := fields.Field(i).Tag.Get("json"); answer.Data[0][name] == nil {
			t.Errorf("Playlist reads %q, and ypl's playlist holds only %v", name, slices.Sorted(maps.Keys(answer.Data[0])))
		}
	}
}

// On the owner's words, M puts the psyche mark on the card and F sorts the part under fleet with
// it. On an outsider's item, F stays the suggestion choice, which asks a rating and a fleet note.
// The card and the snapshot show the part's guess, and how often the guess matched the newest sorts.
func TestTheOwnersWordsSortByLabelBesideTheGuess(t *testing.T) {
	answer := deck()
	answer.Labels = []server.CaptureLabelView{
		{Name: "fleet", Key: "f", Destination: "fleet-captures"}, {Name: "pattern", Key: "t", Destination: "patterns"},
	}
	answer.Marks = []server.CaptureMarkView{{Name: "psyche", Key: "m"}}
	answer.GuessRecord = store.GuessRecord{Matched: 7, Sorts: 9}
	part := ownersPart()
	answer.Items = append(answer.Items, part)
	service := &fakeService{answer: answer}
	b := readBoard(t, service)
	m := gotermboard.NewModel(b, gotermstyle.PaletteFor(nil))
	m.Update(tea.WindowSizeMsg{Width: 200, Height: 40})
	if !m.MoveCursorTo(part.Key) {
		t.Fatalf("the board draws no row for %s", part.Key)
	}
	if doc := b.document(part.Key); !strings.Contains(doc, `pattern 0\.82`) || !strings.Contains(doc, "guess matched** 7 of the last 9") {
		t.Errorf("the part's card reads %q, want its guess and the guess's record", doc)
	}
	snap := b.Snapshot(time.Now())
	if len(snap.LabelChoices) != 2 || snap.LabelChoices[0].Key != "F" || len(snap.MarkKeys) != 1 || snap.MarkKeys[0].Key != "M" || snap.GuessRecord != answer.GuessRecord {
		t.Errorf("the snapshot binds %+v and %+v with the record %+v, want F, T and M with 7 of 9", snap.LabelChoices, snap.MarkKeys, snap.GuessRecord)
	}
	runKey(m, letter('M'))
	runKey(m, letter('F'))
	if len(service.placed) != 1 || service.placed[0].Label != "fleet" || service.placed[0].Choice != "" ||
		service.placed[0].Marks == nil || !slices.Equal(*service.placed[0].Marks, []string{"psyche"}) {
		t.Fatalf("M then F on %s placed %+v, want it sorted under fleet with the psyche mark", part.Key, service.placed)
	}
	if !m.MoveCursorTo("youtube/vida") {
		t.Fatal("the board draws no row for youtube/vida")
	}
	runKey(m, letter('F'))
	runKey(m, tea.KeyPressMsg{Code: tea.KeyEnter})
	runKey(m, tea.KeyPressMsg{Code: tea.KeyEnter})
	if len(service.placed) != 2 || service.placed[1].Choice != route.ChoiceSuggestion || service.placed[1].Label != "" {
		t.Errorf("F on an outsider's video placed %+v, want the suggestion choice", service.placed[1:])
	}
}

// ownersPart is a memo's second part, waiting in review as the owner's words with its guess and mood.
func ownersPart() server.ReviewItem {
	title, pattern := "New garden watering schedule", "pattern"
	return server.ReviewItem{
		Key: "memo/65dab419ce379dbc#2", Zone: store.Owner, Title: &title, Reason: route.CauseOwnersWords, QualityAnswer: json.RawMessage("null"),
		MediaType: store.MediaTypeMemoTopic, Connectors: []string{"phone-memos"}, WaitingSinceTS: "2026-11-02T00:00:00.000Z", ChannelFields: []string{},
		Part: &server.ReviewPart{
			Capture: "memo/65dab419ce379dbc", N: 2, Guess: &server.ReviewPartGuess{Label: &pattern, Confidence: 0.82},
			Mood: &server.ReviewMood{Valence: -0.1, Arousal: 0.2},
		},
	}
}

// Under a set that declares no capture label, as a deployment's set may, an owner's part takes
// review's choices, so P places it at psyche.
func TestTheOwnersWordsTakeReviewsChoicesUnderASetWithNoCaptureLabel(t *testing.T) {
	answer := deck()
	part := ownersPart()
	answer.Items = append(answer.Items, part)
	service := &fakeService{answer: answer}
	m := gotermboard.NewModel(readBoard(t, service), gotermstyle.PaletteFor(nil))
	m.Update(tea.WindowSizeMsg{Width: 200, Height: 40})
	if !m.MoveCursorTo(part.Key) {
		t.Fatalf("the board draws no row for %s", part.Key)
	}
	runKey(m, letter(ChoiceBindings[route.ChoicePsyche].Key[0]))
	runKey(m, tea.KeyPressMsg{Code: tea.KeyEnter})
	if len(service.placed) != 1 || service.placed[0].Choice != route.ChoicePsyche {
		t.Errorf("P on %s under a set with no capture label placed %+v, want it placed by the psyche choice", part.Key, service.placed)
	}
}
