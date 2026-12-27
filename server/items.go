package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/landing"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/store"
)

// ScopeItemsRead admits a caller to read items and their records.
const ScopeItemsRead = "ingestion.items.read"

// DefaultItemsListed bounds a list whose caller names no limit, and
// MaxItemsListed bounds every page. A larger limit answers a page of
// MaxItemsListed and its next cursor, so a caller pages on without knowing it.
//
// store.Items holds every record of a page's items in memory at once, so
// MaxItemsListed bounds what one list costs serve. Production's request and
// kernel logs gave the sizes, under the 512Mi limit in deploy/serve.yaml: a
// 500-item page answered on 2026-12-13, and 1000-item pages got serve killed
// for memory on 2026-12-13 and 2026-12-22. 200 is two fifths of the page that
// answered, which leaves room for items with more records.
const (
	DefaultItemsListed = 100
	MaxItemsListed     = 200
)

// ItemsAnswer is what GET /api/v1/items answers:
// schemas/items-list.schema.json. Next is the cursor of the next page, and
// null where none is left.
type ItemsAnswer struct {
	SchemaVersion int          `json:"schema_version"`
	Items         []ItemListed `json:"items"`
	Next          *string      `json:"next"`
}

// ItemListed is one item as the list shows it.
type ItemListed struct {
	Key        string     `json:"key"`
	Zone       store.Zone `json:"zone"`
	MediaType  string     `json:"media_type"`
	Title      *string    `json:"title"`
	URL        *string    `json:"url"`
	Connectors []string   `json:"connectors"`
	// Channel is who published the item, as its sightings name it, and null
	// where none does.
	Channel   *string `json:"channel"`
	Phase     string  `json:"phase"`
	WaitingAt *string `json:"waiting_at"`
	Side      *string `json:"side"`
	// Outcome is where the item's decisions leave it, as
	// store.ItemRecords.Outcome decides it, and Decided the decision that left
	// it there, null where it waits.
	Outcome string       `json:"outcome"`
	Decided *DecidedView `json:"decided"`
	// ReviewReason is why the item waits in review, as route.ReviewReasons
	// names it, and null where it waits on no person.
	ReviewReason *string `json:"review_reason"`
	CreatedTS    string  `json:"created_ts"`
}

// DecidedView is the decision that left an item at its outcome: its gate and
// verdict, who made it, as store.Decision.Decider names them and as
// decided_by spells it, the rule's name where a rule made it, why, the
// destination and playlist it placed the item on, and when.
type DecidedView struct {
	Gate        string   `json:"gate"`
	Verdict     string   `json:"verdict"`
	Decider     string   `json:"decider"`
	DecidedBy   string   `json:"decided_by"`
	Rule        *string  `json:"rule"`
	Confidence  *float64 `json:"confidence"`
	Cause       string   `json:"cause"`
	Destination *string  `json:"destination"`
	Playlist    *string  `json:"playlist"`
	DecidedTS   string   `json:"decided_ts"`
}

// itemListed is rec as the list shows it.
func itemListed(rec store.ItemRecords) ItemListed {
	listed := ItemListed{
		Key: rec.Item.Key, Zone: rec.Item.Zone, MediaType: rec.Item.MediaType, Title: rec.Item.Title, URL: rec.Item.URL,
		Connectors: []string{}, Channel: landing.ReadRoles(rec.Sightings).Channel, Phase: rec.Phase(), WaitingAt: optional(rec.WaitingAt()),
		CreatedTS: rec.Item.CreatedTS,
	}
	for _, s := range rec.Sightings {
		listed.Connectors = append(listed.Connectors, s.Connector)
	}
	if side, ok := rec.Side(); ok {
		listed.Side = &side
	}
	var decided *store.Decision
	listed.Outcome, decided = rec.Outcome()
	if d := decided; d != nil {
		listed.Decided = &DecidedView{
			Gate: d.Gate, Verdict: d.Verdict, Decider: d.Decider(), DecidedBy: d.DecidedBy, Confidence: d.Confidence, Cause: d.Cause,
			Destination: d.Destination, Playlist: d.Playlist, DecidedTS: d.DecidedTS,
		}
		if rule, ok := d.RuleName(); ok {
			listed.Decided.Rule = &rule
		}
	}
	if reason, _, waits := rec.WaitsOnPerson(); waits {
		listed.ReviewReason = &reason
	}
	return listed
}

// ItemAnswer is what GET /api/v1/items/{key} answers:
// schemas/item.schema.json.
type ItemAnswer struct {
	SchemaVersion int            `json:"schema_version"`
	Item          ItemView       `json:"item"`
	Homes         []HomeView     `json:"homes"`
	Sightings     []SightingView `json:"sightings"`
	Outputs       []OutputView   `json:"outputs"`
	Decisions     []DecisionView `json:"decisions"`
	Deliveries    []DeliveryView `json:"deliveries"`
	// Sections are the item's sections, each producer version's in order.
	Sections []SectionView `json:"sections"`
	// Undelivered says why an item placed on a side and read as is reaches
	// no deliverer, and is null where it does.
	Undelivered *UndeliveredView `json:"undelivered"`
	// Waiting says why the item waits at a model stage, and is null where it
	// waits at none.
	Waiting *WaitingView `json:"waiting"`
	// Progress is the parse's, the scan's and the hand-over's progress, as
	// store.ItemRecords.Progress reads it from their tasks and outputs.
	Progress []store.StageProgress `json:"progress"`
	// ScanCleared says whether every reader of the item's text may read it, as
	// store.ScanCleared answers. Its reading parse holds a done scan, and the
	// scan judge cleared that scan where the item needed it.
	ScanCleared bool `json:"scan_cleared"`
	// Suggestion is the item's latest suggestion, and null where no model
	// read holds a sentence.
	Suggestion *SuggestionView `json:"suggestion"`
	// QualityAnswer is the quality gate's newest done answer, as
	// store.NewestDone picks it and the review route serves it, and null where
	// the gate gave none.
	QualityAnswer json.RawMessage `json:"quality_answer"`
	// ModelRead is the newest done model read, as store.NewestDone picks it,
	// and null where none is done.
	ModelRead *OutputView `json:"model_read"`
}

// SuggestionView is an item's latest suggestion, as
// schemas/suggestion.schema.json publishes it: its newest done model read
// whose answer holds a sentence, with the scanner's findings in its source
// first.
type SuggestionView struct {
	SchemaVersion int    `json:"schema_version"`
	ItemKey       string `json:"item_key"`
	Sentence      string `json:"sentence"`
	// Summary is the same read's summary, and nil where it answered a
	// suggestion alone.
	Summary *string `json:"summary"`
	// Note is the owner's note that the read answered, matched by the read's
	// note_digest, and nil where it answered a model's draft or no note.
	Note          *string                 `json:"note"`
	Title         *string                 `json:"title"`
	URL           *string                 `json:"url"`
	Zone          store.Zone              `json:"zone"`
	Findings      []SuggestionFindingView `json:"findings"`
	PromptVersion string                  `json:"prompt_version"`
	// Lens names the read's lens and its version, as "fleet 1-9dcd3940".
	Lens        *string `json:"lens"`
	SuggestedTS string  `json:"suggested_ts"`
}

// SuggestionFindingView is one scanner finding beside a suggestion, in its
// source.
type SuggestionFindingView struct {
	Rule     string  `json:"rule"`
	Severity string  `json:"severity"`
	In       string  `json:"in"`
	Span     *string `json:"span"`
}

// FoundInSource is where each of a suggestion's findings was found.
const FoundInSource = "source"

// suggestion is rec's latest suggestion. Its findings are the newest done
// scan's, in the source. It is nil where no done model read holds a
// sentence.
func suggestion(rec store.ItemRecords) *SuggestionView {
	var read *store.Output
	sentence := ""
	var summary *string
	for i := range rec.Outputs {
		o := &rec.Outputs[i]
		if o.Stage != store.StageModelRead || o.State != store.OutputDone || (read != nil && o.UpdatedTS < read.UpdatedTS) {
			continue
		}
		var answer struct {
			Summary    *string `json:"summary"`
			Suggestion *string `json:"suggestion"`
		}
		if json.Unmarshal(o.Answer, &answer) == nil && answer.Suggestion != nil && *answer.Suggestion != "" {
			read, sentence, summary = o, *answer.Suggestion, answer.Summary
		}
	}
	if read == nil {
		return nil
	}
	s := &SuggestionView{
		SchemaVersion: 1, ItemKey: rec.Item.Key, Sentence: sentence, Summary: summary, Title: rec.Item.Title, URL: rec.Item.URL, Zone: rec.Item.Zone,
		Findings: []SuggestionFindingView{}, PromptVersion: read.ProducerVersion, SuggestedTS: read.UpdatedTS,
	}
	if read.Lens != nil && *read.Lens != "" {
		lens := strings.TrimSpace(*read.Lens + " " + text(read.LensVersion))
		s.Lens = &lens
	}
	s.Note = answeredNote(rec, read.NoteDigest)
	if scan := store.NewestDone(rec.Outputs, store.StageScan); scan != nil {
		s.Findings = append(s.Findings, suggestionFindings(*scan)...)
	}
	return s
}

// answeredNote is the note of the newest read decision whose digest is digest, the note that a
// model read answered, and nil where no decision holds it, as where the read answered a draft.
func answeredNote(rec store.ItemRecords, digest *string) *string {
	var note *string
	newest := -1
	for _, d := range rec.Decisions {
		if got := store.NoteDigest(d.Note); d.Gate == store.GateRead && got != nil && digest != nil && *got == *digest && d.Sequence > newest {
			note, newest = d.Note, d.Sequence
		}
	}
	return note
}

// suggestionFindings are the source scan o's findings, each with the span at
// its own position where that span names its rule.
func suggestionFindings(o store.Output) []SuggestionFindingView {
	views := make([]SuggestionFindingView, 0, len(o.Findings))
	for i, f := range o.Findings {
		view := SuggestionFindingView{Rule: f.Rule, Severity: f.Severity, In: FoundInSource}
		if i < len(o.Spans) && o.Spans[i].Rule == f.Rule {
			view.Span = &o.Spans[i].Span
		}
		views = append(views, view)
	}
	return views
}

// Why an item waits at a model stage.
const (
	// WaitingFirstFill is a task that a connector's first fill holds.
	WaitingFirstFill = "first-fill"
	// WaitingHeld is a task of a connector that a person holds.
	WaitingHeld = "held"
	// WaitingUnclaimed is a task that no worker heard from lately claims.
	WaitingUnclaimed = "unclaimed"
	// WaitingQueued is a task that a worker claims next.
	WaitingQueued = "queued"
	// WaitingDispatched is a run that the model port started and that has
	// not answered.
	WaitingDispatched = "dispatched"
)

// WaitingView is why an item waits at a model stage.
type WaitingView struct {
	Stage      string `json:"stage"`
	Reason     string `json:"reason"`
	Capability string `json:"capability"`
	// HeldBy is the connector that holds the task, by a person's hold or its
	// first fill.
	HeldBy *string `json:"held_by"`
	// DispatchID is the run's dispatch, where the port started one.
	DispatchID *string `json:"dispatch_id"`
	// LastError is why the task's last try did not go through, such as a
	// dispatch service that did not answer, where it ended so.
	LastError *string `json:"last_error"`
	Message   string  `json:"message"`
}

// UndeliveredView is why an item reaches no deliverer, in the words of
// connectors.Undelivered.
type UndeliveredView struct {
	Reason      string  `json:"reason"`
	Side        string  `json:"side"`
	Destination *string `json:"destination"`
	Message     string  `json:"message"`
}

// ItemView is the item, with its bytes' size and MD5 and its derived phase.
type ItemView struct {
	Key        string     `json:"key"`
	Zone       store.Zone `json:"zone"`
	MediaType  string     `json:"media_type"`
	Title      *string    `json:"title"`
	URL        *string    `json:"url"`
	SourceTS   *string    `json:"source_ts"`
	BlobSHA256 *string    `json:"blob_sha256"`
	SizeBytes  *int64     `json:"size_bytes"`
	MD5        *string    `json:"md5"`
	ParentKey  *string    `json:"parent_key"`
	FlowID     string     `json:"flow_id"`
	Phase      string     `json:"phase"`
	WaitingAt  *string    `json:"waiting_at"`
	CreatedTS  string     `json:"created_ts"`
}

// HomeView names where the item's file lives under a named root.
type HomeView struct {
	Root       string  `json:"root"`
	Path       string  `json:"path"`
	ModifiedTS *string `json:"modified_ts"`
	FoundTS    string  `json:"found_ts"`
	GoneTS     *string `json:"gone_ts"`
}

// SightingView is one connector's arrival of the item.
type SightingView struct {
	Connector      string            `json:"connector"`
	ExternalKey    string            `json:"external_key"`
	Tags           []string          `json:"tags"`
	Fields         map[string]string `json:"fields"`
	Metrics        map[string]int64  `json:"metrics"`
	Zone           store.Zone        `json:"zone"`
	CursorPosition *string           `json:"cursor_position"`
	FirstSeenTS    string            `json:"first_seen_ts"`
	LastSeenTS     string            `json:"last_seen_ts"`
	// MetricsReadTS is when the metrics were last taken from the source, by
	// an arrival or by a refresh of an item in review, and null where no read
	// stamped them.
	MetricsReadTS *string `json:"metrics_read_ts"`
}

// OutputView is one stage's output, with a parse's units counted and each
// finding beside its span.
type OutputView struct {
	Stage           string        `json:"stage"`
	Producer        string        `json:"producer"`
	ProducerVersion string        `json:"producer_version"`
	Lens            *string       `json:"lens"`
	LensVersion     *string       `json:"lens_version"`
	NoteDigest      *string       `json:"note_digest"`
	InputProducer   *string       `json:"input_producer"`
	InputVersion    *string       `json:"input_version"`
	State           string        `json:"state"`
	Units           *int          `json:"units"`
	Findings        []FindingView `json:"findings"`
	RulesVersion    *string       `json:"rules_version"`
	// HiddenCharactersRemoved is how many characters the scrub removed from a
	// done parse's units before they were stored, and absent on every other
	// output and on a parse stored before the scrub.
	HiddenCharactersRemoved *int            `json:"hidden_characters_removed,omitempty"`
	Answer                  json.RawMessage `json:"answer"`
	RunID                   *string         `json:"run_id"`
	DispatchID              *string         `json:"dispatch_id"`
	Model                   *string         `json:"model"`
	Effort                  *string         `json:"effort"`
	AnsweredModel           *string         `json:"answered_model"`
	Tokens                  *store.Tokens   `json:"tokens"`
	Error                   *string         `json:"error"`
}

// FindingView is one scanner finding and the text it matched.
type FindingView struct {
	store.Finding
	Span *string `json:"span"`
}

// DecisionView is one gate's decision.
type DecisionView struct {
	Gate           string           `json:"gate"`
	Verdict        string           `json:"verdict"`
	DecidedBy      string           `json:"decided_by"`
	Confidence     *float64         `json:"confidence"`
	Cause          string           `json:"cause"`
	Destination    *string          `json:"destination"`
	Note           *string          `json:"note"`
	Lens           *string          `json:"lens"`
	Playlist       *string          `json:"playlist"`
	LikedMatch     *store.RuleMatch `json:"liked_match"`
	Marks          []string         `json:"marks"`
	SortedLabel    *string          `json:"sorted_label"`
	GuessedLabel   *string          `json:"guessed_label"`
	ClientID       *string          `json:"client_id"`
	Presented      *store.Presented `json:"presented"`
	DecidedAfterMS *int64           `json:"decided_after_ms"`
	DecidedTS      string           `json:"decided_ts"`
}

// DeliveryView is one delivery to one destination.
type DeliveryView struct {
	Destination   string  `json:"destination"`
	DestinationID *string `json:"destination_id"`
	Outcome       string  `json:"outcome"`
	Attempts      int     `json:"attempts"`
	LastError     *string `json:"last_error"`
	Playlist      *string `json:"playlist"`
	// Description is a book's chapter's, from its book's newest
	// chapter-descriptions answer. DescriptionDeliveredTS is when its write
	// ended. DescriptionWritten is the text that the destination's record
	// took, and null where the record kept a description that someone else
	// wrote. Each is null until then, and for every other item.
	Description            *string `json:"description"`
	DescriptionDeliveredTS *string `json:"description_delivered_ts"`
	DescriptionWritten     *string `json:"description_written"`
	// UnclaimedCapability is the capability of the delivery's queued task
	// where no worker heard from lately holds it, and null otherwise.
	UnclaimedCapability *string `json:"unclaimed_capability"`
}

// ParseAnswer is what GET /api/v1/items/{key}/parse answers:
// schemas/item-parse.schema.json. Text is the units' text in order, joined by
// a blank line.
type ParseAnswer struct {
	SchemaVersion    int            `json:"schema_version"`
	Key              string         `json:"key"`
	Zone             store.Zone     `json:"zone"`
	Title            *string        `json:"title"`
	URL              *string        `json:"url"`
	MediaType        string         `json:"media_type"`
	Extractor        string         `json:"extractor"`
	ExtractorVersion string         `json:"extractor_version"`
	Text             string         `json:"text"`
	Units            []store.Unit   `json:"units"`
	RulesVersion     *string        `json:"rules_version"`
	Findings         []ParseFinding `json:"findings"`
}

// ParseFinding is one finding of the newest scan of the parse, with the text
// it matched. Its offset counts bytes from its unit's start.
type ParseFinding struct {
	store.Finding
	Span string `json:"span"`
}

// ItemRoutes are the routes for a person or a service holding
// ingestion.items.read to read items. A key in the path is one escaped
// segment, such as reddit%2Ft3_aq7ggd, and a URL there resolves to its key.
// The parse route answers the item's newest done parse, or the newest of the
// extractor and at the version that its query names.
func ItemRoutes(st *store.Store, log *slog.Logger) Routes {
	if log == nil {
		log = slog.Default()
	}
	h := itemHandlers{store: st, log: log}
	return func(r *Router) {
		r.Handle(RouteItems, h.list)
		r.Handle(RouteItem, h.show)
		r.Handle(RouteItemParse, h.parse)
	}
}

type itemHandlers struct {
	store *store.Store
	log   *slog.Logger
}

func (h itemHandlers) list(w http.ResponseWriter, r *http.Request) {
	query, ok := readQuery[ItemsQuery](w, r)
	if !ok {
		return
	}
	page := store.ItemPage{Limit: DefaultItemsListed, After: query.After, Outcome: query.Outcome, Chapters: query.Chapters}
	if query.Limit != nil {
		if *query.Limit < 1 {
			Refuse(w, http.StatusBadRequest, CodeInvalidQuery, "limit is a whole number from 1, not %d", *query.Limit)
			return
		}
		page.Limit = min(*query.Limit, MaxItemsListed)
	}
	records, next, err := h.store.Items(r.Context(), page)
	switch {
	case errors.Is(err, store.ErrBadCursor):
		Refuse(w, http.StatusBadRequest, CodeInvalidQuery, "after is the next cursor a list answered, not %q", page.After)
		return
	case errors.Is(err, store.ErrUnknownOutcome):
		Refuse(w, http.StatusBadRequest, CodeInvalidQuery, "outcome is one of %s, or left out for every item, not %q", strings.Join(store.Outcomes, ", "), page.Outcome)
		return
	case err != nil:
		h.internal(w, r, "list items", err)
		return
	}
	answer := ItemsAnswer{SchemaVersion: ItemsListVersion, Items: make([]ItemListed, 0, len(records))}
	if next != "" {
		answer.Next = &next
	}
	for _, rec := range records {
		answer.Items = append(answer.Items, itemListed(rec))
	}
	JSON(w, http.StatusOK, answer)
}

func (h itemHandlers) show(w http.ResponseWriter, r *http.Request) {
	key, err := itemkey.Resolve(r.PathValue("key"))
	if err != nil {
		Refuse(w, http.StatusBadRequest, CodeInvalidKey, "%v", err)
		return
	}
	rec, err := h.store.Item(r.Context(), key)
	if errors.Is(err, store.ErrNoItem) {
		Refuse(w, http.StatusNotFound, CodeItemNotFound, "no item %s", key)
		return
	}
	if err != nil {
		h.internal(w, r, "read an item", err)
		return
	}
	w.Header().Add("Vary", "Accept")
	if asksForResource(r) {
		h.showResource(w, r, rec)
		return
	}
	answer := itemAnswer(rec)
	if answer.Undelivered, err = h.undelivered(r.Context(), rec); err != nil {
		h.internal(w, r, "read the set in force", err)
		return
	}
	claimed, err := Claimed(r.Context(), h.store)
	if err != nil {
		h.internal(w, r, "read the workers", err)
		return
	}
	markUnclaimed(rec, answer.Deliveries, claimed)
	holds, err := h.store.HeldConnectors(r.Context())
	if err != nil {
		h.internal(w, r, "read the held connectors", err)
		return
	}
	answer.Waiting = waitingView(rec, claimed, holds)
	JSON(w, http.StatusOK, answer)
}

// showResource answers rec as its resource, with the items it produced as its
// children.
func (h itemHandlers) showResource(w http.ResponseWriter, r *http.Request, rec store.ItemRecords) {
	children, err := h.store.Children(r.Context(), rec.Item.Key)
	if err != nil {
		h.internal(w, r, "read the item's children", err)
		return
	}
	resource, err := itemResource(rec, children)
	if err != nil {
		h.internal(w, r, "build the item's resource", err)
		return
	}
	writeResource(w, resource)
}

// Claimed is each capability that a worker heard from within
// WorkersHeardWithin holds, so a queued task of any other waits on no worker.
func Claimed(ctx context.Context, st *store.Store) (map[string]bool, error) {
	workers, _, err := st.Workers(ctx, store.Stamp(st.Now().Add(-WorkersHeardWithin)))
	if err != nil {
		return nil, err
	}
	held := map[string]bool{}
	for _, w := range workers {
		for _, c := range w.Capabilities {
			held[c] = true
		}
	}
	return held, nil
}

// waitingView is why rec's item waits at the model stage that holds it, and
// nil where none does. holds names each connector that a person holds.
func waitingView(rec store.ItemRecords, claimed, holds map[string]bool) *WaitingView {
	stage := rec.WaitingAt()
	if stage == "" {
		return nil
	}
	v := &WaitingView{Stage: stage}
	for _, t := range rec.Tasks {
		if t.Stage == stage && (t.State == store.TaskQueued || t.State == store.TaskLeased) {
			v.Capability, v.HeldBy, v.LastError = t.Capability, t.HeldBy, t.Error
		}
	}
	var dispatched *store.Output
	for i, o := range rec.Outputs {
		if o.Stage == stage && o.State == store.OutputWaiting && o.DispatchID != nil {
			dispatched = &rec.Outputs[i]
		}
	}
	switch {
	case v.HeldBy != nil && holds[*v.HeldBy]:
		v.Reason = WaitingHeld
		v.Message = fmt.Sprintf("connector %s is held until `ingestion connectors release %s`", *v.HeldBy, *v.HeldBy)
	case v.HeldBy != nil:
		v.Reason = WaitingFirstFill
		v.Message = fmt.Sprintf("the first fill of connector %s holds it until `ingestion connectors release %s`", *v.HeldBy, *v.HeldBy)
	case dispatched != nil:
		v.Reason, v.DispatchID = WaitingDispatched, dispatched.DispatchID
		v.Message = fmt.Sprintf("dispatch %s has not answered", *dispatched.DispatchID)
		if dispatched.Error != nil {
			v.Message += ": " + *dispatched.Error
		}
	case v.Capability != "" && !claimed[v.Capability]:
		v.Reason = WaitingUnclaimed
		v.Message = fmt.Sprintf("no worker heard from lately claims %s tasks. A worker claims them once its config names a [model] adapter", v.Capability)
	default:
		v.Reason = WaitingQueued
		v.Message = "a worker claims its task next"
	}
	if v.LastError != nil {
		v.Message += ". Its last try did not go through: " + *v.LastError
	}
	return v
}

// undelivered is why rec's item reaches no deliverer where route.Due sends it
// somewhere under the set in force, and nil where it does.
func (h itemHandlers) undelivered(ctx context.Context, rec store.ItemRecords) (*UndeliveredView, error) {
	set, err := connectors.AppliedSet(ctx, h.store)
	if err != nil {
		return nil, err
	}
	side, _ := rec.NewestDecision(store.GateSide)
	read, _ := rec.NewestDecision(store.GateRead)
	due, _, err := route.Due(ctx, h.store, set, rec.Item, side, read)
	if err != nil {
		return nil, err
	}
	u := due.Undelivered
	if u == nil {
		return nil, nil
	}
	return &UndeliveredView{Reason: u.Reason, Side: u.Side, Destination: optional(u.Destination), Message: u.Error()}, nil
}

// markUnclaimed names, on each of views whose delivery waits on a queued task,
// the task's capability where it is not claimed. So a delivery that nothing
// here can write reads apart from one that its destination failed.
func markUnclaimed(rec store.ItemRecords, views []DeliveryView, claimed map[string]bool) {
	waiting := map[string]string{}
	for _, t := range rec.Tasks {
		if t.Stage == store.StageDeliver && t.State == store.TaskQueued && t.Destination != nil {
			waiting[*t.Destination] = t.Capability
		}
	}
	for i, v := range views {
		if capability, ok := waiting[v.Destination]; ok && !claimed[capability] {
			views[i].UnclaimedCapability = &capability
		}
	}
}

func (h itemHandlers) parse(w http.ResponseWriter, r *http.Request) {
	key, err := itemkey.Resolve(r.PathValue("key"))
	if err != nil {
		Refuse(w, http.StatusBadRequest, CodeInvalidKey, "%v", err)
		return
	}
	query, ok := readQuery[ParsePickQuery](w, r)
	if !ok {
		return
	}
	pick := store.ParsePick{Extractor: query.Extractor, Version: query.Version}
	p, err := h.store.Parse(r.Context(), key, pick)
	switch {
	case errors.Is(err, store.ErrNoItem):
		Refuse(w, http.StatusNotFound, CodeItemNotFound, "no item %s", key)
		return
	case errors.Is(err, store.ErrNoParse):
		Refuse(w, http.StatusNotFound, CodeParseNotFound, "%s holds no done parse%s", key, pickWords(pick))
		return
	case err != nil:
		h.internal(w, r, "read a parse", err)
		return
	}
	JSON(w, http.StatusOK, parseAnswer(p))
}

// parseAnswer is p as the parse routes answer it, with the findings of the
// newest scan that read it.
func parseAnswer(p store.Parse) ParseAnswer {
	answer := ParseAnswer{
		SchemaVersion: 1, Key: p.Item.Key, Zone: p.Item.Zone, Title: p.Item.Title, URL: p.Item.URL, MediaType: p.Item.MediaType,
		Extractor: p.Output.Producer, ExtractorVersion: p.Output.ProducerVersion, Text: p.Text(), Units: p.Units,
		Findings: []ParseFinding{},
	}
	if answer.Units == nil {
		answer.Units = []store.Unit{}
	}
	if p.Scan != nil {
		rules := store.ScanRules(p.Scan.ProducerVersion)
		answer.RulesVersion = &rules
		for i, f := range p.Scan.Findings {
			finding := ParseFinding{Finding: f}
			if i < len(p.Scan.Spans) {
				finding.Span = p.Scan.Spans[i].Span
			}
			answer.Findings = append(answer.Findings, finding)
		}
	}
	return answer
}

// pickWords is the extractor and version that pick narrows to, as a phrase.
func pickWords(pick store.ParsePick) string {
	out := ""
	if pick.Extractor != "" {
		out += " from " + pick.Extractor
	}
	if pick.Version != "" {
		out += " at version " + pick.Version
	}
	return out
}

func (h itemHandlers) internal(w http.ResponseWriter, r *http.Request, what string, err error) {
	h.log.ErrorContext(r.Context(), what, "error", err, "path", r.URL.Path)
	Refuse(w, http.StatusInternalServerError, CodeInternal, "the server could not %s", what)
}

func itemAnswer(rec store.ItemRecords) ItemAnswer {
	it := rec.Item
	a := ItemAnswer{
		SchemaVersion: ItemVersion,
		Item: ItemView{
			Key: it.Key, Zone: it.Zone, MediaType: it.MediaType, Title: it.Title, URL: it.URL, SourceTS: it.SourceTS, BlobSHA256: it.BlobSHA256,
			ParentKey: it.ParentKey, FlowID: it.FlowID, Phase: rec.Phase(), WaitingAt: optional(rec.WaitingAt()), CreatedTS: it.CreatedTS,
		},
		Homes: []HomeView{}, Sightings: []SightingView{}, Outputs: []OutputView{}, Decisions: []DecisionView{}, Deliveries: []DeliveryView{},
		Sections: []SectionView{}, Progress: rec.Progress(), ScanCleared: store.ScanCleared(rec.Item, rec.Outputs),
	}
	if rec.Blob != nil {
		a.Item.SizeBytes, a.Item.MD5 = &rec.Blob.SizeBytes, &rec.Blob.MD5
	}
	for _, h := range rec.Homes {
		a.Homes = append(a.Homes, HomeView{Root: h.Root, Path: h.Path, ModifiedTS: h.ModifiedTS, FoundTS: h.FoundTS, GoneTS: h.GoneTS})
	}
	for _, s := range rec.Sightings {
		a.Sightings = append(a.Sightings, SightingView{
			Connector: s.Connector, ExternalKey: s.ExternalKey, Tags: s.Tags, Fields: s.Fields, Metrics: s.Metrics, Zone: s.Zone,
			CursorPosition: s.CursorPosition, FirstSeenTS: s.FirstSeenTS, LastSeenTS: s.LastSeenTS, MetricsReadTS: s.MetricsReadTS,
		})
	}
	for _, o := range rec.Outputs {
		a.Outputs = append(a.Outputs, outputView(rec, o))
	}
	if quality := store.NewestDone(rec.Outputs, store.StageQuality); quality != nil && len(quality.Answer) > 0 {
		a.QualityAnswer = quality.Answer
	}
	if read := store.NewestDone(rec.Outputs, store.StageModelRead); read != nil {
		view := outputView(rec, *read)
		a.ModelRead = &view
	}
	for _, d := range rec.Decisions {
		a.Decisions = append(a.Decisions, decisionView(d))
	}
	for _, d := range rec.Deliveries {
		a.Deliveries = append(a.Deliveries, DeliveryView{
			Destination: d.Destination, DestinationID: d.DestinationID, Outcome: d.Outcome, Attempts: d.Attempts, LastError: d.LastError,
			Playlist: d.Playlist, Description: d.Description, DescriptionDeliveredTS: d.DescriptionDeliveredTS,
			DescriptionWritten: d.DescriptionWritten,
		})
	}
	for _, s := range rec.Sections {
		a.Sections = append(a.Sections, SectionView{
			Producer: s.Producer, ProducerVersion: s.ProducerVersion, N: s.N, ParentN: s.ParentN, Level: s.Level, Kind: s.Kind, Title: s.Title,
			PDFPageStart: s.PDFPageStart, PDFPageEnd: s.PDFPageEnd, PrintedPageStart: s.PrintedPageStart, PrintedPageEnd: s.PrintedPageEnd,
			StartPlacedBy: s.StartPlacedBy, ChildKey: s.ChildKey,
		})
	}
	a.Suggestion = suggestion(rec)
	return a
}

// outputView is o as the item route lists it, with a parse's units counted
// and each finding beside its span.
func outputView(rec store.ItemRecords, o store.Output) OutputView {
	view := OutputView{
		Stage: o.Stage, Producer: o.Producer, ProducerVersion: o.ProducerVersion, Lens: o.Lens, LensVersion: o.LensVersion,
		NoteDigest: o.NoteDigest, InputProducer: o.InputProducer, InputVersion: o.InputVersion, State: o.State, Answer: o.Answer, RunID: o.RunID, DispatchID: o.DispatchID, Model: o.Model, Effort: o.Effort,
		AnsweredModel: o.AnsweredModel, Tokens: o.Tokens, Error: o.Error, RulesVersion: o.RulesVersion,
		HiddenCharactersRemoved: o.HiddenCharactersRemoved,
	}
	if n, ok := rec.UnitCount(o); ok {
		view.Units = &n
	}
	if o.Findings != nil {
		view.Findings = []FindingView{}
	}
	for i, f := range o.Findings {
		finding := FindingView{Finding: f}
		if i < len(o.Spans) {
			finding.Span = &o.Spans[i].Span
		}
		view.Findings = append(view.Findings, finding)
	}
	return view
}

// SectionView is one entry of an item's sections, as the sections table holds
// it.
type SectionView struct {
	Producer         string  `json:"producer"`
	ProducerVersion  string  `json:"producer_version"`
	N                int     `json:"n"`
	ParentN          *int    `json:"parent_n"`
	Level            int     `json:"level"`
	Kind             string  `json:"kind"`
	Title            *string `json:"title"`
	PDFPageStart     int     `json:"pdf_page_start"`
	PDFPageEnd       int     `json:"pdf_page_end"`
	PrintedPageStart *string `json:"printed_page_start"`
	PrintedPageEnd   *string `json:"printed_page_end"`
	StartPlacedBy    string  `json:"start_placed_by"`
	ChildKey         *string `json:"child_key"`
}

func decisionView(d store.Decision) DecisionView {
	return DecisionView{
		Gate: d.Gate, Verdict: d.Verdict, DecidedBy: d.DecidedBy, Confidence: d.Confidence, Cause: d.Cause,
		Destination: d.Destination, Note: d.Note, Lens: d.Lens, Playlist: d.Playlist, LikedMatch: d.LikedMatch, Marks: d.Marks, ClientID: d.ClientID,
		SortedLabel: d.SortedLabel, GuessedLabel: d.GuessedLabel,
		Presented: d.Presented, DecidedAfterMS: d.DecidedAfterMS, DecidedTS: d.DecidedTS,
	}
}

func optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
