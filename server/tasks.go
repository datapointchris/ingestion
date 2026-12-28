package server

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/landing"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/store"
)

// ScopeTasksClaim admits a worker to claim tasks, extend their leases and
// report them.
const ScopeTasksClaim = "ingestion.tasks.claim"

const (
	defaultLease = 5 * time.Minute
	minLease     = 10 * time.Second
	maxLease     = time.Hour
	maxClaim     = 50
)

var (
	errDeliveryOutsideDeliver  = errors.New("only a deliver or deliver-description task reports a delivery")
	errBadDelivery             = errors.New("the delivery is not one the store records")
	errArrivalsOutsideDonePoll = errors.New("only a poll that ends done reports arrivals or a cursor")
	errMetricsOutsideRefresh   = errors.New("only a refresh of a source's metrics reports metrics")
	errKindsOutsideRefresh     = errors.New("only a kinds-refresh reports kinds")
	errPageOutsideParse        = errors.New("only an item's parse reports a page that it fetched")
)

// MaxListed is the most tasks one list answers.
const MaxListed = 1000

// ClaimRequest is a worker asking for up to Max tasks whose capability it
// holds, each leased for LeaseSeconds. MaxByCapability bounds how many of
// each capability it names the claim leases, such as a worker whose slot
// limit for one capability holds one of its slots free for the rest.
// Each of SlotGroups bounds the tasks of its capabilities together, such as
// two heavy parses where the worker's memory holds one. A capability sits in
// one group at most, and MaxByCapability names no grouped one.
// ClaimAfter holds the claim back from each task of a capability it names
// until the task has waited that many seconds since it was queued, so a
// worker that sends none, such as a desk's, claims it first. The claim leases
// no task that a worker of the caller's declined.
type ClaimRequest struct {
	WorkerID        string               `json:"worker_id"`
	Capabilities    []string             `json:"capabilities"`
	Version         string               `json:"version"`
	StartedTS       string               `json:"started_ts"`
	Max             int                  `json:"max"`
	MaxByCapability map[string]int       `json:"max_by_capability,omitempty"`
	SlotGroups      map[string]SlotGroup `json:"slot_groups,omitempty"`
	ClaimAfter      map[string]int       `json:"claim_after,omitempty"`
	LeaseSeconds    int                  `json:"lease_seconds"`
}

// SlotGroup is the capabilities of one slot group in a claim, and the most of
// them together that the claim leases.
type SlotGroup struct {
	Capabilities []string `json:"capabilities"`
	Max          int      `json:"max"`
}

// LeasedTask is one leased task, with the token for every heartbeat and
// report on it. A stage's task names its item. A poll names its connector,
// and its capability is poll:<source>, so each source's handler claims its
// own. A refresh of a source's metrics names its source, and its capability
// is refresh-metrics:<source>.
type LeasedTask struct {
	ID      string  `json:"id"`
	ItemKey *string `json:"item_key"`
	// FlowID is the flow of the task's item, a W3C trace id, which each call
	// that the task makes for the item carries in its traceparent. A task
	// that names no item carries none.
	FlowID         string  `json:"flow_id,omitempty"`
	Connector      *string `json:"connector"`
	Source         *string `json:"source,omitempty"`
	Stage          string  `json:"stage"`
	Capability     string  `json:"capability"`
	Attempts       int     `json:"attempts"`
	LeaseToken     int64   `json:"lease_token"`
	LeaseExpiresTS string  `json:"lease_expires_ts"`
	// WaitedSeconds is how long before this claim a report first said the
	// task waits, and 0 where none has.
	WaitedSeconds int64 `json:"waited_seconds,omitempty"`
	// MediaType and BlobSHA256 are the item's, so a worker reads its bytes
	// holding no scope to read items. A poll carries neither, and BlobSHA256
	// is null where the item holds no bytes.
	MediaType  string  `json:"media_type"`
	BlobSHA256 *string `json:"blob_sha256"`
	// Zone and LandedTS are the item's too, so a deliverer writes it holding
	// no scope to read items. A delivery's task carries the delivery's Title,
	// URL, SourceTS, Path, Playlist and Chapter, as they were when it was
	// first queued, so a retry sends what the first attempt sent. Every other
	// task carries the item's Title and URL alone, and a poll carries none of
	// them.
	Zone     store.Zone `json:"zone,omitempty"`
	LandedTS string     `json:"landed_ts,omitempty"`
	store.DeliverySnapshot
	// Chapters is a chapter-descriptions task's: each chapter of the book as
	// its newest sections held it when claimed, which the prompt quotes and
	// the answer names by number. Every other task carries none.
	Chapters []store.ChapterOutline `json:"chapters,omitempty"`
	// Description, DescriptionWritten and DestinationID are a
	// deliver-description task's. Description is the text that its delivery
	// keeps. DescriptionWritten is the text that the record last took from
	// ingestion, which the write may replace. DestinationID is the
	// destination's id for the record that the delivery settled on. Every
	// other task carries none of them.
	Description        *string `json:"description,omitempty"`
	DescriptionWritten *string `json:"description_written,omitempty"`
	DestinationID      *string `json:"destination_id,omitempty"`
	// Destination names where a deliver task writes its item, and is null
	// for every other task.
	Destination *string `json:"destination"`
	// StageOutputs are the item's outputs at a model stage's task's stage,
	// so a task whose run is already dispatched follows that run rather than
	// starting another. Every other task carries none.
	StageOutputs []StageOutput `json:"stage_outputs,omitempty"`
	// Parse is the done parse that the prompt of a model stage's task quotes,
	// as the claim read it: the item's reading parse, or the one extractor's
	// that the stage reads. The task's call reads it, and its output names it.
	// It is absent where the stage quotes no parse or the item holds none.
	Parse *store.ParseRef `json:"parse,omitempty"`
	// ScanRules is a scan judge's task's: the rules of the newest done scan
	// of Parse as the claim read it, whose findings the judge reads. Its
	// output names those rules, so a scan by new rules is judged again. It
	// is absent on every other task, and where no scan read the parse.
	ScanRules *string `json:"scan_rules,omitempty"`
	// Lens, Note and NoteDraft are a model read's task's: the lens of the
	// item's newest read decision, the note that a person wrote on it, and
	// the note stage's draft where the decision took one instead. A draft
	// never rides in Note, so a reader that knows only Note never reads a
	// model's draft as the owner's. A note task carries Lens alone, and every
	// other task none of them.
	Lens      *string `json:"lens,omitempty"`
	Note      *string `json:"note,omitempty"`
	NoteDraft *string `json:"note_draft,omitempty"`
	// Model is a measurement arm's task's. The task asks its run for this
	// model in place of the worker's configured one. Every other task
	// carries none.
	Model *string `json:"model,omitempty"`
	// Cursor and Declaration are a poll's: its connector's position, where an
	// earlier poll moved it, and the connector's declaration as the set in
	// force holds it, so the source's handler reads what its connector names.
	// Declaration is absent where the connector is missing from the set in
	// force. Every other task carries neither.
	Cursor      *string         `json:"cursor,omitempty"`
	Declaration json.RawMessage `json:"declaration,omitempty"`
	// Sighting is a delete task's: the sighting whose source the task removes
	// the item from. Every other task carries none.
	Sighting *LeasedSighting `json:"sighting,omitempty"`
	// ProposalID and Proposal are a prompt-proposal task's: the prompt proposal that
	// it drafts, and the misses that the draft reads. Its StageOutputs hold
	// the proposal's run, once one was sent. Every other task carries
	// neither.
	ProposalID *string         `json:"proposal_id,omitempty"`
	Proposal   *LeasedProposal `json:"proposal,omitempty"`
	// Keys are a refresh-metrics task's: the key of each item in review that
	// a connector of its source sighted, as the claim read them, whose
	// metrics the task reads again. Every other task carries none.
	Keys []string `json:"keys,omitempty"`
	// Kind is the fleet kind that a model stage's task dispatches, where its
	// stage dispatches one, as the claim read the item. Every other task
	// carries none.
	Kind *LeasedKind `json:"kind,omitempty"`
	// Labels are a topics task's: each capture label of the set in force as
	// the claim read it, which the split's guess picks one of. A set that
	// declares none leaves it empty, and every other task carries none.
	Labels []CaptureLabelView `json:"labels,omitempty"`
	// Examples are a topics task's: the parts that a person sorted under a
	// capture label whose text is most like the capture's, at most
	// TopicsExamples of them, the most like it first, as the claim read them.
	// The split's guess learns from them. Every other task carries none.
	Examples []store.SortedPart `json:"examples,omitempty"`
}

// TopicsExamples is how many sorted parts a topics task's claim hands it, and
// TopicsQueryTerms how many of the capture's words it reads them by, so an
// hour-long take's query stays bounded.
const (
	TopicsExamples   = 8
	TopicsQueryTerms = 32
)

// examples are the sorted parts most like parse's text, which a topics
// task's claim hands it. It reads on the read pool after the claim's write
// commits, as the kinds' templates are read. A read that fails costs only the
// examples, so it logs the failure and hands none.
func (h taskHandlers) examples(ctx context.Context, key string, parse *store.Output) []store.SortedPart {
	if parse == nil {
		return nil
	}
	read, err := h.store.Parse(ctx, key, store.ParsePick{Extractor: parse.Producer, Version: parse.ProducerVersion})
	if err == nil {
		var parts []store.SortedPart
		if parts, err = h.store.SortedPartsLike(ctx, store.QueryTerms(read.Units, TopicsQueryTerms), TopicsExamples); err == nil {
			return parts
		}
	}
	h.log.ErrorContext(ctx, "read the sorted parts like a capture, so its split quotes no example", "item", key, "error", err)
	return nil
}

// LeasedKind is the fleet kind that a task dispatches, such as
// ingestion.item.critique.philosophical, and the template that the store holds
// of it. PromptVersion and Sections are absent where the store holds no
// template of the kind, as before the worker's first kinds-refresh.
type LeasedKind struct {
	Name string `json:"name"`
	// Basis is how the stage picked the kind among its kinds, such as the
	// critique's judge, low-quality or none-named, and absent where the stage
	// dispatches one kind.
	Basis string `json:"basis,omitempty"`
	// Lens is the lens that the kind reads its item under, as a note's draft
	// and a model read do, and absent for a kind that reads under none.
	Lens          string   `json:"lens,omitempty"`
	PromptVersion string   `json:"prompt_version,omitempty"`
	Sections      []string `json:"sections,omitempty"`
}

// leasedKind is the kind that task dispatches, as its stage registered with
// store.RegisterKindStage, with the template that templates holds of it, and
// nil where its stage dispatches none. A task with no item, such as a prompt
// proposal's draft, picks its kind from no item's records.
func leasedKind(ctx context.Context, st *store.Store, templates store.KindTemplates, task store.Leased) (*LeasedKind, error) {
	stage, ok := store.KindStageOf(task.Stage)
	if !ok {
		return nil, nil
	}
	var r store.ItemRecords
	if task.ItemKey != nil {
		var err error
		if r, err = st.Item(ctx, *task.ItemKey); err != nil {
			return nil, err
		}
	}
	k := &LeasedKind{}
	k.Name, k.Basis = stage.Pick(r)
	if i := slices.IndexFunc(stage.Kinds, func(l store.LibraryKind) bool { return l.Name == k.Name }); i >= 0 {
		k.Lens = stage.Kinds[i].Lens
	}
	if t, held := templates.Of(k.Name); held {
		k.PromptVersion, k.Sections = t.PromptVersion, t.Sections
	}
	return k, nil
}

// Answers is the note that a model read's task answers: the person's note
// where the task carries one, the draft otherwise, and nil with neither.
func (t LeasedTask) Answers() *string {
	if store.NoteDigest(t.Note) != nil {
		return t.Note
	}
	return t.NoteDraft
}

// LeasedProposal is the prompt proposal that a prompt-proposal task drafts: the
// prompt it changes, at the version it changes, and the misses labeled after
// LabeledAfter, through LabeledThrough, as one JSON array.
type LeasedProposal struct {
	Prompt        string `json:"prompt"`
	PromptVersion string `json:"prompt_version"`
	// PromptText is the template of the prompt at PromptVersion, which the
	// draft's edits apply to.
	PromptText     string          `json:"prompt_text"`
	LabeledAfter   *string         `json:"labeled_after"`
	LabeledThrough string          `json:"labeled_through"`
	MissCount      int             `json:"miss_count"`
	Misses         json.RawMessage `json:"misses"`
}

// LeasedSighting is one connector's sighting of a delete task's item, which
// the task removes from that connector's source: the source's own key for the
// item, and the fields read from its payload, such as a playlist item's id.
type LeasedSighting struct {
	Connector   string            `json:"connector"`
	ExternalKey string            `json:"external_key"`
	Fields      map[string]string `json:"fields"`
}

// StageOutput is one output that a model stage's task carries: which prompt
// wrote it over which parse, how far it got, and the dispatch it waits on.
// Error is why a waiting one has not started, or why a failed one failed.
type StageOutput struct {
	Producer        string  `json:"producer"`
	ProducerVersion string  `json:"producer_version"`
	NoteDigest      *string `json:"note_digest"`
	InputProducer   *string `json:"input_producer"`
	InputVersion    *string `json:"input_version"`
	State           string  `json:"state"`
	DispatchID      *string `json:"dispatch_id"`
	Model           *string `json:"model"`
	Effort          *string `json:"effort"`
	Error           *string `json:"error"`
}

// ClaimAnswer is every task that the claim leased, and none where nothing waits.
type ClaimAnswer struct {
	Tasks []LeasedTask `json:"tasks"`
}

// HeartbeatRequest extends a lease by LeaseSeconds from now.
type HeartbeatRequest struct {
	Token        int64 `json:"token"`
	LeaseSeconds int   `json:"lease_seconds"`
}

// Report outcomes. OutcomeDeclined hands a task whose run failed back, so
// another caller's worker runs it, and no claim of this caller's leases it
// again.
const (
	OutcomeDone     = "done"
	OutcomeFailed   = "failed"
	OutcomeRetry    = "retry"
	OutcomeDeclined = "declined"
)

// ReportRequest ends a lease with the result of the task's run, under the
// token that holds the lease. A retry's wait travels in whole seconds.
type ReportRequest struct {
	Token             int64 `json:"token"`
	RetryAfterSeconds int   `json:"retry_after_seconds,omitempty"`
	TaskResult
}

// TaskResult is how a worker's run of a task ended, as its handler answers it
// and its report carries it. Outputs are the stage's records for the task's
// item, and Delivery is how a deliver task's write ended. Arrivals are what a
// poll that ends done found at its source, in source order, and Cursor the
// connector's next position, where the poll moves it. Metrics are what a
// refresh of a source's metrics read again, however it ended, so a refresh
// stopped partway keeps what it read. Each is written in the same transaction
// that ends the lease. A poll that ends done has reported every item its
// source holds past its cursor, so a connector scheduled once never polls
// after it.
type TaskResult struct {
	// Outcome is OutcomeDone, OutcomeFailed, OutcomeRetry or OutcomeDeclined.
	// A declined task reports no outputs, delivery, metrics or kinds.
	Outcome string  `json:"outcome"`
	Error   *string `json:"error,omitempty"`
	// RetryAfter is how long a retry waits before its next claim. The report
	// carries it as RetryAfterSeconds.
	RetryAfter time.Duration `json:"-"`
	// Wait marks a retry that waits on the far end, or on a stopping worker,
	// rather than one that a fault in the run caused. Such a retry spends no
	// attempt, and the service counts how long the task has waited since the
	// first, as the claim's waited_seconds.
	Wait     bool            `json:"wait,omitempty"`
	Outputs  []ReportOutput  `json:"outputs,omitempty"`
	Delivery *ReportDelivery `json:"delivery,omitempty"`
	Arrivals []ReportArrival `json:"arrivals,omitempty"`
	Cursor   *string         `json:"cursor,omitempty"`
	Metrics  []ReportMetrics `json:"metrics,omitempty"`
	// Page is the page that a parse fetched and kept for an item that held
	// no bytes, which the service makes the item's bytes.
	Page *ReportPage `json:"page,omitempty"`
	// Kinds are the templates that a kinds-refresh read from fleet's daemon,
	// however it ended. The service keeps each as its kind's version in
	// force, and stamps the read.
	Kinds []ReportKindTemplate `json:"kinds,omitempty"`
}

// ReportKindTemplate is one kind's template as fleet's daemon answered it to
// a kinds-refresh.
type ReportKindTemplate struct {
	Kind string `json:"kind"`
	// Row is the inventory row that the kind runs under, and Definition the
	// definition that its last segment names, absent for a row that runs as
	// itself.
	Row        string  `json:"row"`
	Definition *string `json:"definition,omitempty"`
	// Source is the template's path in the library.
	Source string `json:"source"`
	// SourceText is the bytes of that file at the library's commit,
	// unexpanded, where the daemon answered them. A drafted change to the
	// prompt applies its edits to this text.
	SourceText    *string           `json:"source_text,omitempty"`
	PromptVersion string            `json:"prompt_version"`
	Relabel       *string           `json:"relabel,omitempty"`
	Inputs        map[string]string `json:"inputs"`
	Sections      []string          `json:"sections,omitempty"`
	ReadCommands  []string          `json:"read_commands,omitempty"`
	LibraryCommit string            `json:"library_commit"`
}

// ReportPage is the page that a parse GET at its item's URL, because the item
// held no bytes, and kept through the blob route before it reported. serve
// makes it the item's bytes in the write that ends the lease, whatever the
// parse's outcome, where the item still holds none. Title is the page's own
// title, which fills an item that holds no title, and is outsider text.
// MediaType is the type that the item takes where the page is not of the
// type that the item landed as, such as a PDF. The item's parse is then the
// parse of that type's extractor, and MediaType is "" otherwise.
type ReportPage struct {
	BlobSHA256 string `json:"blob_sha256"`
	Title      string `json:"title,omitempty"`
	MediaType  string `json:"media_type,omitempty"`
}

// ReportMetrics is one item's metrics as a refresh read them again at its
// source, by name, such as a video's views. serve writes them onto each
// sighting of the item by a connector of the task's source, and stamps when
// they were read. It changes nothing else of the sighting.
type ReportMetrics struct {
	Key     string           `json:"key"`
	Metrics map[string]int64 `json:"metrics"`
}

// ReportArrival is one item that a poll found at its source. serve lands it
// under the poll's connector, with the zone and tags that the set in force
// declares for it. Key or URL names the item, and landing refuses a key that
// the URL does not derive. Title, ExternalKey and Fields are outsider text
// where the connector's zone is outside. Metrics are the source's counts by
// name. SourceTS is when the item was made
// at its source, in RFC 3339.
type ReportArrival struct {
	Key       string `json:"key,omitempty"`
	URL       string `json:"url,omitempty"`
	MediaType string `json:"media_type"`
	Title     string `json:"title,omitempty"`
	// ExternalKey is the source's own key for the item, such as a playlist
	// item's id, which a deleter removes.
	ExternalKey string            `json:"external_key,omitempty"`
	Fields      map[string]string `json:"fields,omitempty"`
	Metrics     map[string]int64  `json:"metrics,omitempty"`
	SourceTS    *string           `json:"source_ts,omitempty"`
	// BlobSHA256 names the item's bytes, which the worker kept through the
	// blob route before it reported the arrival, such as a page's HTML.
	BlobSHA256 *string `json:"blob_sha256,omitempty"`
}

// arrival is a as landing takes it. The connector, zone and tags are left for
// the poll's declaration to fill.
func (a ReportArrival) arrival() (landing.Arrival, error) {
	out := landing.Arrival{
		Key: a.Key, URL: a.URL, MediaType: a.MediaType, Title: a.Title, ExternalKey: a.ExternalKey, Fields: a.Fields, Metrics: a.Metrics,
	}
	if a.BlobSHA256 != nil {
		out.BlobSHA256 = *a.BlobSHA256
	}
	if a.SourceTS != nil {
		at, err := time.Parse(time.RFC3339Nano, *a.SourceTS)
		if err != nil {
			return out, fmt.Errorf("%w: source_ts is an RFC 3339 time, not %q", landing.ErrInvalidArrival, *a.SourceTS)
		}
		out.SourceTime = at
	}
	return out, nil
}

// ReportDelivery is how one write of a deliver task's item ended: its outcome,
// the destination's id for the record that holds the item, and the
// destination's answer where the delivery is pending or refused. A
// deliver-description task that ends done reports one too. Its outcome is
// delivered where the record took the description, and refused where the
// record kept a description that someone else wrote.
type ReportDelivery struct {
	Outcome       string  `json:"outcome"`
	DestinationID *string `json:"destination_id,omitempty"`
	Error         *string `json:"error,omitempty"`
}

// ReportOutput is one output a worker reports: each field of an outputs row
// that the stage's work decides, and a parse's units. The service takes the
// item and stage from the task and stamps the row, so a column the store adds
// for itself never changes what a worker sends.
type ReportOutput struct {
	Producer        string  `json:"producer"`
	ProducerVersion string  `json:"producer_version"`
	Lens            *string `json:"lens,omitempty"`
	LensVersion     *string `json:"lens_version,omitempty"`
	// NoteDigest is store.NoteDigest of the note that a model read answered.
	NoteDigest    *string       `json:"note_digest,omitempty"`
	State         string        `json:"state"`
	BlobSHA256    *string       `json:"blob_sha256,omitempty"`
	DispatchID    *string       `json:"dispatch_id,omitempty"`
	RunID         *string       `json:"run_id,omitempty"`
	Model         *string       `json:"model,omitempty"`
	Effort        *string       `json:"effort,omitempty"`
	AnsweredModel *string       `json:"answered_model,omitempty"`
	Tokens        *store.Tokens `json:"tokens,omitempty"`
	// InputProducer and InputVersion name the parse that a later stage read.
	InputProducer *string `json:"input_producer,omitempty"`
	InputVersion  *string `json:"input_version,omitempty"`
	// Findings and Spans are a scan's. A scan that found nothing sends an empty list,
	// which reads apart from a stage that sends none. RulesVersion is the
	// version of the rules that made them.
	Findings       []store.Finding `json:"findings"`
	RulesVersion   *string         `json:"rules_version,omitempty"`
	Quality        *int            `json:"quality,omitempty"`
	Fit            *int            `json:"fit,omitempty"`
	SideGuess      *string         `json:"side_guess,omitempty"`
	SideConfidence *float64        `json:"side_confidence,omitempty"`
	// Units are a parse's, numbered from 1 in order, which the service writes
	// as rows of parse_units under the producer and its version.
	Units  []store.Unit    `json:"units,omitempty"`
	Spans  []store.Span    `json:"spans"`
	Answer json.RawMessage `json:"answer,omitempty"`
	Error  *string         `json:"error,omitempty"`
}

// run is how o's run went, which every subject's table keeps the same way.
func (o ReportOutput) run() store.StageRun {
	return store.StageRun{
		Producer: o.Producer, ProducerVersion: o.ProducerVersion, State: o.State, DispatchID: o.DispatchID, RunID: o.RunID,
		Model: o.Model, Effort: o.Effort, AnsweredModel: o.AnsweredModel, Tokens: o.Tokens, Answer: o.Answer, Error: o.Error,
	}
}

// output is o as an output row, whose item and stage KeepRun takes from the
// task.
func (o ReportOutput) output() store.Output {
	return store.Output{
		StageRun: o.run(), Lens: o.Lens, LensVersion: o.LensVersion, NoteDigest: o.NoteDigest,
		InputProducer: o.InputProducer, InputVersion: o.InputVersion,
		BlobSHA256: o.BlobSHA256, Findings: o.Findings, RulesVersion: o.RulesVersion, Quality: o.Quality,
		Fit: o.Fit, SideGuess: o.SideGuess, SideConfidence: o.SideConfidence, Spans: o.Spans,
	}
}

// stageOutput is run as a model stage's task carries it.
func stageOutput(run store.StageRun) StageOutput {
	return StageOutput{
		Producer: run.Producer, ProducerVersion: run.ProducerVersion, State: run.State, DispatchID: run.DispatchID,
		Model: run.Model, Effort: run.Effort, Error: run.Error,
	}
}

// itemStageOutput is an item's output o as its model stage's task carries it,
// with the note digest of a model read and the parse that its call quoted.
func itemStageOutput(o store.Output) StageOutput {
	out := stageOutput(o.StageRun)
	out.NoteDigest, out.InputProducer, out.InputVersion = o.NoteDigest, o.InputProducer, o.InputVersion
	return out
}

// TaskView is one task as the list shows it. It leaves out the lease token
// and the task's error, which can quote outsider text, and says in has_error
// whether one is kept.
type TaskView struct {
	ID      string  `json:"id"`
	ItemKey *string `json:"item_key"`
	// Connector names a poll's connector, and the connector whose sighting a
	// delete removes from its source.
	Connector   *string `json:"connector"`
	Destination *string `json:"destination"`
	Model       *string `json:"model"`
	// ProposalID names the prompt proposal that a prompt-proposal task drafts.
	ProposalID *string `json:"proposal_id"`
	// Source names the source whose metrics a refresh-metrics task reads
	// again.
	Source         *string `json:"source"`
	Stage          string  `json:"stage"`
	Capability     string  `json:"capability"`
	State          string  `json:"state"`
	HeldBy         *string `json:"held_by"`
	Lapsed         bool    `json:"lapsed"`
	LeaseHolder    *string `json:"lease_holder"`
	LeaseExpiresTS *string `json:"lease_expires_ts"`
	Attempts       int     `json:"attempts"`
	HasError       bool    `json:"has_error"`
	NotBeforeTS    *string `json:"not_before_ts"`
	WaitingSinceTS *string `json:"waiting_since_ts"`
	// DeclinedBy names each caller whose worker handed the task back after
	// its run failed, which no claim of that caller leases again.
	DeclinedBy []string `json:"declined_by"`
	CreatedTS  string   `json:"created_ts"`
	UpdatedTS  string   `json:"updated_ts"`
}

// TasksAnswer is what GET /api/v1/tasks answers:
// schemas/tasks-list.schema.json.
type TasksAnswer struct {
	SchemaVersion int            `json:"schema_version"`
	Tasks         []TaskView     `json:"tasks"`
	Workers       []store.Worker `json:"workers"`
	// WorkersHidden counts the workers not heard from within
	// WorkersHeardWithin, which the list leaves out unless asked for all.
	WorkersHidden int `json:"workers_hidden"`
}

// WorkersHeardWithin is how recently a worker was heard from for the list to
// show it by default. Each process start is a worker of its own, so the
// workers that stopped outnumber the live ones within a few releases.
const WorkersHeardWithin = 10 * time.Minute

// AfterStage runs in the write that ends an item's task done, after the
// stage's outputs, such as the scan and the gates that follow an item's parse.
// An error rolls the whole report back, so the task stays leased.
type AfterStage func(ctx context.Context, tx *store.Tx, task store.Task) error

// AdmitTask runs in a claim's write before the claim leases each task that
// the set in force lets through, and answers whether the task runs now.
type AdmitTask func(ctx context.Context, tx *store.Tx, task store.Task) (store.Admitted, error)

// TaskRoutes are the routes for a worker to lease tasks through and read a
// task's input, and the list for a person to read. lander lands what each poll
// found, in the write that ends the poll's lease. after runs in the write that
// ends each item's task done, and admit in each claim's write. A nil hook runs
// nothing.
func TaskRoutes(st *store.Store, lander *landing.Lander, log *slog.Logger, after AfterStage, admit AdmitTask) Routes {
	if log == nil {
		log = slog.Default()
	}
	h := taskHandlers{store: st, lander: lander, log: log, after: after, admit: admit}
	return func(r *Router) {
		r.Handle(RouteTaskClaims, h.claim)
		r.Handle(RouteTaskHeartbeats, h.heartbeat)
		r.Handle(RouteTaskReports, h.report)
		r.Handle(RouteTaskParse, h.parse)
		r.Handle(RouteTaskRetries, h.retry)
		r.Handle(RouteTasks, h.list)
	}
}

type taskHandlers struct {
	store  *store.Store
	lander *landing.Lander
	log    *slog.Logger
	after  AfterStage
	admit  AdmitTask
}

func (h taskHandlers) claim(w http.ResponseWriter, r *http.Request) {
	var body ClaimRequest
	if !decode(w, r, &body) {
		return
	}
	if body.WorkerID == "" || body.Version == "" {
		Refuse(w, http.StatusBadRequest, CodeInvalidBody, "a claim names its worker_id and version")
		return
	}
	if body.Max < 0 || body.Max > maxClaim {
		Refuse(w, http.StatusBadRequest, CodeInvalidBody, "max is from 0 to %d, not %d", maxClaim, body.Max)
		return
	}
	for capability, most := range body.MaxByCapability {
		if most < 0 || most > maxClaim {
			Refuse(w, http.StatusBadRequest, CodeInvalidBody, "max_by_capability's %s is from 0 to %d, not %d", capability, maxClaim, most)
			return
		}
	}
	groups, ok := slotGroupsOf(w, body)
	if !ok {
		return
	}
	lease, ok := leaseOf(w, body.LeaseSeconds)
	if !ok {
		return
	}
	var after map[string]time.Duration
	for capability, seconds := range body.ClaimAfter {
		if seconds < 0 {
			Refuse(w, http.StatusBadRequest, CodeInvalidBody, "claim_after's %s is 0 seconds or more, not %d", capability, seconds)
			return
		}
		if after == nil {
			after = map[string]time.Duration{}
		}
		after[capability] = time.Duration(seconds) * time.Second
	}
	var admission connectors.Admission
	keysOf := map[string][]string{}
	tasks, err := h.store.Claim(r.Context(), store.Claim{
		Worker: store.Worker{ID: body.WorkerID, Capabilities: body.Capabilities, Version: body.Version, StartedTS: body.StartedTS},
		Max:    body.Max, MaxByCapability: body.MaxByCapability, SlotGroups: groups, Lease: lease,
		Caller: CallerOf(r), After: after,
		Admit: func(ctx context.Context, tx *store.Tx, task store.Task) (store.Admitted, error) {
			why, keys, err := admission.Admit(ctx, tx, task)
			if len(keys) > 0 {
				keysOf[task.ID] = keys
			}
			if err != nil || why != "" || h.admit == nil {
				return store.Admitted{Withdraw: why}, err
			}
			return h.admit(ctx, tx, task)
		},
		Lapsed: func(ctx context.Context, tx *store.Tx, task store.Task, reason string) error {
			if task.Stage != store.StagePoll || task.Connector == nil {
				return nil
			}
			return connectors.PollFailed(ctx, tx, *task.Connector, "the poll failed: "+reason)
		},
	})
	if err != nil {
		h.internal(w, r, "claim tasks", err)
		return
	}
	answer := ClaimAnswer{Tasks: []LeasedTask{}}
	var templates store.KindTemplates
	if len(tasks) > 0 {
		if templates, err = h.store.KindTemplates(r.Context()); err != nil {
			h.internal(w, r, "read the kinds' templates", err)
			return
		}
	}
	var labels []CaptureLabelView
	if slices.ContainsFunc(tasks, func(t store.Leased) bool { return t.Stage == store.StageTopics }) {
		set, err := connectors.AppliedSet(r.Context(), h.store)
		if err != nil {
			h.internal(w, r, "read the capture labels in force", err)
			return
		}
		labels = captureLabelViews(set)
	}
	for _, t := range tasks {
		kind, err := leasedKind(r.Context(), h.store, templates, t)
		if err != nil {
			h.internal(w, r, "read a leased task's kind", err)
			return
		}
		leased := LeasedTask{
			Kind: kind,
			ID:   t.ID, ItemKey: t.ItemKey, FlowID: t.Item.FlowID, Connector: t.Connector, Source: t.Source, Stage: t.Stage, Capability: t.Capability, Attempts: t.Attempts,
			LeaseToken: *t.LeaseToken, LeaseExpiresTS: *t.LeaseExpiresTS, MediaType: t.Item.MediaType, BlobSHA256: t.Item.BlobSHA256,
			Zone: t.Item.Zone, LandedTS: t.Item.CreatedTS, DeliverySnapshot: store.DeliverySnapshot{Title: t.Item.Title, URL: t.Item.URL}, Destination: t.Destination,
			Model: t.Model, ProposalID: t.ProposalID, WaitedSeconds: waited(t.Task), Keys: keysOf[t.ID],
		}
		if d := t.Delivery; d != nil {
			leased.DeliverySnapshot = d.Snapshot()
		}
		if d := t.Described; d != nil {
			leased.Description, leased.DescriptionWritten, leased.DestinationID = d.Description, d.DescriptionWritten, d.DestinationID
		}
		leased.Chapters = t.Chapters
		if t.Stage == store.StageTopics && t.ItemKey != nil {
			leased.Labels, leased.Examples = labels, h.examples(r.Context(), *t.ItemKey, t.Parse)
		}
		leased.Lens = t.Lens
		if t.Read != nil {
			if note, drafted := route.NoteOf(*t.Read, t.Draft); drafted {
				leased.NoteDraft = note
			} else {
				leased.Note = note
			}
		}
		for _, o := range t.Outputs {
			leased.StageOutputs = append(leased.StageOutputs, itemStageOutput(o))
		}
		leased.Parse = t.Parse.Ref()
		if t.Scan != nil {
			rules := store.ScanRules(t.Scan.ProducerVersion)
			leased.ScanRules = &rules
		}
		if s := t.Sighting; s != nil {
			leased.Sighting = &LeasedSighting{Connector: s.Connector, ExternalKey: s.ExternalKey, Fields: s.Fields}
		}
		if p := t.Proposal; p != nil {
			leased.Proposal = &LeasedProposal{
				Prompt: p.Prompt, PromptVersion: p.PromptVersion, PromptText: p.PromptText, LabeledAfter: p.LabeledAfter,
				LabeledThrough: p.LabeledThrough, MissCount: p.MissCount, Misses: p.Misses,
			}
			leased.StageOutputs = append(leased.StageOutputs, stageOutput(p.StageRun))
		}
		if t.Connector != nil {
			if t.Cursor != nil {
				leased.Cursor = t.Cursor.Position
			}
			if c, ok := admission.Connector(*t.Connector); ok {
				if leased.Declaration, err = json.Marshal(c); err != nil {
					h.internal(w, r, "write a connector's declaration", err)
					return
				}
			}
		}
		answer.Tasks = append(answer.Tasks, leased)
	}
	for _, t := range answer.Tasks {
		h.log.Info("leased a task", "task", t.ID, "item", text(t.ItemKey), "connector", text(t.Connector), "source", text(t.Source),
			"stage", t.Stage, "keys", len(t.Keys), "worker", body.WorkerID, "token", t.LeaseToken)
	}
	JSON(w, http.StatusOK, answer)
}

// slotGroupsOf is body's slot groups as the store bounds a claim by them. It
// refuses a group's bound outside 0 to maxClaim, a capability in two groups,
// and a grouped capability that max_by_capability bounds too. ok is false once
// it has answered.
func slotGroupsOf(w http.ResponseWriter, body ClaimRequest) (map[string]store.SlotGroup, bool) {
	if len(body.SlotGroups) == 0 {
		return nil, true
	}
	groups := map[string]store.SlotGroup{}
	grouped := map[string]string{}
	for _, name := range slices.Sorted(maps.Keys(body.SlotGroups)) {
		g := body.SlotGroups[name]
		if name == "" || g.Max < 0 || g.Max > maxClaim {
			Refuse(w, http.StatusBadRequest, CodeInvalidBody, "a slot group has a name and a max from 0 to %d, not %q and %d", maxClaim, name, g.Max)
			return nil, false
		}
		for _, capability := range g.Capabilities {
			if other, taken := grouped[capability]; taken {
				Refuse(w, http.StatusBadRequest, CodeInvalidBody, "capability %s sits in slot groups %s and %s, and one holds it at most", capability, other, name)
				return nil, false
			}
			if _, bound := body.MaxByCapability[capability]; bound {
				Refuse(w, http.StatusBadRequest, CodeInvalidBody, "capability %s sits in slot group %s, so max_by_capability may not name it", capability, name)
				return nil, false
			}
			grouped[capability] = name
		}
		groups[name] = store.SlotGroup{Capabilities: g.Capabilities, Max: g.Max}
	}
	return groups, true
}

func (h taskHandlers) heartbeat(w http.ResponseWriter, r *http.Request) {
	var body HeartbeatRequest
	if !decode(w, r, &body) {
		return
	}
	lease, ok := leaseOf(w, body.LeaseSeconds)
	if !ok {
		return
	}
	task, err := h.store.Heartbeat(r.Context(), r.PathValue("id"), body.Token, lease)
	if h.leaseRefused(w, r, err) {
		return
	}
	JSON(w, http.StatusOK, viewOf(task, h.store.Now()))
}

// waited is how long before t's claim, which stamped it, a report first said
// t waits, in whole seconds, and 0 where none has.
func waited(t store.Task) int64 {
	if t.WaitingSinceTS == nil {
		return 0
	}
	since, err := time.Parse(store.StampLayout, *t.WaitingSinceTS)
	if err != nil {
		return 0
	}
	claimed, err := time.Parse(store.StampLayout, t.UpdatedTS)
	if err != nil {
		return 0
	}
	return int64(max(claimed.Sub(since), 0) / time.Second)
}

func (h taskHandlers) report(w http.ResponseWriter, r *http.Request) {
	var body ReportRequest
	if !decode(w, r, &body) {
		return
	}
	outcome := store.Outcome{Error: body.Error}
	switch body.Outcome {
	case OutcomeDone:
		outcome.State = store.TaskDone
	case OutcomeFailed:
		outcome.State = store.TaskFailed
	case OutcomeRetry:
		outcome.State = store.TaskQueued
		outcome.RetryAfter = time.Duration(body.RetryAfterSeconds) * time.Second
		outcome.Wait = body.Wait
	case OutcomeDeclined:
		if len(body.Outputs) > 0 || body.Delivery != nil || len(body.Metrics) > 0 || len(body.Kinds) > 0 {
			Refuse(w, http.StatusBadRequest, CodeInvalidBody, "a declined task reports no outputs, delivery, metrics or kinds, because another worker runs it")
			return
		}
		outcome.State, outcome.DeclinedBy = store.TaskQueued, CallerOf(r)
		if outcome.DeclinedBy == "" {
			Refuse(w, http.StatusBadRequest, CodeInvalidBody, "a decline names the client that declined, and this request's token names none")
			return
		}
	default:
		Refuse(w, http.StatusBadRequest, CodeInvalidBody, "outcome is done, failed, retry or declined, not %q", body.Outcome)
		return
	}
	var polled connectors.PollLanded
	var refreshed connectors.MetricsRefreshed
	// superseded says that the item took other bytes while the parse fetched
	// its page, so nothing that the parse read is kept.
	superseded := false
	task, err := h.store.Report(r.Context(), r.PathValue("id"), body.Token, outcome, func(tx *store.Tx, task store.Task, ended *store.Outcome) error {
		if (len(body.Arrivals) > 0 || body.Cursor != nil) && (task.Stage != store.StagePoll || outcome.State != store.TaskDone) {
			return errArrivalsOutsideDonePoll
		}
		if len(body.Metrics) > 0 {
			if task.Stage != store.StageRefreshMetrics || task.Source == nil {
				return errMetricsOutsideRefresh
			}
			read := make(map[string]map[string]int64, len(body.Metrics))
			for _, m := range body.Metrics {
				read[m.Key] = m.Metrics
			}
			var err error
			if refreshed, err = connectors.RefreshMetrics(r.Context(), tx, *task.Source, read); err != nil {
				return err
			}
		}
		if len(body.Kinds) > 0 {
			if task.Stage != store.StageKindsRefresh {
				return errKindsOutsideRefresh
			}
			rows := make([]store.KindTemplate, len(body.Kinds))
			for i, k := range body.Kinds {
				rows[i] = store.KindTemplate{
					Kind: k.Kind, InventoryRow: k.Row, Definition: k.Definition, Source: k.Source, SourceText: k.SourceText,
					PromptVersion: k.PromptVersion, Relabel: k.Relabel, Inputs: k.Inputs, Sections: k.Sections,
					ReadCommands: k.ReadCommands, LibraryCommit: k.LibraryCommit,
				}
			}
			if err := tx.PutKindTemplates(r.Context(), rows); err != nil {
				return err
			}
		}
		if task.Stage == store.StagePoll && task.Connector != nil {
			var err error
			if polled, err = h.endPoll(r.Context(), tx, *task.Connector, outcome, body); err != nil {
				return err
			}
			if polled.Failure != "" {
				ended.State, ended.Error = store.TaskFailed, &polled.Failure
			}
		}
		if p := body.Page; p != nil {
			if task.Stage != store.StageParse || task.ItemKey == nil {
				return errPageOutsideParse
			}
			if h.lander == nil {
				return errors.New("these routes hold no lander, so a fetched page cannot land")
			}
			err := h.lander.KeepFetched(r.Context(), tx, *task.ItemKey, landing.Fetched{SHA256: p.BlobSHA256, Title: p.Title, MediaType: p.MediaType})
			switch {
			case errors.Is(err, landing.ErrHoldsOtherBytes):
				why := "the item took other bytes while its parse fetched the page, so the parse runs again over those"
				ended.State, ended.Error, ended.RetryAfter, ended.Wait = store.TaskQueued, &why, 0, false
				superseded = true
			case err != nil:
				return err
			}
		}
		for _, o := range body.Outputs {
			if superseded {
				break
			}
			if err := tx.KeepRun(r.Context(), task, o.output(), o.Units); err != nil {
				return err
			}
		}
		if d := body.Delivery; d != nil {
			var err error
			switch {
			case task.Destination == nil:
				return errDeliveryOutsideDeliver
			case task.Stage == store.StageDeliver:
				err = tx.RecordDelivery(r.Context(), task, store.DeliveryAttempt{Outcome: d.Outcome, DestinationID: d.DestinationID, Error: d.Error})
			case task.Stage == store.StageDeliverDescription && outcome.State == store.TaskDone:
				err = tx.RecordDescription(r.Context(), task, d.Outcome)
			case task.Stage != store.StageDeliverDescription:
				return errDeliveryOutsideDeliver
			}
			if err != nil {
				return fmt.Errorf("%w: %w", errBadDelivery, err)
			}
		}
		if h.after != nil && outcome.State == store.TaskDone && !superseded && task.ItemKey != nil {
			return h.after(r.Context(), tx, task)
		}
		return nil
	})
	if h.leaseRefused(w, r, err) {
		return
	}
	h.log.Info("a task ended", "task", task.ID, "item", text(task.ItemKey), "connector", text(task.Connector), "source", text(task.Source),
		"stage", task.Stage, "state", task.State, "outputs", len(body.Outputs), "arrivals", polled.Arrivals, "items_added", polled.Items,
		"sightings_added", polled.Sightings, "deletes_queued", polled.Deletes, "arrivals_refused", polled.Refused,
		"metrics_read", refreshed.Items, "sightings_refreshed", refreshed.Sightings, "metrics_unsighted", refreshed.Unsighted,
		"page_kept", body.Page != nil && !superseded, "page_superseded", superseded)
	JSON(w, http.StatusOK, viewOf(task, h.store.Now()))
}

// endPoll writes what a poll's report carries to its connector in tx: each
// arrival that can land landed, and the cursor moved where every one did,
// where the poll ended done, and the failure kept where it ended failed. A
// poll sent back to try again changes nothing. Where any arrival could not
// land, or the set in force dropped the connector, it answers why the poll
// fails in Failure.
func (h taskHandlers) endPoll(ctx context.Context, tx *store.Tx, connector string, outcome store.Outcome, body ReportRequest) (connectors.PollLanded, error) {
	switch outcome.State {
	case store.TaskFailed:
		reason := "the poll failed and its worker gave no reason"
		if body.Error != nil {
			reason = *body.Error
		}
		return connectors.PollLanded{}, connectors.PollFailed(ctx, tx, connector, reason)
	case store.TaskDone:
		arrivals := make([]connectors.PollArrival, len(body.Arrivals))
		for i, a := range body.Arrivals {
			arrivals[i].Arrival, arrivals[i].Refused = a.arrival()
		}
		if h.lander == nil && len(arrivals) > 0 {
			return connectors.PollLanded{}, errors.New("these routes hold no lander, so a poll's arrivals cannot land")
		}
		landed, err := connectors.LandPoll(ctx, tx, h.lander, connector, arrivals, body.Cursor)
		if errors.Is(err, connectors.ErrNotDeclared) {
			return connectors.PollLanded{
				Arrivals: len(arrivals), Refused: len(arrivals),
				Failure: fmt.Sprintf("%v, so nothing its poll found landed", err),
			}, nil
		}
		return landed, err
	}
	return connectors.PollLanded{}, nil
}

// retry queues a failed task again for a person, and clears a queued task's
// declines. A model stage's task whose run failed then dispatches again, and
// one whose run waits follows it.
func (h taskHandlers) retry(w http.ResponseWriter, r *http.Request) {
	task, err := h.store.RetryTask(r.Context(), r.PathValue("id"))
	switch {
	case errors.Is(err, store.ErrNoTask):
		Refuse(w, http.StatusNotFound, CodeTaskNotFound, "no task %s", r.PathValue("id"))
		return
	case errors.Is(err, store.ErrTaskDone):
		Refuse(w, http.StatusConflict, CodeTaskDone, "task %s ended done, so nothing is retried: items replay runs its stage again", r.PathValue("id"))
		return
	case errors.Is(err, store.ErrTaskSuperseded):
		Refuse(w, http.StatusConflict, CodeTaskSuperseded, "%v, so nothing is retried", err)
		return
	case err != nil:
		h.internal(w, r, "retry a task", err)
		return
	}
	h.log.Info("a task was queued again", "task", task.ID, "item", text(task.ItemKey), "stage", task.Stage)
	JSON(w, http.StatusOK, TaskRetryAnswer{SchemaVersion: 1, Task: viewOf(task, h.store.Now())})
}

// TaskRetryAnswer is what POST /api/v1/tasks/{id}/retries answers:
// schemas/task-retry.schema.json.
type TaskRetryAnswer struct {
	SchemaVersion int      `json:"schema_version"`
	Task          TaskView `json:"task"`
}

// parse answers the newest done parse of the item whose task the caller
// leases, under the lease's token in the token query, so a worker reads the
// input of a task it holds and of no other. The extractor and version queries
// narrow it, as on the item's parse route.
func (h taskHandlers) parse(w http.ResponseWriter, r *http.Request) {
	query, ok := readQuery[TaskParseQuery](w, r)
	if !ok {
		return
	}
	if !r.URL.Query().Has("token") {
		Refuse(w, http.StatusBadRequest, CodeInvalidQuery, "token is the lease token of the task, and the query names none")
		return
	}
	task, err := h.store.Leased(r.Context(), r.PathValue("id"), query.Token)
	if h.leaseRefused(w, r, err) {
		return
	}
	if task.ItemKey == nil {
		Refuse(w, http.StatusNotFound, CodeParseNotFound, "task %s is for no item, so it has no parse", task.ID)
		return
	}
	pick := store.ParsePick{Extractor: query.Extractor, Version: query.Version}
	p, err := h.store.Parse(r.Context(), *task.ItemKey, pick)
	switch {
	case errors.Is(err, store.ErrNoParse):
		Refuse(w, http.StatusNotFound, CodeParseNotFound, "%s holds no done parse%s", *task.ItemKey, pickWords(pick))
		return
	case err != nil:
		h.internal(w, r, "read a task's parse", err)
		return
	}
	if query.Rules != "" {
		scan, found, err := h.store.ScanBy(r.Context(), *task.ItemKey, *p.Output.Ref(), query.Rules)
		switch {
		case err != nil:
			h.internal(w, r, "read a task's scan", err)
			return
		case !found:
			Refuse(w, http.StatusNotFound, CodeParseNotFound, "no scan by rules %s read %s's parse%s", query.Rules, *task.ItemKey, pickWords(pick))
			return
		}
		p.Scan = &scan
	}
	answer := parseAnswer(p)
	JSON(w, http.StatusOK, TaskParseAnswer{
		SchemaVersion: 1, Key: answer.Key, Extractor: answer.Extractor, ExtractorVersion: answer.ExtractorVersion, Units: answer.Units,
		RulesVersion: answer.RulesVersion, Findings: answer.Findings,
	})
}

// TaskParseAnswer is what GET /api/v1/tasks/{id}/parse answers:
// schemas/task-parse.schema.json. It carries the units alone, because the
// parse's whole text is the units joined. RulesVersion and Findings are the
// scan's that the rules query names, else the parse's newest scan's, as the
// item's parse route answers them.
type TaskParseAnswer struct {
	SchemaVersion    int            `json:"schema_version"`
	Key              string         `json:"key"`
	Extractor        string         `json:"extractor"`
	ExtractorVersion string         `json:"extractor_version"`
	Units            []store.Unit   `json:"units"`
	RulesVersion     *string        `json:"rules_version"`
	Findings         []ParseFinding `json:"findings"`
}

func (h taskHandlers) list(w http.ResponseWriter, r *http.Request) {
	query, ok := readQuery[TasksQuery](w, r)
	if !ok {
		return
	}
	q := store.TaskQuery{States: query.State}
	for _, s := range q.States {
		switch s {
		case store.TaskQueued, store.TaskLeased, store.TaskDone, store.TaskFailed:
		default:
			Refuse(w, http.StatusBadRequest, CodeInvalidQuery, "state is queued, leased, done or failed, not %q", s)
			return
		}
	}
	if query.Limit != nil {
		if *query.Limit < 1 || *query.Limit > MaxListed {
			Refuse(w, http.StatusBadRequest, CodeInvalidQuery, "limit is from 1 to %d, not %d", MaxListed, *query.Limit)
			return
		}
		q.Limit = *query.Limit
	}
	tasks, err := h.store.Tasks(r.Context(), q)
	if err != nil {
		h.internal(w, r, "list tasks", err)
		return
	}
	now := h.store.Now()
	since := store.Stamp(now.Add(-WorkersHeardWithin))
	switch query.Workers {
	case "":
	case "all":
		since = ""
	default:
		Refuse(w, http.StatusBadRequest, CodeInvalidQuery, "workers is all or absent, not %q", query.Workers)
		return
	}
	workers, hidden, err := h.store.Workers(r.Context(), since)
	if err != nil {
		h.internal(w, r, "list workers", err)
		return
	}
	answer := TasksAnswer{SchemaVersion: 1, Tasks: make([]TaskView, 0, len(tasks)), Workers: workers, WorkersHidden: hidden}
	if answer.Workers == nil {
		answer.Workers = []store.Worker{}
	}
	for _, t := range tasks {
		answer.Tasks = append(answer.Tasks, viewOf(t, now))
	}
	JSON(w, http.StatusOK, answer)
}

func viewOf(t store.Task, now time.Time) TaskView {
	if t.DeclinedBy == nil {
		t.DeclinedBy = []string{}
	}
	return TaskView{
		ID: t.ID, ItemKey: t.ItemKey, Connector: cmp.Or(t.Connector, t.SightingConnector), ProposalID: t.ProposalID, Source: t.Source,
		Destination: t.Destination, Model: t.Model, Stage: t.Stage, Capability: t.Capability,
		State: t.State, HeldBy: t.HeldBy, Lapsed: t.Lapsed(now),
		LeaseHolder: t.LeaseHolder, LeaseExpiresTS: t.LeaseExpiresTS, Attempts: t.Attempts, HasError: t.Error != nil,
		NotBeforeTS: t.NotBeforeTS, WaitingSinceTS: t.WaitingSinceTS, DeclinedBy: t.DeclinedBy,
		CreatedTS: t.CreatedTS, UpdatedTS: t.UpdatedTS,
	}
}

// leaseRefused answers err's refusal and says whether it answered one: 404
// where the store holds no such task, 409 for a token that does not hold its
// lease, and 500 for any other failure.
func (h taskHandlers) leaseRefused(w http.ResponseWriter, r *http.Request, err error) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, store.ErrNoTask):
		Refuse(w, http.StatusNotFound, CodeTaskNotFound, "no task %s", r.PathValue("id"))
	case errors.Is(err, store.ErrStaleLease):
		Refuse(w, http.StatusConflict, CodeStaleLease, "%v", err)
	case errors.Is(err, store.ErrNoItem):
		Refuse(w, http.StatusUnprocessableEntity, CodeItemNotFound, "%v", err)
	case errors.Is(err, store.ErrRunWithoutSubject):
		Refuse(w, http.StatusUnprocessableEntity, CodeInvalidBody, "task %s polls a connector, which carries no item, so it reports no outputs", r.PathValue("id"))
	case errors.Is(err, errDeliveryOutsideDeliver):
		Refuse(w, http.StatusUnprocessableEntity, CodeInvalidBody, "task %s delivers nothing, so it reports no delivery", r.PathValue("id"))
	case errors.Is(err, errBadDelivery):
		Refuse(w, http.StatusUnprocessableEntity, CodeInvalidBody, "%v", err)
	case errors.Is(err, errArrivalsOutsideDonePoll), errors.Is(err, errMetricsOutsideRefresh), errors.Is(err, errKindsOutsideRefresh), errors.Is(err, errPageOutsideParse):
		Refuse(w, http.StatusUnprocessableEntity, CodeInvalidBody, "task %s: %v", r.PathValue("id"), err)
	case errors.Is(err, landing.ErrNoBlob):
		Refuse(w, http.StatusUnprocessableEntity, CodeInvalidBody, "the page names bytes that the service does not keep: %v", err)
	case errors.Is(err, store.ErrInvalidMetric):
		Refuse(w, http.StatusUnprocessableEntity, CodeInvalidBody, "%v", err)
	case errors.Is(err, store.ErrUnitsOutsideParse), errors.Is(err, store.ErrUnitsOutOfOrder):
		Refuse(w, http.StatusUnprocessableEntity, CodeInvalidBody, "%v", err)
	default:
		h.internal(w, r, "update a task", err)
	}
	return true
}

func (h taskHandlers) internal(w http.ResponseWriter, r *http.Request, what string, err error) {
	h.log.ErrorContext(r.Context(), what, "error", err, "path", r.URL.Path)
	Refuse(w, http.StatusInternalServerError, CodeInternal, "the server could not %s", what)
}

func leaseOf(w http.ResponseWriter, seconds int) (time.Duration, bool) {
	if seconds == 0 {
		return defaultLease, true
	}
	lease := time.Duration(seconds) * time.Second
	if lease < minLease || lease > maxLease {
		Refuse(w, http.StatusBadRequest, CodeInvalidBody, "lease_seconds is from %d to %d, not %d",
			int(minLease.Seconds()), int(maxLease.Seconds()), seconds)
		return 0, false
	}
	return lease, true
}

// decode reads r's JSON body into into, and says whether it could. An unknown
// field is refused with 422 naming it, apart from a body that does not parse,
// so a worker built ahead of the service can tell the two apart.
func decode(w http.ResponseWriter, r *http.Request, into any) bool {
	if route := routeOf(r); route.Types != nil && route.Types.request != reflect.TypeOf(into).Elem() {
		panic(fmt.Sprintf("server: %s reads its body as %T, which its row in routeTable does not name", route.Pattern, into))
	}
	return decodeFrom(w, http.MaxBytesReader(w, r.Body, 64<<20), into)
}

// decodeFrom is decode over body, a request's body that the caller has
// already bounded.
func decodeFrom(w http.ResponseWriter, body io.Reader, into any) bool {
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()
	err := decoder.Decode(into)
	if err == nil {
		return true
	}
	if field, ok := strings.CutPrefix(err.Error(), "json: unknown field "); ok {
		field = strings.Trim(field, `"`)
		status := http.StatusUnprocessableEntity
		JSON(w, status, Refusal{
			Error: http.StatusText(status), Code: CodeUnknownField,
			Message: fmt.Sprintf("this route reads no field %s, so the caller may be built ahead of this service", field),
			Field:   field,
		})
		return false
	}
	Refuse(w, http.StatusBadRequest, CodeInvalidBody, "the body is not one this route reads: %v", err)
	return false
}
