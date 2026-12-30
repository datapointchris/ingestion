package store

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/datapointchris/ingestion/store/queries"
)

// Task states.
const (
	TaskQueued = "queued"
	TaskLeased = "leased"
	TaskDone   = "done"
	TaskFailed = "failed"
)

const (
	// LapsedClaimsFail is how many leases in a row may lapse with no report
	// accepted before the claim that finds the last fails its task rather than
	// return it to the next claim. A run that ends its worker, such as an
	// extractor killed for its memory, never reports, and would otherwise take
	// down a worker every lease. A task that reports a retry, such as a delete
	// waiting out its source's quota, starts the count again.
	LapsedClaimsFail = 3
	// HeartbeatEvery is how often a worker's claims write its row, which is
	// how fresh a worker's last heartbeat reads.
	HeartbeatEvery = time.Minute
)

var (
	// ErrNoTask is a call naming a task the store does not hold.
	ErrNoTask = errors.New("no such task")
	// ErrStaleLease is a heartbeat or report under a token that does not hold
	// the task's lease: a later claim took the lapsed lease, or the task ended.
	ErrStaleLease = errors.New("the task's lease is not held under this token")
)

// Task is one stage's work on one item, one poll of a connector, the draft of
// one prompt proposal, or one refresh of a source's metrics, which a worker
// holding its capability leases. A task names exactly one of its item, its
// connector, its proposal and its source.
type Task struct {
	ID        string  `json:"id"`
	ItemKey   *string `json:"item_key"`
	Connector *string `json:"connector"`
	// Destination names the destination that a deliver task writes its item
	// to, and is nil for every other task.
	Destination *string `json:"destination"`
	// Model names the model that a measurement arm's task asks its run for,
	// and is nil for every other task.
	Model *string `json:"model"`
	// SightingConnector names the connector whose sighting a delete task
	// removes from that connector's source, and is nil for every other task.
	SightingConnector *string `json:"sighting_connector"`
	// ProposalID names the prompt proposal that a prompt-proposal task drafts, and is
	// nil for every other task.
	ProposalID *string `json:"proposal_id"`
	// Source names the source whose metrics a refresh-metrics task reads
	// again, and is nil for every other task.
	Source     *string `json:"source"`
	Stage      string  `json:"stage"`
	Capability string  `json:"capability"`
	State      string  `json:"state"`
	// HeldBy names the connector that holds this queued task: by a person's
	// hold on it, or by its first fill at a model stage. No claim takes the
	// task until a person releases the connector.
	HeldBy *string `json:"held_by"`
	// LeaseHolder is the worker that claimed the task last.
	LeaseHolder *string `json:"lease_holder"`
	// LeaseToken is the fencing token of the last claim. Each claim takes one
	// higher, so a report under an older token is refused.
	LeaseToken     *int64  `json:"lease_token"`
	LeaseExpiresTS *string `json:"lease_expires_ts"`
	// Attempts counts the claims that leased the task, but each that ended
	// waiting.
	Attempts int `json:"attempts"`
	// Lapses counts the leases in a row that lapsed with no report accepted.
	Lapses int `json:"lapses"`
	// WaitingSinceTS is when a report first said the task waits, and nil where
	// none has.
	WaitingSinceTS *string `json:"waiting_since_ts"`
	NotBeforeTS    *string `json:"not_before_ts"`
	Error          *string `json:"error"`
	// DeclinedBy names each caller whose worker handed the task back after
	// its run failed, which no claim of that caller leases again.
	DeclinedBy []string `json:"declined_by"`
	CreatedTS  string   `json:"created_ts"`
	UpdatedTS  string   `json:"updated_ts"`
}

// Lapsed says whether t is leased and its lease ran out by now, which returns
// it to any worker's claim.
func (t Task) Lapsed(now time.Time) bool {
	if t.State != TaskLeased || t.LeaseExpiresTS == nil {
		return false
	}
	expires, err := time.Parse(StampLayout, *t.LeaseExpiresTS)
	return err == nil && !expires.After(now)
}

// PollTask is the task that polls connector once, which a worker holding the
// capability poll:<source> claims.
func PollTask(connector, source string) Task {
	return Task{Connector: &connector, Stage: StagePoll, Capability: PollCapability(source)}
}

// PollCapability is the capability of a poll of a source's connector, so a
// worker claims only the polls of the sources it reads.
func PollCapability(source string) string { return StagePoll + ":" + source }

// DeliverCapability is the capability of a deliver task that deliverer runs,
// so a worker claims only the tasks of the deliverers it holds.
func DeliverCapability(deliverer string) string { return StageDeliver + ":" + deliverer }

// DeliverDescriptionCapability is the capability of a write of a chapter's
// description that deliverer runs, so a worker claims only the writes of the
// deliverers it holds that write descriptions.
func DeliverDescriptionCapability(deliverer string) string {
	return StageDeliverDescription + ":" + deliverer
}

// DeleteCapability is the capability of a delete from source, so a worker
// claims only the deletes of the sources whose deleter it opened.
func DeleteCapability(source string) string { return StageDelete + ":" + source }

// DeleteTask is the task that removes the item under key from the source of
// connector, which a worker holding the capability delete:<source> claims.
func DeleteTask(key, connector, source string) Task {
	return Task{ItemKey: &key, SightingConnector: &connector, Stage: StageDelete, Capability: DeleteCapability(source)}
}

// RefreshMetricsCapability is the capability of a refresh of a source's
// metrics, so a worker claims only the refreshes of the sources whose
// refresher it opened.
func RefreshMetricsCapability(source string) string { return StageRefreshMetrics + ":" + source }

// RefreshMetricsTask is the task that reads again, at source, the metrics of
// each item that its connectors sighted and that waits in review, which a
// worker holding the capability refresh-metrics:<source> claims.
func RefreshMetricsTask(source string) Task {
	return Task{Source: &source, Stage: StageRefreshMetrics, Capability: RefreshMetricsCapability(source)}
}

// RefreshMetricsOutstanding is source's refresh-metrics task that is queued
// or leased, and false where none is.
func (t *Tx) RefreshMetricsOutstanding(ctx context.Context, source string) (Task, bool, error) {
	return fromRow[Task](t.q.OpenSourceTask(ctx, queries.OpenSourceTaskParams{Source: &source, Stage: StageRefreshMetrics}))
}

// NewestRefreshMetrics is source's newest refresh-metrics task, whatever its
// state, and false where the store holds none.
func (s *Store) NewestRefreshMetrics(ctx context.Context, source string) (Task, bool, error) {
	return fromRow[Task](s.q.NewestSourceTask(ctx, queries.NewestSourceTaskParams{Source: &source, Stage: StageRefreshMetrics}))
}

// DeleteOutstanding says whether a delete of the item under key from
// connector's source is queued, leased, or failed. A failed delete is one
// that the source refused for good, which waits for a person to retry it.
func (t *Tx) DeleteOutstanding(ctx context.Context, key, connector string) (bool, error) {
	return t.q.DeleteOutstanding(ctx, queries.DeleteOutstandingParams{ItemKey: &key, Stage: StageDelete, SightingConnector: &connector})
}

// ExtractorPDFText names the extractor that reads a PDF's text one unit per
// page. The contents stage quotes its parse, because the placement maps each
// entry to one of its pages.
const ExtractorPDFText = "pdf-text"

// modelStage is one stage that reads an item with a model. quotes names the
// parse of the item that its prompt quotes, the reading parse where the pick
// names no extractor. waitsOnJudge marks a stage whose task a claim leases
// only once the scan judge cleared the item, as ScanCleared reads it, or a
// person placed it.
type modelStage struct {
	stage        string
	quotes       ParsePick
	waitsOnJudge bool
}

// modelStageQuotes is each stage that quotes an item's parse to a model, where
// a connector's first fill holds every item after the first to reach one. The
// comments stage is not one, because a person asks for each read and it quotes
// no parse. RegisterKindStage holds every stage that sends an agent run. The
// note and the model read follow a side decision, which waited on the judge
// already. The contents stage runs beside the scan. The chapter descriptions
// follow a book's delivery, which followed its side decision.
var modelStageQuotes = []modelStage{
	{StageContents, ParsePick{Extractor: ExtractorPDFText}, false},
	{StageScanJudge, ParsePick{}, false},
	{StageTopics, ParsePick{}, true},
	{StageQuality, ParsePick{}, true},
	{StageQualityArm, ParsePick{}, true},
	{StageNote, ParsePick{}, false},
	{StageModelRead, ParsePick{}, false},
	{StageCritique, ParsePick{}, true},
	{StageChapterDescriptions, ParsePick{Extractor: ExtractorPDFText}, false},
}

// WaitsOnScanJudge says whether a claim leases a task at stage only once the
// scan judge cleared its item or a person placed it.
func WaitsOnScanJudge(stage string) bool {
	return slices.ContainsFunc(modelStageQuotes, func(s modelStage) bool { return s.stage == stage && s.waitsOnJudge })
}

// modelStages are the stages of modelStageQuotes, in its order.
var modelStages = func() []string {
	stages := make([]string, len(modelStageQuotes))
	for i, s := range modelStageQuotes {
		stages[i] = s.stage
	}
	return stages
}()

// ModelStages are the stages that quote an item's parse to a model.
func ModelStages() []string { return slices.Clone(modelStages) }

// LineModelStages are the model stages on the line, in its order: each one
// that ItemRecords.WaitingAt may answer.
func LineModelStages() []string {
	var out []string
	for _, step := range line {
		if slices.Contains(modelStages, step) {
			out = append(out, step)
		}
	}
	return out
}

// Enqueue adds a queued task for task's item, connector, proposal or source,
// stage and capability, and answers it as written. A model stage's task for
// an item that a connector's first fill holds is held by that connector. So
// is a poll of a held connector, and any task of an item that a held
// connector sighted.
func (t *Tx) Enqueue(ctx context.Context, task Task) (Task, error) {
	named := 0
	for _, subject := range []*string{task.ItemKey, task.Connector, task.ProposalID, task.Source} {
		if subject != nil {
			named++
		}
	}
	if named != 1 {
		return task, fmt.Errorf("a %s task names one of its item, its connector, its proposal and its source", task.Stage)
	}
	task.ID = randomHex(16)
	task.State, task.Attempts = TaskQueued, 0
	task.HeldBy, task.LeaseHolder, task.LeaseToken, task.LeaseExpiresTS, task.Error = nil, nil, nil, nil, nil
	task.DeclinedBy = []string{}
	if task.ItemKey != nil && slices.Contains(modelStages, task.Stage) {
		holder, err := t.firstFillHold(ctx, *task.ItemKey)
		if err != nil {
			return task, err
		}
		task.HeldBy = holder
	}
	if task.HeldBy == nil {
		holder, err := t.heldConnector(ctx, task)
		if err != nil {
			return task, err
		}
		task.HeldBy = holder
	}
	task.CreatedTS, task.UpdatedTS = t.stamp(), t.stamp()
	return task, put(ctx, "tasks", task, t.q.PutTask)
}

// firstFillHold is the connector whose first fill holds item at the model
// stages, and nil where none does. The first item of a connector's fill to
// reach a model stage runs, and becomes the item its fill ran end to end.
// Every later one waits until a person releases the fill. An item sighted by
// several connectors waits where any of them holds it.
func (t *Tx) firstFillHold(ctx context.Context, item string) (*string, error) {
	cursors, err := fromRows[Cursor](t.q.CursorsSighting(ctx, item))
	if err != nil {
		return nil, err
	}
	for _, c := range cursors {
		if c.FirstFill == FirstFillHeld && (c.FirstFillItemKey == nil || *c.FirstFillItemKey != item) {
			return &c.Connector, nil
		}
	}
	for _, c := range cursors {
		if c.FirstFill != FirstFillNone {
			continue
		}
		c.FirstFill, c.FirstFillItemKey = FirstFillHeld, &item
		if err := t.PutCursor(ctx, c); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

// heldConnector is the held connector that holds task, and nil where none
// does: a poll's own connector, or a connector that sighted the task's item.
// Of several, it is the first by name.
func (t *Tx) heldConnector(ctx context.Context, task Task) (*string, error) {
	var c Cursor
	var ok bool
	var err error
	switch {
	case task.Connector != nil:
		c, ok, err = fromRow[Cursor](t.q.HeldCursorOf(ctx, *task.Connector))
	case task.ItemKey != nil:
		c, ok, err = fromRow[Cursor](t.q.HeldCursorSighting(ctx, *task.ItemKey))
	default:
		return nil, nil
	}
	if err != nil || !ok {
		return nil, err
	}
	return &c.Connector, nil
}

// HoldConnector holds connector for decidedBy, and answers its cursor and how
// many queued tasks it holds now. A held connector holds its queued poll and
// every queued task of an item it sighted, at any stage. Each such task made
// or queued again while it is held is held too. A task already leased runs
// to its end. Holding a held connector keeps its first hold's time and
// decider.
func (t *Tx) HoldConnector(ctx context.Context, connector, decidedBy string) (Cursor, int, error) {
	c, ok, err := t.Cursor(ctx, connector)
	if err != nil {
		return c, 0, err
	}
	if !ok {
		return c, 0, fmt.Errorf("connector %s: %w", connector, ErrNoCursor)
	}
	if c.HeldTS == nil {
		at := t.stamp()
		c.HeldTS, c.HoldDecidedBy = &at, &decidedBy
		if err := t.PutCursor(ctx, c); err != nil {
			return c, 0, err
		}
	}
	if err := t.q.HoldConnectorTasks(ctx, queries.HoldConnectorTasksParams{Connector: connector, UpdatedTs: t.stamp()}); err != nil {
		return c, 0, fmt.Errorf("hold the tasks of %s: %w", connector, err)
	}
	held, err := t.q.CountHeldTasks(ctx, &connector)
	if err != nil {
		return c, 0, fmt.Errorf("count the tasks %s holds: %w", connector, err)
	}
	return c, int(held), nil
}

// ReleaseConnector lifts a person's hold on connector and marks its first
// fill released, and returns to the claims every task it held that no other
// connector holds. A task that another held connector holds, or whose item
// another held fill holds at a model stage, moves to that connector. It
// answers how many queued tasks it returned, each in its place by its
// creation. A held task that a person's placement already finished loses its
// hold too, and is not counted.
func (t *Tx) ReleaseConnector(ctx context.Context, connector string) (int, error) {
	c, ok, err := t.Cursor(ctx, connector)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, fmt.Errorf("connector %s: %w", connector, ErrNoCursor)
	}
	if c.FirstFill != FirstFillReleased || c.HeldTS != nil {
		c.FirstFill, c.HeldTS, c.HoldDecidedBy = FirstFillReleased, nil, nil
		if err := t.PutCursor(ctx, c); err != nil {
			return 0, err
		}
	}
	rows, err := t.q.ReleaseConnectorTasks(ctx, queries.ReleaseConnectorTasksParams{
		UpdatedTs: t.stamp(), ModelStages: modelStages, Connector: connector,
	})
	if err != nil {
		return 0, fmt.Errorf("release the tasks %s held: %w", connector, err)
	}
	released := 0
	for _, r := range rows {
		if r.HeldBy == nil && r.State == TaskQueued {
			released++
		}
	}
	return released, nil
}

// ErrNoCursor names a connector with no cursor, because no applied set
// declared it.
var ErrNoCursor = errors.New("no cursor for the connector")

// PollInFlight is connector's poll task that is queued or leased, and false
// where none is.
func (t *Tx) PollInFlight(ctx context.Context, connector string) (Task, bool, error) {
	return fromRow[Task](t.q.OpenConnectorTask(ctx, queries.OpenConnectorTaskParams{Connector: &connector, Stage: StagePoll}))
}

// Worker is one worker process, as its claims and heartbeats record it.
type Worker struct {
	ID           string   `json:"id"`
	Capabilities []string `json:"capabilities"`
	Version      string   `json:"version"`
	StartedTS    string   `json:"started_ts"`
	HeartbeatTS  string   `json:"heartbeat_ts"`
}

// Claim is a worker asking for work.
type Claim struct {
	Worker Worker
	// Max bounds how many tasks the claim leases.
	Max int
	// MaxByCapability bounds how many tasks of each capability it names the
	// claim leases, within Max. A capability that it does not name is bound
	// by Max alone.
	MaxByCapability map[string]int
	// SlotGroups bound how many tasks the claim leases of each group's
	// capabilities together, within Max, such as two heavy parses that the
	// worker's memory holds only one of. A capability sits in one group at
	// most, and a grouped one takes its group's bound in place of its own.
	SlotGroups map[string]SlotGroup
	Lease      time.Duration
	// Caller is who signed the claim, as server.CallerOf names it. The claim
	// leases no task that Caller's worker declined.
	Caller string
	// After holds the claim back from each task of a capability it names
	// until the task has waited that long since it was created, so another
	// worker, such as a desk's, claims it first. A lapse or a retry keeps
	// the task's created_ts, so a task whose desk lease lapsed is taken at
	// once where it waited that long already.
	After map[string]time.Duration
	// Admit, where it is not nil, runs before the claim leases each task, and
	// answers whether the task runs now. The zero Admitted leases it.
	Admit func(ctx context.Context, tx *Tx, task Task) (Admitted, error)
	// Lapsed, where it is not nil, runs in the claim's write whenever the
	// claim fails a task because its leases lapsed. It gets the reason that
	// the task keeps.
	Lapsed func(ctx context.Context, tx *Tx, task Task, reason string) error
}

// Admitted is a claim's admission of one task. A task that neither field
// stops is leased.
type Admitted struct {
	// Withdraw is why nobody should run the task, such as a poll of a
	// connector that the set in force lacks. The claim ends the task done
	// with it as its error, and leases it to nobody.
	Withdraw string
	// Wait leaves the task queued and out of every claim for this long, such
	// as a reader whose item waits on the scan judge. The claim leases it to
	// nobody, and spends none of its attempts.
	Wait time.Duration
}

// SlotGroup is capabilities that share one bound in a claim.
type SlotGroup struct {
	Capabilities []string
	Max          int
}

// slotPartitions names each grouped capability's slot, beside it in
// groupCapabilities and groupSlots, and each slot's bound, beside it in
// boundSlots and boundMaxes: a grouped capability's group, and every other
// capability itself. A group's slot takes a prefix that no capability holds,
// so a group named like a capability never shares its bound.
func (c Claim) slotPartitions() (groupCapabilities, groupSlots, boundSlots []string, boundMaxes []int64) {
	bounds := map[string]int{}
	for capability, most := range c.MaxByCapability {
		bounds[capability] = most
	}
	for _, name := range slices.Sorted(maps.Keys(c.SlotGroups)) {
		group := "slot-group " + name
		bounds[group] = c.SlotGroups[name].Max
		for _, capability := range c.SlotGroups[name].Capabilities {
			delete(bounds, capability)
			groupCapabilities, groupSlots = append(groupCapabilities, capability), append(groupSlots, group)
		}
	}
	for _, slot := range slices.Sorted(maps.Keys(bounds)) {
		boundSlots, boundMaxes = append(boundSlots, slot), append(boundMaxes, int64(bounds[slot]))
	}
	return groupCapabilities, groupSlots, boundSlots, boundMaxes
}

// Leased is a leased task with its item's row, so a worker runs the task
// holding no scope to read items. A poll task has no item, so its Item is
// empty. A deliver task carries its delivery's row too, whose title, URL and
// source time every attempt sends. A model stage's task carries the item's
// outputs at its stage, each replacement that waits beside a done one
// included, so a task whose run is already dispatched reads that run rather
// than starting another. A model read's task carries the item's
// newest read decision, whose note the read answers, and the item's
// newest done note draft, which the read answers where the decision took it.
// A task of a stage whose prompt quotes a parse carries the done parse
// that its stage quotes, which its call reads and its output names. A poll carries
// its connector's cursor, whose position it reads on from. A delete task
// carries the sighting whose source it removes the item from. A prompt-proposal task
// carries the prompt proposal that it drafts, which holds its run's dispatch.
// A chapter-descriptions task carries its book's chapters. claimInputs names
// the stages that carry each input past Parse.
type Leased struct {
	Task
	Item     Item
	Delivery *Delivery
	// Described is Delivery on a deliver-description task, which writes that
	// delivery's description, and nil on every other task.
	Described *Delivery
	Outputs   []Output
	Parse     *Output
	// Scan is the newest done scan of Parse, on a scan judge's task, whose
	// findings the judge reads.
	Scan *Output
	// Lens is the lens of the item's newest read decision, which a note is
	// drafted under and a model read answers.
	Lens     *string
	Read     *Decision
	Draft    *Output
	Cursor   *Cursor
	Sighting *Sighting
	Proposal *PromptProposal
	Chapters []ChapterOutline
}

// Claim records the worker's heartbeat and leases it up to c.Max tasks whose
// capability it holds, the oldest first: each queued task past its backoff
// that no connector holds, and each leased task whose lease lapsed. It leases
// no more of a capability than c.MaxByCapability names, and no more of a slot
// group's capabilities together than c.SlotGroups names. It leases no task
// that c.Caller declined, nor one younger than c.After names for its
// capability. Every claim runs through the one writer, so two workers asking
// at once never lease one task twice.
func (s *Store) Claim(ctx context.Context, c Claim) ([]Leased, error) {
	var claimed []Leased
	err := s.Update(ctx, func(tx *Tx) error {
		now := tx.stamp()
		worker := c.Worker
		if worker.Capabilities == nil {
			worker.Capabilities = []string{}
		}
		if worker.StartedTS == "" {
			worker.StartedTS = now
		}
		worker.HeartbeatTS = now
		if err := tx.keepWorker(ctx, worker); err != nil {
			return err
		}
		if len(c.Worker.Capabilities) == 0 || c.Max <= 0 {
			return nil
		}
		params := queries.ClaimableTaskIDsParams{Capabilities: c.Worker.Capabilities, Now: now, Max: int64(c.Max)}
		params.GroupCapabilities, params.GroupSlots, params.BoundSlots, params.BoundMaxes = c.slotPartitions()
		for _, capability := range slices.Sorted(maps.Keys(c.After)) {
			params.AfterCapabilities = append(params.AfterCapabilities, capability)
			params.AfterCutoffs = append(params.AfterCutoffs, Stamp(tx.at.Add(-c.After[capability])))
		}
		if c.Caller != "" {
			params.Caller = &c.Caller
		}
		ids, err := tx.q.ClaimableTaskIDs(ctx, params)
		if err != nil {
			return fmt.Errorf("find tasks to claim: %w", err)
		}
		expires := Stamp(tx.at.Add(c.Lease))
		for _, id := range ids {
			found, err := tx.task(ctx, id)
			if err != nil {
				return err
			}
			if c.Admit != nil {
				admitted, err := c.Admit(ctx, tx, found)
				if err != nil {
					return err
				}
				if admitted.Withdraw != "" {
					if err := tx.q.EndTask(ctx, queries.EndTaskParams{Error: &admitted.Withdraw, UpdatedTs: now, ID: id}); err != nil {
						return fmt.Errorf("withdraw task %s: %w", id, err)
					}
					continue
				}
				if admitted.Wait > 0 {
					notBefore := Stamp(tx.at.Add(admitted.Wait))
					if err := tx.q.HoldTaskBack(ctx, queries.HoldTaskBackParams{NotBeforeTs: &notBefore, UpdatedTs: now, ID: id}); err != nil {
						return fmt.Errorf("hold task %s back: %w", id, err)
					}
					continue
				}
			}
			lapses := found.Lapses
			if found.State == TaskLeased {
				lapses++
			}
			if lapses >= LapsedClaimsFail {
				reason := fmt.Sprintf("its lease lapsed %d times in a row with no report accepted", lapses)
				if err := tx.q.FailTask(ctx, queries.FailTaskParams{Lapses: int64(lapses), Error: &reason, UpdatedTs: now, ID: id}); err != nil {
					return fmt.Errorf("fail task %s: %w", id, err)
				}
				if found.ProposalID != nil {
					if err := tx.failProposalRun(ctx, *found.ProposalID, reason); err != nil {
						return err
					}
				}
				if c.Lapsed != nil {
					if err := c.Lapsed(ctx, tx, found, reason); err != nil {
						return err
					}
				}
				continue
			}
			if err := tx.q.LeaseTask(ctx, queries.LeaseTaskParams{
				LeaseHolder: &c.Worker.ID, LeaseExpiresTs: &expires, Lapses: int64(lapses), UpdatedTs: now, ID: id,
			}); err != nil {
				return fmt.Errorf("lease task %s: %w", id, err)
			}
			task, err := tx.task(ctx, id)
			if err != nil {
				return err
			}
			leased := Leased{Task: task}
			if task.ItemKey != nil {
				if leased.Item, _, err = tx.Item(ctx, *task.ItemKey); err != nil {
					return err
				}
			}
			if _, dispatches := KindStageOf(task.Stage); dispatches && task.ItemKey != nil {
				if leased.Outputs, err = fromRows[Output](tx.q.OutputsAtStage(ctx, queries.OutputsAtStageParams{
					ItemKey: *task.ItemKey, Stage: task.Stage,
				})); err != nil {
					return err
				}
				waiting, err := tx.Replacements(ctx, *task.ItemKey, task.Stage)
				if err != nil {
					return err
				}
				leased.Outputs = append(leased.Outputs, waiting...)
			}
			if pick, quotes := QuotedPick(task.Stage); quotes && task.ItemKey != nil {
				parses, err := fromRows[Output](tx.q.OutputsAtStage(ctx, queries.OutputsAtStageParams{ItemKey: *task.ItemKey, Stage: StageParse}))
				if err != nil {
					return err
				}
				leased.Parse = PickedParse(parses, pick)
			}
			for _, load := range claimInputs[task.Stage] {
				if err := load(ctx, tx, &leased); err != nil {
					return err
				}
			}
			claimed = append(claimed, leased)
		}
		return nil
	})
	return claimed, err
}

// Heartbeat extends the lease on task id that token holds by lease from now,
// and records its worker's heartbeat.
func (s *Store) Heartbeat(ctx context.Context, id string, token int64, lease time.Duration) (Task, error) {
	var task Task
	err := s.Update(ctx, func(tx *Tx) error {
		var err error
		if task, err = tx.leased(ctx, id, token); err != nil {
			return err
		}
		now := tx.stamp()
		expires := Stamp(tx.at.Add(lease))
		if err := tx.q.ExtendLease(ctx, queries.ExtendLeaseParams{LeaseExpiresTs: &expires, UpdatedTs: now, ID: id}); err != nil {
			return fmt.Errorf("extend the lease on task %s: %w", id, err)
		}
		if task.LeaseHolder != nil {
			if err := tx.q.RecordHeartbeat(ctx, queries.RecordHeartbeatParams{HeartbeatTs: now, ID: *task.LeaseHolder}); err != nil {
				return fmt.Errorf("record worker %s's heartbeat: %w", *task.LeaseHolder, err)
			}
		}
		task, err = tx.task(ctx, id)
		return err
	})
	return task, err
}

// Leased reads task id where token holds its lease, so a worker reads the
// input of a task it holds and of no other. It answers ErrNoTask where there
// is no such task, and ErrStaleLease where token does not hold its lease.
func (s *Store) Leased(ctx context.Context, id string, token int64) (Task, error) {
	task, found, err := fromRow[Task](s.q.TaskOf(ctx, id))
	switch {
	case err != nil:
		return task, err
	case !found:
		return task, fmt.Errorf("task %s: %w", id, ErrNoTask)
	case task.State != TaskLeased || task.LeaseToken == nil || *task.LeaseToken != token:
		return task, fmt.Errorf("task %s under token %d: %w", id, token, ErrStaleLease)
	}
	return task, nil
}

// Outcome is how a worker's task ended.
type Outcome struct {
	// State is TaskDone, TaskFailed, or TaskQueued to try again after
	// RetryAfter.
	State      string
	Error      *string
	RetryAfter time.Duration
	// Wait marks a task queued again because its far end asked it to wait, or
	// its worker stopped, so the claim spends none of its attempts.
	Wait bool
	// DeclinedBy names the caller whose worker hands the task back after its
	// run failed, which queues it again. The claim spends none of its
	// attempts, and no claim of that caller leases the task again.
	DeclinedBy string
}

// Report ends the lease that token holds on task id, with outcome. write runs
// in the same transaction before the lease ends, so a stage's records, such
// as a model stage's dispatch id, are stored exactly when the task ends. write
// may change the outcome, such as to fail a poll whose report it could land
// only in part. The store refuses a token that does not hold the lease with
// ErrStaleLease, and write never runs. A report repeated under the token that
// ended the task answers the task as it ended, and write never runs again, so
// a worker whose answer was lost can send its report again.
func (s *Store) Report(ctx context.Context, id string, token int64, outcome Outcome, write func(*Tx, Task, *Outcome) error) (Task, error) {
	switch outcome.State {
	case TaskDone, TaskFailed, TaskQueued:
	default:
		return Task{}, fmt.Errorf("a task ends done, failed or queued again, not %q", outcome.State)
	}
	if outcome.DeclinedBy != "" && outcome.State != TaskQueued {
		return Task{}, fmt.Errorf("a declined task is queued again, not %q", outcome.State)
	}
	var task Task
	err := s.Update(ctx, func(tx *Tx) error {
		var err error
		task, err = tx.leased(ctx, id, token)
		if errors.Is(err, ErrStaleLease) && reportedUnder(task, token) {
			return nil
		}
		if err != nil {
			return err
		}
		if write != nil {
			if err := write(tx, task, &outcome); err != nil {
				return err
			}
		}
		var notBefore, holder *string
		if outcome.State == TaskQueued {
			at := Stamp(tx.at.Add(outcome.RetryAfter))
			notBefore = &at
			if holder, err = tx.heldConnector(ctx, task); err != nil {
				return err
			}
		}
		if err := tx.q.EndLease(ctx, queries.EndLeaseParams{
			State: outcome.State, Error: outcome.Error, NotBeforeTs: notBefore, HeldBy: holder, UpdatedTs: tx.stamp(), ID: id,
		}); err != nil {
			return fmt.Errorf("end task %s: %w", id, err)
		}
		if outcome.State == TaskQueued && outcome.Wait {
			if err := tx.q.ReturnAttemptWaiting(ctx, queries.ReturnAttemptWaitingParams{Since: tx.stamp(), ID: id}); err != nil {
				return fmt.Errorf("end task %s waiting: %w", id, err)
			}
		}
		if outcome.State == TaskQueued && outcome.DeclinedBy != "" {
			if err := tx.q.ReturnAttemptDeclined(ctx, queries.ReturnAttemptDeclinedParams{Caller: outcome.DeclinedBy, ID: id}); err != nil {
				return fmt.Errorf("end task %s declined: %w", id, err)
			}
		}
		task, err = tx.task(ctx, id)
		return err
	})
	return task, err
}

// WithdrawQueued ends each queued task of the item under key at stage done,
// with why as its error, where a later decision made the stage needless. A
// task already leased runs on.
func (t *Tx) WithdrawQueued(ctx context.Context, key, stage, why string) error {
	if err := t.q.WithdrawQueued(ctx, queries.WithdrawQueuedParams{Error: &why, UpdatedTs: t.stamp(), ItemKey: &key, Stage: stage}); err != nil {
		return fmt.Errorf("withdraw the %s tasks of %s: %w", stage, key, err)
	}
	return nil
}

// ErrTaskDone is a retry of a task that ended done, which a replay runs again
// instead.
var ErrTaskDone = errors.New("the task ended done")

// ErrTaskSuperseded is a retry of a failed draft whose misses a later prompt
// proposal reads, so a retry would draft them twice.
var ErrTaskSuperseded = errors.New("a later prompt proposal reads its misses")

// ErrRunWithoutSubject is a run reported for a task that names no item and no
// prompt proposal, such as a poll's.
var ErrRunWithoutSubject = errors.New("the task names no item or prompt proposal to keep a run on")

// KeepRun writes a run that task's worker reported where its subject keeps
// it: an item's run as the item's output at the task's stage, with the units
// a parse wrote, and a prompt proposal's run on the proposal.
func (t *Tx) KeepRun(ctx context.Context, task Task, o Output, units []Unit) error {
	switch {
	case task.ItemKey != nil:
		o.ItemKey, o.Stage = *task.ItemKey, task.Stage
		return t.PutOutputWithUnits(ctx, o, units)
	case task.ProposalID != nil:
		if len(units) > 0 {
			return fmt.Errorf("%w: a %s run carries %d units", ErrUnitsOutsideParse, task.Stage, len(units))
		}
		return t.keepProposalRun(ctx, *task.ProposalID, o.StageRun)
	}
	return ErrRunWithoutSubject
}

// RetryTask queues the failed task id again, with its attempts, its backoff
// and its declines cleared, and held where a held connector holds it, and
// answers it. It keeps the task's created_ts, which a claim's After reads. A
// queued task keeps its place and has its declines cleared, so every client's
// worker may lease it again. A leased task is answered as it is, so a retry
// sent twice queues it once. It answers ErrNoTask where there is no such
// task, ErrTaskDone where it ended done, and ErrTaskSuperseded where it drafts
// a proposal that a later one replaced.
func (s *Store) RetryTask(ctx context.Context, id string) (Task, error) {
	var task Task
	err := s.Update(ctx, func(tx *Tx) error {
		var err error
		task, err = tx.RetryTask(ctx, id)
		return err
	})
	return task, err
}

// RetryTask is Store.RetryTask in tx.
func (tx *Tx) RetryTask(ctx context.Context, id string) (Task, error) {
	task, err := tx.task(ctx, id)
	if err != nil {
		return Task{}, err
	}
	switch task.State {
	case TaskDone:
		return Task{}, fmt.Errorf("task %s: %w", id, ErrTaskDone)
	case TaskQueued:
		if len(task.DeclinedBy) == 0 {
			return task, nil
		}
		if err := tx.q.ClearDeclines(ctx, queries.ClearDeclinesParams{UpdatedTs: tx.stamp(), ID: id}); err != nil {
			return Task{}, fmt.Errorf("clear task %s's declines: %w", id, err)
		}
		return tx.task(ctx, id)
	case TaskLeased:
		return task, nil
	}
	if task.ProposalID != nil {
		newest, ok, err := tx.NewestPromptProposal(ctx)
		if err != nil {
			return Task{}, err
		}
		if ok && newest.ID != *task.ProposalID {
			return Task{}, fmt.Errorf("task %s drafts proposal %s, and proposal %s reads its misses: %w", id, *task.ProposalID, newest.ID, ErrTaskSuperseded)
		}
	}
	holder, err := tx.heldConnector(ctx, task)
	if err != nil {
		return Task{}, err
	}
	if err := tx.q.RequeueTask(ctx, queries.RequeueTaskParams{HeldBy: holder, UpdatedTs: tx.stamp(), ID: id}); err != nil {
		return Task{}, fmt.Errorf("queue task %s again: %w", id, err)
	}
	return tx.task(ctx, id)
}

// OpenTask reads the item under key's task at stage that is queued or leased,
// and false where none is.
func (t *Tx) OpenTask(ctx context.Context, key, stage string) (Task, bool, error) {
	return fromRow[Task](t.q.OpenItemTask(ctx, queries.OpenItemTaskParams{ItemKey: &key, Stage: stage}))
}

// NewestTask is the item's newest task at stage in any state, and false where
// it never held one.
func (t *Tx) NewestTask(ctx context.Context, key, stage string) (Task, bool, error) {
	return fromRow[Task](t.q.NewestItemTask(ctx, queries.NewestItemTaskParams{ItemKey: &key, Stage: stage}))
}

// HasTask says whether the item under key ever held a task at stage.
func (t *Tx) HasTask(ctx context.Context, key, stage string) (bool, error) {
	return t.q.ItemHeldTask(ctx, queries.ItemHeldTaskParams{ItemKey: &key, Stage: stage})
}

// TaskQuery selects tasks to list.
type TaskQuery struct {
	// States keeps tasks in these states, and every state but done where empty.
	States []string
	Limit  int
}

// Tasks lists the tasks q selects, the most recently changed first.
func (s *Store) Tasks(ctx context.Context, q TaskQuery) ([]Task, error) {
	states := q.States
	if len(states) == 0 {
		states = []string{TaskQueued, TaskLeased, TaskFailed}
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 100
	}
	return fromRows[Task](s.q.TasksInStates(ctx, queries.TasksInStatesParams{States: states, RowLimit: int64(limit)}))
}

// Workers lists each worker heard from at or after since, the most recent
// heartbeat first, and counts the workers left out. Every since lists every
// worker the store holds.
func (s *Store) Workers(ctx context.Context, since string) ([]Worker, int, error) {
	workers, err := fromRows[Worker](s.q.WorkersSince(ctx, since))
	if err != nil {
		return nil, 0, err
	}
	hidden, err := s.q.CountWorkersBefore(ctx, since)
	if err != nil {
		return nil, 0, fmt.Errorf("count the workers left out: %w", err)
	}
	return workers, int(hidden), nil
}

// keepWorker writes w's row where it is new, where its capabilities or version
// changed, or where its last heartbeat is HeartbeatEvery old. A claim
// every poll would otherwise ship a version of the row each poll.
func (t *Tx) keepWorker(ctx context.Context, w Worker) error {
	held, found, err := fromRow[Worker](t.q.WorkerOf(ctx, w.ID))
	if err != nil {
		return err
	}
	if found {
		last, err := time.Parse(StampLayout, held.HeartbeatTS)
		same := held.Version == w.Version && strings.Join(held.Capabilities, ",") == strings.Join(w.Capabilities, ",")
		if err == nil && same && t.at.Sub(last) < HeartbeatEvery {
			return nil
		}
	}
	return put(ctx, "workers", w, t.q.PutWorker)
}

// reportedUnder says whether task already ended under token, so a report
// repeated after its answer was lost finds the task as the first one left it.
// A later claim raises the token, so a repeat after one is still stale.
func reportedUnder(task Task, token int64) bool {
	return task.State != TaskLeased && task.LeaseToken != nil && *task.LeaseToken == token
}

// leased is task id where token holds its lease, ErrNoTask where there is no
// such task, and ErrStaleLease where token does not hold it.
func (t *Tx) leased(ctx context.Context, id string, token int64) (Task, error) {
	task, err := t.task(ctx, id)
	if err != nil {
		return task, err
	}
	if task.State != TaskLeased || task.LeaseToken == nil || *task.LeaseToken != token {
		return task, fmt.Errorf("task %s under token %d: %w", id, token, ErrStaleLease)
	}
	return task, nil
}

func (t *Tx) task(ctx context.Context, id string) (Task, error) {
	task, found, err := fromRow[Task](t.q.TaskOf(ctx, id))
	if err != nil {
		return Task{}, err
	}
	if !found {
		return Task{}, fmt.Errorf("task %s: %w", id, ErrNoTask)
	}
	return task, nil
}

// QueuedKeys reads the key of each item that holds a queued task at one of
// stages, in key order.
func (t *Tx) QueuedKeys(ctx context.Context, stages ...string) ([]string, error) {
	if len(stages) == 0 {
		return nil, nil
	}
	keys, err := t.q.QueuedKeys(ctx, stages)
	if err != nil {
		return nil, fmt.Errorf("select the items with a queued %s task: %w", strings.Join(stages, " or "), err)
	}
	return keys, nil
}
