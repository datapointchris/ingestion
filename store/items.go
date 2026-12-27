package store

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// ItemRecords is one item with every stage record written about it.
type ItemRecords struct {
	Item Item
	// Blob is the row of the item's bytes, and nil where it holds none.
	Blob       *Blob
	Homes      []Home
	Sightings  []Sighting
	Outputs    []Output
	Decisions  []Decision
	Deliveries []Delivery
	Tasks      []Task
	// Sections are the item's sections, each producer version's in order.
	Sections []Section
	// Ratings are each person's rating of the item, oldest first.
	Ratings []Rating

	unitCounts map[parseVersion]int
}

// Item reads the item under key with its records, or ErrNoItem, in one
// snapshot.
func (s *Store) Item(ctx context.Context, key string) (ItemRecords, error) {
	tx, err := s.snapshot(ctx)
	if err != nil {
		return ItemRecords{}, err
	}
	defer func() { _ = tx.Rollback() }()
	return itemRecords(ctx, tx, key)
}

// Children reads every item whose parent is key: a book's chapters and a
// memo's topics.
func (s *Store) Children(ctx context.Context, key string) ([]Item, error) {
	return readInto[Item](ctx, s.read, table("items"), `parent_key = ? ORDER BY length(key), key`, key)
}

// Records reads the records of the item under key as this write sees them,
// and ErrNoItem where the store holds none.
func (t *Tx) Records(ctx context.Context, key string) (ItemRecords, error) {
	return itemRecords(ctx, t.tx, key)
}

func itemRecords(ctx context.Context, db querier, key string) (ItemRecords, error) {
	items, err := readInto[Item](ctx, db, table("items"), `key = ?`, key)
	if err != nil {
		return ItemRecords{}, err
	}
	if len(items) == 0 {
		return ItemRecords{}, fmt.Errorf("%s: %w", key, ErrNoItem)
	}
	records, err := recordsOf(ctx, db, items)
	if err != nil {
		return ItemRecords{}, err
	}
	return records[0], nil
}

// ItemRow reads the item row under key alone, and false where the store holds
// none.
func (s *Store) ItemRow(ctx context.Context, key string) (Item, bool, error) {
	return first[Item](ctx, s.read, table("items"), `key = ?`, key)
}

// ItemsWithNoSourceTime reads up to limit items that hold bytes and no source
// time, of one of mediaTypes, whose key sorts after after, in key order.
func (s *Store) ItemsWithNoSourceTime(ctx context.Context, mediaTypes []string, after string, limit int) ([]Item, error) {
	if len(mediaTypes) == 0 {
		return nil, nil
	}
	args := []any{after}
	for _, m := range mediaTypes {
		args = append(args, m)
	}
	args = append(args, limit)
	where := `key > ? AND source_ts IS NULL AND blob_sha256 IS NOT NULL AND media_type IN (?` +
		strings.Repeat(`, ?`, len(mediaTypes)-1) + `) ORDER BY key LIMIT ?`
	return readInto[Item](ctx, s.read, table("items"), where, args...)
}

// ItemPage asks for up to Limit items, newest first, after the item that the
// cursor After names. Outcome keeps only the items whose Outcome it names, one
// of Outcomes, and every item where it is empty. Chapters keeps each book's
// chapters, which take their book's decisions and are left out otherwise.
type ItemPage struct {
	Limit    int
	After    string
	Outcome  string
	Chapters bool
}

// ErrBadCursor refuses a page cursor that Items did not write.
var ErrBadCursor = errors.New("not a cursor this list wrote")

// ErrUnknownOutcome refuses a page asking for an outcome that is none of
// Outcomes.
var ErrUnknownOutcome = errors.New("not an outcome")

// outcomeBatch is how many rows a list filtered by outcome reads at a time,
// since some of the rows its phases select hold another outcome.
const outcomeBatch = 200

// Items reads a page of items, newest first, each with its records, and the
// cursor of the next page, which is "" where none is left. It reads the page
// in one snapshot. A page filtered by outcome keeps the items whose Outcome is
// it. Once SettlePhases has settled every item's stored phase, it reads only
// the rows whose phase can give the outcome, as phaseOutcome decides.
func (s *Store) Items(ctx context.Context, page ItemPage) ([]ItemRecords, string, error) {
	if page.Outcome != "" && !slices.Contains(Outcomes, page.Outcome) {
		return nil, "", fmt.Errorf("%q: %w", page.Outcome, ErrUnknownOutcome)
	}
	tx, err := s.snapshot(ctx)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = tx.Rollback() }()
	created, key := "", ""
	if page.After != "" {
		raw, err := base64.RawURLEncoding.DecodeString(page.After)
		var ok bool
		created, key, ok = strings.Cut(string(raw), "\x00")
		if err != nil || !ok {
			return nil, "", ErrBadCursor
		}
	}
	var kept []ItemRecords
	for len(kept) <= page.Limit {
		where, args := `1`, []any{}
		if created != "" || key != "" {
			where, args = `(created_ts < ? OR (created_ts = ? AND key < ?))`, []any{created, created, key}
		}
		if !page.Chapters {
			where, args = where+` AND NOT (media_type = ? AND parent_key IS NOT NULL)`, append(args, MediaTypeChapter)
		}
		batch := page.Limit + 1 - len(kept)
		if page.Outcome != "" {
			batch = max(batch, outcomeBatch)
			if s.phasesSettled.Load() {
				phases, phaseArgs := outcomePhasesWhere(page.Outcome)
				where, args = where+` AND `+phases, append(args, phaseArgs...)
			}
		}
		items, err := readInto[Item](ctx, tx, table("items"), where+` ORDER BY created_ts DESC, key DESC LIMIT ?`, append(args, batch)...)
		if err != nil {
			return nil, "", err
		}
		records, err := recordsOf(ctx, tx, items)
		if err != nil {
			return nil, "", err
		}
		for _, r := range records {
			if outcome, _ := r.Outcome(); page.Outcome == "" || outcome == page.Outcome {
				kept = append(kept, r)
			}
		}
		if len(items) < batch {
			break
		}
		created, key = items[len(items)-1].CreatedTS, items[len(items)-1].Key
	}
	next := ""
	if len(kept) > page.Limit {
		kept = kept[:page.Limit]
		last := kept[len(kept)-1].Item
		next = base64.RawURLEncoding.EncodeToString([]byte(last.CreatedTS + "\x00" + last.Key))
	}
	return kept, next, nil
}

// outcomePhasesWhere is the condition on an item's row that selects each row
// whose stored phase can give outcome, as phaseOutcome decides it, or that
// holds no phase or one that Phases lacks.
func outcomePhasesWhere(outcome string) (string, []any) {
	var known, giving []any
	for _, phase := range Phases {
		known = append(known, phase)
		if slices.Contains(phaseOutcomes(phase), outcome) {
			giving = append(giving, phase)
		}
	}
	marks := func(n int) string { return `(?` + strings.Repeat(`, ?`, n-1) + `)` }
	return `(phase IS NULL OR phase NOT IN ` + marks(len(known)) + ` OR phase IN ` + marks(len(giving)) + `)`, append(known, giving...)
}

// recordsOf reads every record of items, one query per table. A table read
// here joins to an item by item_key or by the item's blob_sha256, which
// itemColumns also follows, so a write to it settles the item's phase.
func recordsOf(ctx context.Context, db querier, items []Item) ([]ItemRecords, error) {
	out := make([]ItemRecords, len(items))
	if len(items) == 0 {
		return out, nil
	}
	at := map[string]int{}
	keys := make([]any, len(items))
	var sums []any
	for i, item := range items {
		out[i].Item = item
		at[item.Key] = i
		keys[i] = item.Key
		if item.BlobSHA256 != nil {
			sums = append(sums, *item.BlobSHA256)
		}
	}
	in := func(column string, n int) string {
		return column + ` IN (?` + strings.Repeat(", ?", n-1) + `)`
	}
	sightings, err := readInto[Sighting](ctx, db, table("sightings"), in("item_key", len(keys))+` ORDER BY first_seen_ts, rowid`, keys...)
	if err != nil {
		return nil, err
	}
	for _, r := range sightings {
		out[at[r.ItemKey]].Sightings = append(out[at[r.ItemKey]].Sightings, r)
	}
	outputs, err := readInto[Output](ctx, db, table("outputs"), in("item_key", len(keys))+` ORDER BY created_ts, rowid`, keys...)
	if err != nil {
		return nil, err
	}
	for _, r := range outputs {
		out[at[r.ItemKey]].Outputs = append(out[at[r.ItemKey]].Outputs, r)
	}
	decisions, err := readInto[Decision](ctx, db, table("decisions"), in("item_key", len(keys))+` ORDER BY gate, sequence`, keys...)
	if err != nil {
		return nil, err
	}
	for _, r := range decisions {
		out[at[r.ItemKey]].Decisions = append(out[at[r.ItemKey]].Decisions, r)
	}
	deliveries, err := readInto[Delivery](ctx, db, table("deliveries"), in("item_key", len(keys))+` ORDER BY destination`, keys...)
	if err != nil {
		return nil, err
	}
	for _, r := range deliveries {
		out[at[r.ItemKey]].Deliveries = append(out[at[r.ItemKey]].Deliveries, r)
	}
	tasks, err := readInto[Task](ctx, db, table("tasks"), in("item_key", len(keys))+` ORDER BY created_ts, rowid`, keys...)
	if err != nil {
		return nil, err
	}
	for _, r := range tasks {
		out[at[*r.ItemKey]].Tasks = append(out[at[*r.ItemKey]].Tasks, r)
	}
	sections, err := readInto[Section](ctx, db, table("sections"), in("item_key", len(keys))+` ORDER BY created_ts, producer, producer_version, n`, keys...)
	if err != nil {
		return nil, err
	}
	for _, r := range sections {
		out[at[r.ItemKey]].Sections = append(out[at[r.ItemKey]].Sections, r)
	}
	ratings, err := readInto[Rating](ctx, db, table("ratings"), in("item_key", len(keys))+` ORDER BY sequence`, keys...)
	if err != nil {
		return nil, err
	}
	for _, r := range ratings {
		out[at[r.ItemKey]].Ratings = append(out[at[r.ItemKey]].Ratings, r)
	}
	counts, err := unitCounts(ctx, db, keys)
	if err != nil {
		return nil, err
	}
	for i := range out {
		out[i].unitCounts = counts
	}
	if len(sums) == 0 {
		return out, nil
	}
	blobs, err := readInto[Blob](ctx, db, table("blobs"), in("sha256", len(sums)), sums...)
	if err != nil {
		return nil, err
	}
	homes, err := readInto[Home](ctx, db, table("homes"), in("blob_sha256", len(sums))+` ORDER BY found_ts, rowid`, sums...)
	if err != nil {
		return nil, err
	}
	for i := range out {
		sum := out[i].Item.BlobSHA256
		if sum == nil {
			continue
		}
		for _, b := range blobs {
			if b.SHA256 == *sum {
				out[i].Blob = &b
			}
		}
		for _, h := range homes {
			if h.BlobSHA256 == *sum {
				out[i].Homes = append(out[i].Homes, h)
			}
		}
	}
	return out, nil
}

// Blob reads the blob row for sum, or ErrNoBlob.
func (s *Store) Blob(ctx context.Context, sum string) (Blob, error) {
	b, ok, err := first[Blob](ctx, s.read, table("blobs"), `sha256 = ?`, sum)
	if err == nil && !ok {
		err = fmt.Errorf("%s: %w", sum, ErrNoBlob)
	}
	return b, err
}

// ErrNoBlob is a read naming bytes with no blob row.
var ErrNoBlob = errors.New("no such blob")

// Blobs reads every blob row.
func (s *Store) Blobs(ctx context.Context) ([]Blob, error) {
	return readInto[Blob](ctx, s.read, table("blobs"), `1 ORDER BY sha256`)
}

// BlobOwners reads each owner of the blob sum, oldest first.
func (s *Store) BlobOwners(ctx context.Context, sum string) ([]BlobOwner, error) {
	return readInto[BlobOwner](ctx, s.read, table("blob_owners"), `blob_sha256 = ? ORDER BY created_ts, owner`, sum)
}

// UnnamedBlobs reads each blob row created before the stamp before that no
// item, owner, home or output names, such as a page that a poll kept for an
// item that already held its bytes.
func (s *Store) UnnamedBlobs(ctx context.Context, before string) ([]Blob, error) {
	return readInto[Blob](ctx, s.read, table("blobs"), `created_ts < ? AND sha256 IN (
		SELECT sha256 FROM blobs
		EXCEPT SELECT blob_sha256 FROM items WHERE blob_sha256 IS NOT NULL
		EXCEPT SELECT blob_sha256 FROM blob_owners
		EXCEPT SELECT blob_sha256 FROM homes
		EXCEPT SELECT blob_sha256 FROM outputs WHERE blob_sha256 IS NOT NULL
		EXCEPT SELECT blob_sha256 FROM output_replacements WHERE blob_sha256 IS NOT NULL
	) ORDER BY sha256`, before)
}

// LiveHomes reads every home of the blob sum that is not gone.
func (s *Store) LiveHomes(ctx context.Context, sum string) ([]Home, error) {
	return readInto[Home](ctx, s.read, table("homes"), `blob_sha256 = ? AND gone_ts IS NULL ORDER BY found_ts, rowid`, sum)
}

// Deliveries reads each of the item's deliveries, one per destination.
func (s *Store) Deliveries(ctx context.Context, key string) ([]Delivery, error) {
	return readInto[Delivery](ctx, s.read, table("deliveries"), `item_key = ? ORDER BY destination`, key)
}

// Condition statuses, as Kubernetes writes them.
const (
	ConditionTrue    = "True"
	ConditionFalse   = "False"
	ConditionUnknown = "Unknown"
)

// Condition is how far one stage or gate has gone with an item.
type Condition struct {
	// Type is a stage or a gate.
	Type   string `json:"type"`
	Status string `json:"status"`
	// Reason is a decision's verdict, an output's or a delivery's state.
	Reason string `json:"reason"`
}

// line is every stage and gate, in the order that an item passes them.
var line = []string{
	StageLand, StageParse, StageStructure, StageContents, StageSections, StageScan, StageScanJudge, StageTopics, StageQuality, GateSide, GateRead,
	StageNote, StageModelRead, StageDeliver,
}

// besideScan are the stages that run beside a PDF's scan, so one that failed
// costs the book its sections, holds back no other stage and fails no phase.
var besideScan = []string{StageStructure, StageContents}

// Precedes says whether step comes before later on the line.
func Precedes(step, later string) bool {
	i, j := slices.Index(line, step), slices.Index(line, later)
	return i >= 0 && j >= 0 && i < j
}

// Conditions derives each stage's and gate's condition from which records
// exist, as Kubernetes derives a pod's status from its conditions. A stage
// with no record is left out. So an item that a tag, a rule or a person
// settled before a gate read it shows no gate at all rather than one that
// failed.
func (r ItemRecords) Conditions() []Condition {
	var out []Condition
	for _, step := range line {
		if c, ok := r.condition(step); ok {
			out = append(out, c)
		}
	}
	return out
}

// reached names the phase that each stage or gate's True condition reaches,
// in the words of schemas/items-list.schema.json.
var reached = map[string]string{
	StageLand:      PhaseLanded,
	StageParse:     PhaseParsed,
	StageStructure: PhaseStructured,
	StageContents:  PhaseStructured,
	StageSections:  PhaseSectioned,
	StageScan:      PhaseScanned,
	StageScanJudge: PhaseScanned,
	StageTopics:    PhaseScanned,
	StageQuality:   PhaseGated,
	GateSide:       PhasePlaced,
	GateRead:       PhaseRead,
	StageNote:      PhaseRead,
	StageModelRead: PhaseRead,
	StageDeliver:   PhaseDelivered,
}

// Each phase that Phase answers. Each of the first nine is the furthest stage
// or gate whose condition is True. PhaseWaiting is an item that a model stage
// holds, and PhaseFailed one that a stage on the line failed. PhaseReview is
// an item that waits on a person's placement, PhaseArchived one that a person
// archived from review, PhaseSplit a memo whose topics are landed, each routed
// on its own, and PhaseDropped one that a gate, a rule or a person dropped.
const (
	PhaseLanded     = "landed"
	PhaseParsed     = "parsed"
	PhaseStructured = "structured"
	PhaseSectioned  = "sectioned"
	PhaseScanned    = "scanned"
	PhaseGated      = "gated"
	PhasePlaced     = "placed"
	PhaseRead       = "read"
	PhaseDelivered  = "delivered"
	PhaseWaiting    = "waiting"
	PhaseFailed     = "failed"
	PhaseReview     = "review"
	PhaseArchived   = "archived"
	PhaseSplit      = "split"
	PhaseDropped    = "dropped"
)

// Phases is every phase that Phase answers.
var Phases = []string{
	PhaseLanded, PhaseParsed, PhaseStructured, PhaseSectioned, PhaseScanned, PhaseGated, PhasePlaced, PhaseRead, PhaseDelivered,
	PhaseWaiting, PhaseFailed, PhaseReview, PhaseArchived, PhaseSplit, PhaseDropped,
}

// The outcomes that an item's decisions leave it at, in the words of
// schemas/items-list.schema.json. Placed is on a side at a destination,
// archived is done with no destination, dropped is dropped with its cause,
// split is a memo whose topics each carry on, and undecided is everything
// that no decision has settled yet, such as an item in review or one that
// the line has not reached a side for.
const (
	OutcomePlaced    = "placed"
	OutcomeArchived  = "archived"
	OutcomeDropped   = "dropped"
	OutcomeUndecided = "undecided"
	OutcomeSplit     = "split"
)

// Outcomes is every outcome, in the order the history tab's filter cycles
// them.
var Outcomes = []string{OutcomePlaced, OutcomeArchived, OutcomeDropped, OutcomeUndecided, OutcomeSplit}

// phaseOutcome is the outcome of an item at phase, given whether it stands on
// a side. An item on a side whose read waits in review is undecided, and one
// whose delivery or model read failed is still placed.
func phaseOutcome(phase string, onASide bool) string {
	switch phase {
	case PhaseDropped:
		return OutcomeDropped
	case PhaseSplit:
		return OutcomeSplit
	case PhaseArchived:
		return OutcomeArchived
	case PhaseReview:
		return OutcomeUndecided
	}
	if onASide {
		return OutcomePlaced
	}
	return OutcomeUndecided
}

// phaseOutcomes is each outcome that an item at phase can have, on a side or
// on none.
func phaseOutcomes(phase string) []string {
	off, on := phaseOutcome(phase, false), phaseOutcome(phase, true)
	if off == on {
		return []string{off}
	}
	return []string{off, on}
}

// Outcome is where the item's decisions leave it, as phaseOutcome reads its
// phase, and the decision that left it there. That is the newest side
// decision, or the quality gate's drop where no side decision came, and nil
// where the item is undecided.
func (r ItemRecords) Outcome() (string, *Decision) {
	_, onASide := r.Side()
	outcome := phaseOutcome(r.Phase(), onASide)
	side, sided := r.NewestDecision(GateSide)
	switch {
	case outcome == OutcomeUndecided:
		return outcome, nil
	case outcome == OutcomeDropped && (!sided || side.Verdict != VerdictDrop):
		quality, _ := r.NewestDecision(GateQuality)
		return outcome, &quality
	}
	return outcome, &side
}

// Phase is the item's phase in the words of schemas/items-list.schema.json:
// dropped where the newest side decision drops it, split where it splits a
// memo into its topics, review where WaitsOnPerson
// says it waits, archived where a person archived it from review,
// failed where another stage on the line holds a newest task
// that failed, dropped where the quality gate drops it before any side
// decision, waiting where a model stage holds it, and otherwise the furthest
// stage whose condition is True. A person can place an
// item whose parse or quality gate failed, which moves it on from that stage.
// A tag, a rule or a person can place a capture whose split failed, and it
// then never splits, so its failed split fails no phase.
// A failed parse still fails the phase where no parse is done and the newest
// read sends the item to a model stage that quotes its parse, because that
// read cannot run.
// A failed stage of besideScan fails no phase, and neither does a failed note
// where the newest read decision waits on no draft.
func (r ItemRecords) Phase() string {
	side, sided := r.NewestDecision(GateSide)
	if sided && side.Verdict == VerdictDrop {
		return PhaseDropped
	}
	if sided && side.Verdict == VerdictSplit {
		return PhaseSplit
	}
	if _, _, waits := r.WaitsOnPerson(); waits {
		return PhaseReview
	}
	if read, ok := r.NewestDecision(GateRead); ok && read.Verdict == VerdictArchive {
		if _, onASide := r.Side(); onASide {
			return PhaseArchived
		}
	}
	newest := map[string]Task{}
	for _, t := range r.Tasks {
		newest[t.Stage] = t
	}
	for stage, t := range newest {
		if t.State == TaskFailed && slices.Contains(line, stage) && stage != StageParse && !slices.Contains(besideScan, stage) &&
			((stage != StageQuality && stage != StageScanJudge && stage != StageTopics) || !r.SideSettled()) && (stage != StageNote || r.awaitsNote()) {
			return PhaseFailed
		}
	}
	if r.readQuotesParse() && r.NoUsableParse() {
		return PhaseFailed
	}
	if quality, decided := r.NewestDecision(GateQuality); decided && !sided && quality.Verdict == VerdictDrop {
		return PhaseDropped
	}
	phase := ""
	for _, c := range r.Conditions() {
		switch c.Status {
		case ConditionUnknown:
			if c.Reason == OutputWaiting {
				return PhaseWaiting
			}
		case ConditionFalse:
			if c.Type == StageParse && sided {
				continue
			}
			return PhaseFailed
		case ConditionTrue:
			phase = reached[c.Type]
		}
	}
	return phase
}

// ReadAwaitsNote says whether a read decision waits on the note stage's draft,
// given the item's outputs. The read gate sets it from its own rule, so the
// phase and the gate never disagree on it. Unset, every read waits.
var ReadAwaitsNote = func(Decision, []Output) bool { return true }

// awaitsNote says whether the item's newest read decision still waits on the
// note stage's draft, as ReadAwaitsNote decides it.
func (r ItemRecords) awaitsNote() bool {
	read, ok := r.NewestDecision(GateRead)
	return ok && ReadAwaitsNote(read, r.Outputs)
}

// ReadQuotesParse says whether a read decision sends its item to a model
// stage that quotes the item's parse, so the read runs only once a parse is
// done. The read gate sets it from its own rule. Unset, no read does.
var ReadQuotesParse = func(Decision) bool { return false }

// readQuotesParse says whether the item stands on a side and its newest read
// decision sends it to a model stage that quotes its parse, as
// ReadQuotesParse decides it.
func (r ItemRecords) readQuotesParse() bool {
	if _, onASide := r.Side(); !onASide {
		return false
	}
	read, ok := r.NewestDecision(GateRead)
	return ok && ReadQuotesParse(read)
}

// SideSettled says whether the item's newest side decision is one that no
// later answer of the quality gate moves, as Decision.Provisional decides it.
// The gate answers such an item too, and its run holds and fails nothing.
func (r ItemRecords) SideSettled() bool {
	side, ok := r.NewestDecision(GateSide)
	return ok && !side.Provisional()
}

// ReviewPlacement is the item's label, as ReviewPlacement decides it from the
// item's decisions.
func (r ItemRecords) ReviewPlacement() (Decision, bool) { return ReviewPlacement(r.Decisions) }

// Side is the newest side decision's verdict where it placed the item on a
// side, and false where none has.
func (r ItemRecords) Side() (string, bool) {
	d, ok := r.NewestDecision(GateSide)
	if !ok || (d.Verdict != "personal" && d.Verdict != "fleet") {
		return "", false
	}
	return d.Verdict, true
}

// WaitingAt is the model stage that holds the item, and "" where none does.
func (r ItemRecords) WaitingAt() string {
	for _, c := range r.Conditions() {
		if c.Status == ConditionUnknown && c.Reason == OutputWaiting {
			return c.Type
		}
	}
	return ""
}

func (r ItemRecords) condition(step string) (Condition, bool) {
	if slices.Contains(besideScan, step) {
		if c, ok := r.outputCondition(step); ok && c.Status != ConditionFalse {
			return c, true
		}
		return Condition{}, false
	}
	switch step {
	case StageLand:
		return Condition{Type: step, Status: ConditionTrue, Reason: "landed"}, true
	case StageQuality:
		if d, ok := r.NewestDecision(GateQuality); ok {
			return Condition{Type: step, Status: ConditionTrue, Reason: d.Verdict}, true
		}
		if r.SideSettled() {
			return Condition{}, false
		}
		return r.outputCondition(step)
	case StageScanJudge, StageTopics:
		if c, ok := r.outputCondition(step); ok && (c.Status == ConditionTrue || !r.SideSettled()) {
			return c, true
		}
		return Condition{}, false
	case GateSide, GateRead:
		if d, ok := r.NewestDecision(step); ok {
			return Condition{Type: step, Status: ConditionTrue, Reason: d.Verdict}, true
		}
		return Condition{}, false
	case StageSections:
		if len(r.Sections) > 0 {
			return Condition{Type: step, Status: ConditionTrue, Reason: r.Sections[0].Producer}, true
		}
		return Condition{}, false
	case StageDeliver:
		return r.deliveryCondition()
	case StageNote:
		if c, ok := r.outputCondition(step); ok && (c.Status != ConditionFalse || r.awaitsNote()) {
			return c, true
		}
		return Condition{}, false
	default:
		return r.outputCondition(step)
	}
}

// NewestDecision is the item's newest decision at gate, and false where none
// is.
func (r ItemRecords) NewestDecision(gate string) (Decision, bool) {
	var newest Decision
	found := false
	for _, d := range r.Decisions {
		if d.Gate == gate && d.Sequence >= newest.Sequence {
			newest, found = d, true
		}
	}
	return newest, found
}

// Marks is each of declared, the set's mark names in its order, that the item
// carries. Where a decision names marks, the newest such decision's marks are
// the item's, and ties at one stamp fall to the higher sequence. Otherwise the
// item carries each one that a sighting holds as a tag, as a push lands it.
func (r ItemRecords) Marks(declared []string) []string {
	var newest *Decision
	for i := range r.Decisions {
		d := &r.Decisions[i]
		if d.Marks != nil && (newest == nil || d.DecidedTS > newest.DecidedTS || (d.DecidedTS == newest.DecidedTS && d.Sequence > newest.Sequence)) {
			newest = d
		}
	}
	carries := func(name string) bool {
		if newest != nil {
			return slices.Contains(newest.Marks, name)
		}
		return slices.ContainsFunc(r.Sightings, func(s Sighting) bool { return slices.Contains(s.Tags, name) })
	}
	var marks []string
	for _, name := range declared {
		if carries(name) {
			marks = append(marks, name)
		}
	}
	return marks
}

// outputCondition is True where any producer's output for stage is done,
// Unknown where one waits or a model stage's task is queued or leased, False
// where one failed, and Unknown where the rest deferred, so a parse handed to
// another extractor reads as pending until that one ends. A deferral reads
// False once no task of stage is open and one failed, as where the extractor
// it handed to failed with no output, such as after its leases lapsed. A model stage's
// open task holds the item at that stage, whether a first fill holds it, no
// worker claims it, or its dispatch has not answered. A model stage's waiting output holds it only
// while that task is open, because a placement that withdraws the task leaves
// the output as it was.
func (r ItemRecords) outputCondition(stage string) (Condition, bool) {
	model := slices.Contains(modelStages, stage)
	open := model && slices.ContainsFunc(r.Tasks, func(t Task) bool {
		return t.Stage == stage && (t.State == TaskQueued || t.State == TaskLeased)
	})
	states := map[string]bool{OutputWaiting: open}
	for _, o := range r.Outputs {
		if o.Stage == stage && (o.State != OutputWaiting || !model || open) {
			states[o.State] = true
		}
	}
	switch {
	case states[OutputDone]:
		return Condition{Type: stage, Status: ConditionTrue, Reason: OutputDone}, true
	case states[OutputWaiting]:
		return Condition{Type: stage, Status: ConditionUnknown, Reason: OutputWaiting}, true
	case states[OutputFailed]:
		return Condition{Type: stage, Status: ConditionFalse, Reason: OutputFailed}, true
	case states[OutputDeferred] && r.deferralFailed(stage):
		return Condition{Type: stage, Status: ConditionFalse, Reason: OutputFailed}, true
	case states[OutputDeferred]:
		return Condition{Type: stage, Status: ConditionUnknown, Reason: OutputDeferred}, true
	}
	return Condition{}, false
}

// deferralFailed says whether no task of stage is queued or leased and one
// failed, so no output can end a deferral of stage.
func (r ItemRecords) deferralFailed(stage string) bool {
	failed := false
	for _, t := range r.Tasks {
		switch {
		case t.Stage != stage:
		case t.State == TaskQueued || t.State == TaskLeased:
			return false
		case t.State == TaskFailed:
			failed = true
		}
	}
	return failed
}

// The states of a StageProgress.
const (
	ProgressRunning = "running"
	ProgressDone    = "done"
	ProgressFailed  = "failed"
)

// progressed are the stages whose progress Progress reads: those that a push
// waits on before it hands an item on.
var progressed = []string{StageParse, StageScan, StageHandOver}

// StageProgress is how far one stage has gone with an item, read from the
// stage's tasks as well as its outputs.
type StageProgress struct {
	Stage string `json:"stage"`
	// State is running where a task of the stage is queued or leased, done
	// where one of its outputs is done, and failed otherwise, since no task
	// of it is left to run. The hand-over writes no output, so it reads done
	// where its newest task is done.
	State string `json:"state"`
	// Error is why the stage failed, from its newest task where that failed
	// and from a failed output otherwise, and nil where neither says.
	Error *string `json:"error"`
}

// Progress is the parse's, the scan's and the hand-over's progress. A stage
// that a retry queued again reads running whatever its last output was, and
// one whose task failed with no output reads failed. A stage with no task and
// no output is left out, since nothing queued it.
func (r ItemRecords) Progress() []StageProgress {
	out := []StageProgress{}
	for _, stage := range progressed {
		if p, ok := r.stageProgress(stage); ok {
			out = append(out, p)
		}
	}
	return out
}

func (r ItemRecords) stageProgress(stage string) (StageProgress, bool) {
	p := StageProgress{Stage: stage}
	var newest *Task
	for i, t := range r.Tasks {
		if t.Stage != stage {
			continue
		}
		if t.State == TaskQueued || t.State == TaskLeased {
			p.State = ProgressRunning
			return p, true
		}
		newest = &r.Tasks[i]
	}
	var failed *Output
	for i, o := range r.Outputs {
		switch {
		case o.Stage != stage:
		case o.State == OutputDone:
			p.State = ProgressDone
			return p, true
		case o.State == OutputFailed:
			failed = &r.Outputs[i]
		}
	}
	switch {
	case newest == nil && failed == nil:
		return p, false
	case stage == StageHandOver && newest != nil && newest.State == TaskDone:
		p.State = ProgressDone
		return p, true
	}
	p.State = ProgressFailed
	if newest != nil && newest.State == TaskFailed && newest.Error != nil {
		p.Error = newest.Error
	} else if failed != nil {
		p.Error = failed.Error
	}
	return p, true
}

// deliveryCondition is True where any destination holds the item, Unknown
// where one is pending, and False where every one refused it.
func (r ItemRecords) deliveryCondition() (Condition, bool) {
	outcomes := map[string]bool{}
	for _, d := range r.Deliveries {
		outcomes[d.Outcome] = true
	}
	switch {
	case outcomes[DeliveryDelivered]:
		return Condition{Type: StageDeliver, Status: ConditionTrue, Reason: DeliveryDelivered}, true
	case outcomes[DeliveryDeliveredToExisting]:
		return Condition{Type: StageDeliver, Status: ConditionTrue, Reason: DeliveryDeliveredToExisting}, true
	case outcomes[DeliveryPending]:
		return Condition{Type: StageDeliver, Status: ConditionUnknown, Reason: DeliveryPending}, true
	case outcomes[DeliveryRefused]:
		return Condition{Type: StageDeliver, Status: ConditionFalse, Reason: DeliveryRefused}, true
	}
	return Condition{}, false
}
