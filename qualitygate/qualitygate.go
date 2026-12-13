// Package qualitygate is the model stage that reads an item's title and
// opening, before anyone reads it whole, and answers its genre, domains,
// themes, a 1 to 10 quality estimate, a one-line idea, a verdict, one
// sentence on the verdict and a guess at its side. It dispatches the library
// kind store.KindQualityJudge, whose answer schema and inputs Kind copies.
//
// The service queues an item's quality task in the write that ends its scan,
// on every item that no person placed first. A tag or a rule places first,
// and its placement stands whatever the gate answers. The gate answers such
// an item too, because gatetrust earns each family's trust from the gate's
// answers. A worker holding a model port runs the task. It stores the
// dispatch in the write that ends its lease, and follows the dispatch on each
// later claim until the run answers, so the task holds no worker slot while
// the run waits. That dispatch-once protocol is modelstage's. When the task
// ends done, the service appends the gate's decision: pass, drop where the
// model dropped the item at or above DropFloor, or review. The side gate then
// reads that decision and the side guess, and gatetrust decides whether a
// drop shows.
//
// The arm asks the same kind of another model, over items a person placed
// from review, and keeps each answer at its own stage. It decides nothing, so
// `ingestion gates agreement` can set two models' answers side by side.
package qualitygate

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/datapointchris/ingestion/gatetrust"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

const (
	// Capability is the capability of every quality task.
	Capability = store.StageQuality
	// ArmCapability is the capability of every arm task: the gate's prompt
	// asked of the model that the task names, as a measurement.
	ArmCapability = store.StageQualityArm
	// Producer names the quality gate's outputs, whose version is the
	// kind's.
	Producer = "quality-gate"
	// DropFloor is the confidence at or above which the model's drop drops
	// an item. Below it, the item waits in review.
	DropFloor = 0.8
)

// VerdictPass is the gate's decision that an item earns a full read. Its drop
// and review are the side gate's verdicts of the same names.
const VerdictPass = store.VerdictPass

// The verdicts the model answers.
const (
	AnswerPass   = "pass"
	AnswerDrop   = "drop"
	AnswerUnsure = "unsure"
)

// Causes of the gate's decision.
const (
	CausePass           = "pass"
	CauseDrop           = "drop"
	CauseUnsure         = "unsure"
	CauseBelowDropFloor = "below-drop-floor"
)

// Answer is the model's answer, as Kind's schema holds it. ReadAnswer reads
// one that arrives, and DecodeAnswer one that is stored.
type Answer struct {
	// Category is the critique definition that the judge reads the item as,
	// and empty in an answer written before the judge picked one. CategoryOf
	// reads it.
	Category          string   `json:"category,omitempty"`
	Genre             string   `json:"genre"`
	Domains           []string `json:"domains"`
	Themes            []string `json:"themes"`
	Quality           int      `json:"quality"`
	Idea              string   `json:"idea"`
	Verdict           string   `json:"verdict"`
	VerdictConfidence float64  `json:"verdict_confidence"`
	// Reason is one sentence on why the gate gave its verdict.
	Reason         string  `json:"reason"`
	Side           string  `json:"side"`
	SideConfidence float64 `json:"side_confidence"`
	// Fit is 0 to 10 of how well the item bears on the owner's current work,
	// and nil where the prompt quoted no record of that work.
	Fit *int `json:"fit"`
}

// ReadAnswer checks raw against Kind's schema and decodes it. It reads an
// answer as it arrives from a run of the kind.
func ReadAnswer(raw json.RawMessage) (Answer, error) {
	if err := Kind.Check(raw); err != nil {
		return Answer{}, err
	}
	return DecodeAnswer(raw)
}

// DecodeAnswer decodes a stored answer without checking it against this
// build's schema. An answer kept under an earlier prompt holds that prompt's
// fields, and a CLI reads a service of another release. Its run's schema
// checked it when it arrived, and a field that its prompt did not ask for
// decodes empty. The schema counts 7.0 as an integer, so quality and fit
// decode as numbers and are kept whole.
func DecodeAnswer(raw json.RawMessage) (Answer, error) {
	var a struct {
		Answer
		Quality float64  `json:"quality"`
		Fit     *float64 `json:"fit"`
	}
	if err := json.Unmarshal(raw, &a); err != nil {
		return Answer{}, fmt.Errorf("decode the quality answer: %w", err)
	}
	a.Answer.Quality = int(a.Quality)
	if a.Fit != nil {
		fit := int(*a.Fit)
		a.Answer.Fit = &fit
	}
	return a.Answer, nil
}

// Decision is the gate's decision on an answer that run gave: pass, drop
// where the model dropped the item at or above DropFloor, and review where
// it was unsure or its drop fell below the floor.
func Decision(a Answer, run string) store.Decision {
	confidence := a.VerdictConfidence
	d := store.Decision{Gate: store.GateQuality, DecidedBy: route.ByModel(run), Confidence: &confidence}
	switch {
	case a.Verdict == AnswerPass:
		d.Verdict, d.Cause = VerdictPass, CausePass
	case a.Verdict == AnswerDrop && confidence >= DropFloor:
		d.Verdict, d.Cause = route.VerdictDrop, CauseDrop
	case a.Verdict == AnswerDrop:
		d.Verdict, d.Cause = route.VerdictReview, CauseBelowDropFloor
	default:
		d.Verdict, d.Cause = route.VerdictReview, CauseUnsure
	}
	return d
}

// QueueAfterScan queues the item's quality task in the write that ends its
// scan or its scan judge done, where the scan judge cleared the reading
// parse's scan, as store.ScanCleared reads it, no person placed the item,
// and the item never held a quality task. It queues one on an item that a tag
// or a rule places, and none on an item that store.Item.SkipsQualityGate
// names. A connector's first fill holds it past the first item. A later scan
// queues none. The gate runs again only through a replay that a person
// confirms, or through `tasks retry` on a failed task.
func QueueAfterScan(ctx context.Context, tx *store.Tx, task store.Task) error {
	key := *task.ItemKey
	item, _, err := tx.Item(ctx, key)
	if err != nil || item.SkipsQualityGate() {
		return err
	}
	outputs, err := tx.Outputs(ctx, key)
	if err != nil || !store.ScanCleared(item, outputs) {
		return err
	}
	if held, err := tx.HasTask(ctx, key, store.StageQuality); err != nil || held {
		return err
	}
	if side, sided, err := tx.NewestDecision(ctx, key, store.GateSide); err != nil || (sided && side.ByPerson()) {
		return err
	}
	_, err = tx.Enqueue(ctx, store.Task{ItemKey: &key, Stage: store.StageQuality, Capability: Capability})
	return err
}

// DecideAfterAnswer appends the gate's decision in the write that ends the
// item's quality task done, from the answer of its newest done output. It
// appends nothing where the newest decision already came from that run. It
// starts a standing at rung 0 for each family of the answer that holds none.
// Where the decision follows an earlier answer, as a re-gate over a new parse
// does, it reads again each family that holds a person's word on the item.
func DecideAfterAnswer(ctx context.Context, tx *store.Tx, task store.Task) error {
	key := *task.ItemKey
	outputs, err := tx.Outputs(ctx, key)
	if err != nil {
		return err
	}
	newest := store.NewestDone(outputs, store.StageQuality)
	if newest == nil {
		return nil
	}
	a, err := DecodeAnswer(newest.Answer)
	if err != nil {
		return fmt.Errorf("read the quality answer on %s: %w", key, err)
	}
	sightings, err := tx.Sightings(ctx, key)
	if err != nil {
		return err
	}
	answerer, connectors := gatetrust.AnswererOf(*newest), gatetrust.Connectors(sightings)
	if err := gatetrust.Ensure(ctx, tx, key, answerer, connectors); err != nil {
		return err
	}
	d := Decision(a, newest.Run())
	held, ok, err := tx.NewestDecision(ctx, key, store.GateQuality)
	if err != nil {
		return err
	} else if ok && held.DecidedBy == d.DecidedBy && held.Verdict == d.Verdict {
		return nil
	}
	d.ItemKey = key
	if _, err := tx.AddDecision(ctx, d); err != nil {
		return err
	}
	if !ok || held.DecidedBy == d.DecidedBy {
		return nil
	}
	return gatetrust.Reanswered(ctx, tx, key, answerer, connectors)
}

// isDue is a due check: whether a replay runs a stage on an item, from the
// item's records, whether a task of the stage is open on it, and the kinds'
// versions in force.
type isDue func(t store.KindTemplates, r store.ItemRecords, open bool) bool

// due says whether a replay runs the gate on an item: the gate is unanswered
// over its reading parse, and no person placed the item.
func due(t store.KindTemplates, r store.ItemRecords, open bool) bool {
	side, sided := r.NewestDecision(store.GateSide)
	return !r.Item.SkipsQualityGate() && unanswered(t, r, open) && (!sided || !side.ByPerson())
}

// measurementDue says whether a measurement replay runs the gate on an item:
// the gate is unanswered, and the item is labeled, as a person placed it after
// the gates sent it to review. The answer measures the gate against that
// placement.
func measurementDue(t store.KindTemplates, r store.ItemRecords, open bool) bool {
	_, labeled := r.ReviewPlacement()
	return !r.Item.SkipsQualityGate() && unanswered(t, r, open) && labeled
}

// armDue says whether the arm runs on an item: the item is labeled, the gate
// answered it under the version in force over its reading parse, and no arm
// has. So each arm answer sits beside the gate's answer to the same version
// over the same text.
func armDue(t store.KindTemplates, r store.ItemRecords, open bool) bool {
	if open || !store.ScanCleared(r.Item, r.Outputs) {
		return false
	}
	if _, labeled := r.ReviewPlacement(); !labeled {
		return false
	}
	return answered(t, r.Outputs, store.StageQuality) && !answered(t, r.Outputs, store.StageQualityArm)
}

// unanswered says whether the gate may run on an item: the scan judge cleared
// its reading parse's scan, no quality task of it is open, and it holds no
// done answer of the version in force over that parse.
func unanswered(t store.KindTemplates, r store.ItemRecords, open bool) bool {
	return !open && store.ScanCleared(r.Item, r.Outputs) && !answered(t, r.Outputs, store.StageQuality)
}

// answered says whether outputs hold a done answer at stage of the version in
// force over the item's reading parse, as t counts the version. An answer over
// an older parse does not count, so the gate is due on the item again.
func answered(t store.KindTemplates, outputs []store.Output, stage string) bool {
	return slices.ContainsFunc(outputs, func(o store.Output) bool {
		return o.Stage == stage && o.Producer == Producer && t.Current(store.KindQualityJudge, o.ProducerVersion) && o.State == store.OutputDone &&
			store.ReadsQuotedParse(o, outputs)
	})
}

// Replayable is the gate as a replay runs it again, such as with a new
// version of its kind, over the items it judges. The replay first answers how
// many items it would run on and the median tokens by kind of the stage's
// newest stored runs, times that count, and queues only once a person
// confirms. While the store holds no version of the kind read within the hour,
// it refuses, saying why.
//
// Its PlacedByPerson runs the gate over the labeled items, which the gate
// otherwise never judges again. Its answer and its decision are kept, and the
// side gate leaves the placement, its delivery and its model read as they
// are, because a person's placement is final.
func Replayable(st *store.Store) server.Replayable {
	measured := replayable(st, store.StageQuality, nil, measurementDue)
	r := replayable(st, store.StageQuality, nil, due)
	r.PlacedByPerson = &measured
	return r
}

// ArmReplayable is the arm as a replay runs it: the gate's kind, asked of the
// model that the replay names, over each labeled item that the gate answered
// under the version in force. Each answer is kept at the arm's own stage
// beside the gate's, and appends no decision, so the item's phase, placement
// and delivery stay as they are. One arm answers an item under each version.
func ArmReplayable(st *store.Store) server.Replayable {
	return server.Replayable{
		OnModel: func(model string) server.Replayable {
			return replayable(st, store.StageQualityArm, &model, armDue)
		},
		Stale: stale(st),
	}
}

// stale is why the store's versions of the kinds are not in force, as a
// replay asks before it runs.
func stale(st *store.Store) func(ctx context.Context) (string, error) {
	return func(ctx context.Context) (string, error) {
		t, err := st.KindTemplates(ctx)
		return t.Stale(), err
	}
}

// replayable is a replay at stage over each item that due says it runs on,
// each task asking for model where it is set.
func replayable(st *store.Store, stage string, model *string, due isDue) server.Replayable {
	return server.Replayable{
		Capability: func(store.Item) (string, bool) { return stage, true },
		Queue: func(ctx context.Context, tx *store.Tx, item store.Item) (bool, error) {
			templates, err := tx.KindTemplates(ctx)
			if err != nil {
				return false, err
			}
			outputs, err := tx.Outputs(ctx, item.Key)
			if err != nil {
				return false, err
			}
			decisions, err := tx.Decisions(ctx, item.Key)
			if err != nil {
				return false, err
			}
			_, open, err := tx.OpenTask(ctx, item.Key, stage)
			if err != nil || !due(templates, store.ItemRecords{Item: item, Outputs: outputs, Decisions: decisions}, open) {
				return false, err
			}
			_, err = tx.Enqueue(ctx, store.Task{ItemKey: &item.Key, Stage: stage, Capability: stage, Model: model})
			return err == nil, err
		},
		Estimate: func(ctx context.Context, items []store.Item) (int, *store.Tokens, error) {
			templates, err := st.KindTemplates(ctx)
			if err != nil {
				return 0, nil, err
			}
			return modelstage.Estimate(ctx, st, stage, items, func(r store.ItemRecords, open bool) bool { return due(templates, r, open) })
		},
		Stale: stale(st),
	}
}
