// Package critique is the model stage that critiques an item in review read
// whole, so a person decides from the critique rather than from the quality
// gate's numbers. The store runs AfterPhaseMove in each write that moves an
// item's phase. It queues a critique once the item waits in review, and
// withdraws a queued one once a placement, an archive or a drop moves the item
// on. A worker holding a model port runs it through modelstage's dispatch-once
// protocol, on the fleet agent that [model.critique] agent names. The answer
// is kept as the output's answer. A model wrote it over outsider text, so it
// ships as outsider text alone. It sits on no item's line, as comments does.
package critique

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/prompts"
	"github.com/datapointchris/ingestion/sections"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

const (
	// Capability is the capability of every critique task.
	Capability = store.StageCritique
	// Producer names the stage's outputs, whose version is the prompt's.
	Producer = "critique"
)

// The recommendations that a critique's verdict names.
const (
	RecommendRead = "READ"
	RecommendSkim = "SKIM"
	RecommendSkip = "SKIP"
)

// Headings are each category's sections, in the order the prompt names them.
var Headings = map[string][]string{
	"technical": {
		"Summary", "The Architecture", "Tradeoffs", "What Holds Up", "What Doesn't", "Bullshit Detector", "Counter-Positions",
		"The Actual Lesson", "Learning Connections", "Related",
	},
	"argumentative": {"Summary", "The Argument", "Steelman", "Where It Breaks", "What Holds Up", "Bullshit Detector", "Connections", "Related"},
	"informational": {"Summary", "The Ideas", "The Source", "Steelman & Counter-Positions", "Connections"},
	"philosophical": {"The Content", "The Argument", "Assessment", "Counter-Positions", "Bullshit Detector", "Connections", "Related"},
	"creative":      {"Summary", "The Technique", "What Transfers", "Craft vs. Marketing", "Practice Connections", "Related"},
	"minimal":       {"Summary", "Key Points"},
}

// Section is one of the category's sections as the critique wrote it.
type Section struct {
	Heading string `json:"heading"`
	Text    string `json:"text"`
}

// Answer is the model's answer, as prompts/critique/answer.schema.json holds
// it.
type Answer struct {
	Category       string    `json:"category"`
	Recommendation string    `json:"recommendation"`
	Score          int       `json:"score"`
	Reason         string    `json:"reason"`
	Sections       []Section `json:"sections"`
	Tags           []string  `json:"tags"`
}

// ReadAnswer checks raw against the schema of the prompt in force, decodes
// it, and checks that each section is one of its category's, once.
func ReadAnswer(raw json.RawMessage) (Answer, error) {
	if err := prompts.Critique.Check(raw); err != nil {
		return Answer{}, err
	}
	a, err := DecodeAnswer(raw)
	if err != nil {
		return Answer{}, err
	}
	seen := map[string]bool{}
	for _, s := range a.Sections {
		switch {
		case !slices.Contains(Headings[a.Category], s.Heading):
			return Answer{}, fmt.Errorf("the critique reads the item as %s, whose sections hold no %q", a.Category, s.Heading)
		case seen[s.Heading]:
			return Answer{}, fmt.Errorf("the critique writes its %q section twice", s.Heading)
		}
		seen[s.Heading] = true
	}
	return a, nil
}

// DecodeAnswer decodes a stored answer without checking it against this
// build's schema, which its run's schema checked when it arrived.
func DecodeAnswer(raw json.RawMessage) (Answer, error) {
	var a Answer
	if err := json.Unmarshal(raw, &a); err != nil {
		return Answer{}, fmt.Errorf("decode the critique's answer: %w", err)
	}
	return a, nil
}

// Takes says whether the item takes a critique: someone else wrote it, its
// reading parse is done, and it is no book. The owner's own words take none,
// and neither does a PDF whose pdf-text parse holds sections.WholeFilePages
// pages or more, one unit to a page.
func Takes(r store.ItemRecords) bool {
	if r.Item.Zone == store.Owner || store.QuotedParse(r.Outputs, store.StageCritique) == nil {
		return false
	}
	if pages := store.PickedParse(r.Outputs, store.ParsePick{Extractor: store.ExtractorPDFText}); pages != nil {
		if n, _ := r.UnitCount(*pages); n >= sections.WholeFilePages {
			return false
		}
	}
	return true
}

// Due says whether the item waits in review and is due a critique: it takes
// one, no critique task of it is open, and it holds no done critique of the
// prompt in force over the parse that the stage quotes now.
func Due(r store.ItemRecords, open bool) bool {
	if r.Phase() != store.PhaseReview || open || !Takes(r) {
		return false
	}
	return !slices.ContainsFunc(r.Outputs, func(o store.Output) bool {
		return o.Stage == store.StageCritique && o.ProducerVersion == prompts.Critique.Version && o.State == store.OutputDone &&
			store.ReadsQuotedParse(o, r.Outputs)
	})
}

// open says whether a critique task of the item is queued or leased.
func open(r store.ItemRecords) bool {
	return slices.ContainsFunc(r.Tasks, func(t store.Task) bool {
		return t.Stage == store.StageCritique && (t.State == store.TaskQueued || t.State == store.TaskLeased)
	})
}

// AfterPhaseMove is the store's PhaseMove. It queues the item's critique
// where the move leaves it waiting in review and due one, and withdraws a
// queued one where the move takes it out of review, so a placement spends no
// call on an item already decided.
func AfterPhaseMove(ctx context.Context, tx *store.Tx, r store.ItemRecords, from *string) error {
	if r.Phase() == store.PhaseReview {
		if !Due(r, open(r)) {
			return nil
		}
		_, err := tx.Enqueue(ctx, store.Task{ItemKey: &r.Item.Key, Stage: store.StageCritique, Capability: Capability})
		return err
	}
	if from != nil && *from == store.PhaseReview {
		return tx.WithdrawQueued(ctx, r.Item.Key, store.StageCritique, "withdrawn: the item left review")
	}
	return nil
}

// StateOf is how the item's critique stands in r, where claimed holds each
// capability that a worker heard from lately claims. It is nil where the item
// takes no critique and holds none. A done answer stands whatever a later
// task does, so a newer parse leaves the card its critique until a replay
// writes another.
func StateOf(r store.ItemRecords, claimed map[string]bool) *server.ReviewCritique {
	var newest *store.Task
	for i := range r.Tasks {
		if t := &r.Tasks[i]; t.Stage == store.StageCritique && (newest == nil || t.CreatedTS >= newest.CreatedTS) {
			newest = t
		}
	}
	var c server.ReviewCritique
	if newest != nil {
		c.TaskID = &newest.ID
	}
	switch done := store.NewestDone(r.Outputs, store.StageCritique); {
	case done != nil:
		c.State, c.Answer = server.CritiqueDone, done.Answer
	case newest != nil && newest.State == store.TaskFailed:
		c.State, c.Error = server.CritiqueFailed, newest.Error
	case newest != nil && newest.State == store.TaskQueued && !claimed[Capability]:
		c.State = server.CritiqueUnclaimed
	case newest != nil && (newest.State == store.TaskQueued || newest.State == store.TaskLeased):
		c.State = server.CritiqueWriting
	case Takes(r):
		c.State = server.CritiqueMissing
	default:
		return nil
	}
	return &c
}

// Replayable is the critique as a replay runs it again, such as with a new
// prompt, over each item that Due names. The replay first answers how many
// items it would run on and the median tokens by kind of the stage's newest
// stored runs, times that count, and queues only once a person confirms. A
// replay naming one item's key runs one critique, so its tokens are read
// before the rest are confirmed.
func Replayable(st *store.Store) server.Replayable {
	return server.Replayable{
		Capability: func(store.Item) (string, bool) { return Capability, true },
		Queue: func(ctx context.Context, tx *store.Tx, item store.Item) (bool, error) {
			r, err := tx.Records(ctx, item.Key)
			if err != nil || !Due(r, open(r)) {
				return false, err
			}
			_, err = tx.Enqueue(ctx, store.Task{ItemKey: &item.Key, Stage: store.StageCritique, Capability: Capability})
			return err == nil, err
		},
		Estimate: func(ctx context.Context, items []store.Item) (int, *store.Tokens, error) {
			return modelstage.Estimate(ctx, st, store.StageCritique, items, Due)
		},
	}
}
