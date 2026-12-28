// Package topics is the model stage that splits a capture of the owner's own
// words, a memo or a typed note, into one item per topic. It dispatches the
// fleet library's kind ingestion.memo.split, and Kind holds this build's copy
// of the kind's answer schema and inputs. store.Item.SplitsIntoTopics names
// each capture that splits.
//
// The service queues a capture's topics task in the write that ends its scan
// done, once per capture. A connector's first fill holds every capture after
// the first to reach the stage, as at every model stage. A worker holding a
// model port runs the task under modelstage's dispatch-once protocol. Its
// prompt quotes each unit of the capture's reading parse, numbered from 1,
// with its span of the recording where it is a memo's. It quotes each capture
// label that the claim read from the set in force, and as examples the parts
// that a person sorted under a label whose text is most like the capture's,
// as the claim read them from store.SortedPartsLike. So each sort teaches the
// next guess, as DSPy's KNNFewShot picks its demonstrations. The model answers
// each topic as a run of those units, with a title, an idea, a guess at its
// label and its mood. The worker keeps an
// answer only where its topics hold every unit once, in order. It fails any
// other, so `tasks retry` asks again. A guess is kept as the model gave it,
// because nothing places a topic by it.
//
// When the task ends done, serve writes the capture's topics rows and lands
// each topic through its lander as an item in the owner's zone, keyed
// <capture key>#<n>, with the capture as its parent and a sighting from each
// connector that sighted the capture. Each such sighting keeps that
// connector's tags and context. Each topic's row keeps its guess and its
// mood, which the review card shows. Each topic's parse is its run of the
// capture's units, and a scan task follows it. The side gate then splits the
// capture, and places each topic on its own, so a declared label's tag places
// each topic and its guess goes unread. `items replay --stage topics` asks
// again for a capture that never split.
//
// A capture that a tag, a rule or a person placed whole never splits. Its
// failed split may have let the side gate place it. A note may also have been
// placed by a release whose notes did not split. So neither the scan nor a
// replay queues its task, a claim withdraws one that `tasks retry` queued,
// and serve writes no topic of it.
package topics

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/landing"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/scan"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

const (
	// Capability is the capability of every topics task.
	Capability = store.StageTopics
	// Producer names the topics stage's outputs, whose version is the
	// prompt's, and each topic's parse, whose version ParseVersion names.
	Producer = "topic-splitter"
)

// A topic's parse holds its memo's units, so its labels are the memo's spans.
func init() { extract.RegisterLabelMeaning(Producer, extract.LabelIsSpan) }

// Answer is the model's answer, as answer.schema.json holds it. ReadAnswer
// decodes it.
type Answer struct {
	Topics []AnswerTopic `json:"topics"`
}

// AnswerTopic is one topic of a capture: the run of units it holds, from 1,
// its title, its idea, the label it is guessed to be sorted under, and the
// mood it was said or written in.
type AnswerTopic struct {
	FirstUnit int    `json:"first_unit"`
	LastUnit  int    `json:"last_unit"`
	Title     string `json:"title"`
	Idea      string `json:"idea"`
	Guess     Guess  `json:"guess"`
	Mood      Mood   `json:"mood"`
}

// Guess is the label that the owner would sort a topic under, of the labels
// that the prompt quoted, and how sure it is, from 0 to 1. Label is nil where
// the prompt quoted no label.
type Guess struct {
	Label      *string `json:"label"`
	Confidence float64 `json:"confidence"`
}

// Mood is how the owner felt while saying or writing a topic: its valence,
// from -1, very negative, to 1, very positive, and its arousal, from 0, calm,
// to 1, intense.
type Mood struct {
	Valence float64 `json:"valence"`
	Arousal float64 `json:"arousal"`
}

// ReadAnswer checks raw against the answer's schema and decodes it.
func ReadAnswer(raw json.RawMessage) (Answer, error) {
	if err := Kind.Check(raw); err != nil {
		return Answer{}, err
	}
	var a Answer
	if err := json.Unmarshal(raw, &a); err != nil {
		return Answer{}, fmt.Errorf("decode the topics answer: %w", err)
	}
	return a, nil
}

// Covers answers why a's topics do not hold each of a parse's units units
// once, in order, and nil where they do: the first starts at unit 1, each
// later one starts right after the one before it ends, and the last ends at
// the last unit.
func (a Answer) Covers(units int) error {
	if len(a.Topics) == 0 {
		return errors.New("the answer names no topic")
	}
	next := 1
	for i, t := range a.Topics {
		switch {
		case t.LastUnit < t.FirstUnit:
			return fmt.Errorf("topic %d ends at unit %d, before it starts at unit %d", i+1, t.LastUnit, t.FirstUnit)
		case t.FirstUnit > next:
			return fmt.Errorf("a gap: topic %d starts at unit %d, so units %d to %d belong to no topic", i+1, t.FirstUnit, next, t.FirstUnit-1)
		case t.FirstUnit < next:
			return fmt.Errorf("an overlap: topic %d starts at unit %d, inside the topic before it, which ends at unit %d", i+1, t.FirstUnit, next-1)
		}
		next = t.LastUnit + 1
	}
	switch {
	case next <= units:
		return fmt.Errorf("a gap: the topics end at unit %d, so units %d to %d belong to no topic", next-1, next, units)
	case next > units+1:
		return fmt.Errorf("the topics end at unit %d, past the parse's last unit, %d", next-1, units)
	}
	return nil
}

// ParseVersion is the producer version of each topic's parse, cut from parse
// by answer, each of which is part of it.
func ParseVersion(answer, parse store.Output) string {
	return answer.ProducerVersion + "/" + parse.Producer + "@" + parse.ProducerVersion
}

// QueueAfterScan queues a capture's topics task in the write that ends its
// scan done, where the scan read the capture's reading parse, its side is not
// settled, and it never held a topics task. A later scan queues none, so a
// replay of a model-free stage starts no model call.
func QueueAfterScan(ctx context.Context, tx *store.Tx, task store.Task) error {
	key := *task.ItemKey
	item, _, err := tx.Item(ctx, key)
	if err != nil || !item.SplitsIntoTopics() {
		return err
	}
	if side, sided, err := tx.NewestDecision(ctx, key, store.GateSide); err != nil || (sided && !side.Provisional()) {
		return err
	}
	outputs, err := tx.Outputs(ctx, key)
	if err != nil || !store.ScanCleared(item, outputs) {
		return err
	}
	if held, err := tx.HasTask(ctx, key, store.StageTopics); err != nil || held {
		return err
	}
	_, err = tx.Enqueue(ctx, store.Task{ItemKey: &key, Stage: store.StageTopics, Capability: Capability})
	return err
}

// Replayable is the stage as `items replay --stage topics` runs it again: a
// task for each memo that due names, once a request confirms the estimate.
func Replayable(st *store.Store) server.Replayable {
	return server.Replayable{
		Capability: func(store.Item) (string, bool) { return Capability, true },
		Queue: func(ctx context.Context, tx *store.Tx, item store.Item) (bool, error) {
			templates, err := tx.KindTemplates(ctx)
			if err != nil {
				return false, err
			}
			r, err := tx.Records(ctx, item.Key)
			if err != nil {
				return false, err
			}
			_, open, err := tx.OpenTask(ctx, item.Key, store.StageTopics)
			if err != nil || !due(templates, r, open) {
				return false, err
			}
			_, err = tx.Enqueue(ctx, store.Task{ItemKey: &item.Key, Stage: store.StageTopics, Capability: Capability})
			return err == nil, err
		},
		Estimate: func(ctx context.Context, items []store.Item) (int, *store.Tokens, error) {
			templates, err := st.KindTemplates(ctx)
			if err != nil {
				return 0, nil, err
			}
			return modelstage.Estimate(ctx, st, store.StageTopics, items, func(r store.ItemRecords, open bool) bool { return due(templates, r, open) })
		},
	}
}

// due says whether a replay asks the stage of an item: it is a capture whose
// reading parse is scanned, its side is not settled, no topics task of it is
// open, and it holds no done answer of the kind's version in force, as
// templates holds it, over the parse that the stage quotes. A split is a
// settled side, as a placement is. So a capture whose topics task failed, or
// whose scan queued none, is asked again while nothing has placed it.
func due(templates store.KindTemplates, r store.ItemRecords, open bool) bool {
	if open || !r.Item.SplitsIntoTopics() || !store.ScanCleared(r.Item, r.Outputs) || r.SideSettled() {
		return false
	}
	return !slices.ContainsFunc(r.Outputs, func(o store.Output) bool {
		return o.Stage == store.StageTopics && o.Producer == Producer && templates.Current(store.KindTopics, o.ProducerVersion) &&
			o.State == store.OutputDone && store.ReadsQuotedParse(o, r.Outputs)
	})
}

// AfterAnswer is the hook that runs in the write that ends a capture's topics
// task done. It writes the capture's topics and lands each as an item through
// lander, serve's own, where the capture holds none yet and its side is not
// settled.
func AfterAnswer(lander *landing.Lander, log *slog.Logger) server.AfterStage {
	return func(ctx context.Context, tx *store.Tx, task store.Task) error {
		if task.ItemKey == nil {
			return nil
		}
		r, err := tx.Records(ctx, *task.ItemKey)
		if err != nil || !r.Item.SplitsIntoTopics() {
			return err
		}
		if r.SideSettled() {
			log.WarnContext(ctx, "the capture was placed whole before its topics answered, so it lands no topic", "key", r.Item.Key)
			return nil
		}
		return split(ctx, tx, lander, r, log)
	}
}

// Admit runs in each claim's write before the claim leases a topics task. It
// withdraws the task of a capture whose side is settled, so a split that
// `tasks retry` queued over a capture placed whole spends no model call.
func Admit(ctx context.Context, tx *store.Tx, task store.Task) (store.Admitted, error) {
	if task.Stage != store.StageTopics || task.ItemKey == nil {
		return store.Admitted{}, nil
	}
	side, sided, err := tx.NewestDecision(ctx, *task.ItemKey, store.GateSide)
	if err != nil || !sided || side.Provisional() {
		return store.Admitted{}, err
	}
	return store.Admitted{Withdraw: "withdrawn: the capture was placed whole, so it does not split"}, nil
}

// split writes the topics of the capture's newest done answer, over the parse
// that the answer read, and lands each topic as an item in the owner's zone
// with the capture as its parent. Each topic takes a sighting from each
// connector that sighted the capture, with that sighting's tags and context,
// so the connector's person_sorts and tags, and the capture's label, reach
// it. Its media type is the capture's Item.TopicMediaType. Its parse is its
// run of the capture's units, numbered from 1, and a scan task is queued for
// it. Each unit keeps its label only where the capture's labels are spans, as
// a memo's are. A typed note's labels are its headings, which the units' text
// keeps, so the topic's units carry none. Where the capture's time is known,
// each topic's source time is when its first unit starts, or the capture's
// time where the parse keeps no starts. It splits the parse that the answer
// quoted, even where a newer parse has landed since, because a capture's
// topics are written once. It writes nothing where the topics do not cover
// that parse.
// The worker of the same build fails such an answer, so serve meets one only
// from an older worker, and logs it as an error.
func split(ctx context.Context, tx *store.Tx, lander *landing.Lander, r store.ItemRecords, log *slog.Logger) error {
	key := r.Item.Key
	newest := store.NewestDone(r.Outputs, store.StageTopics)
	if newest == nil {
		return nil
	}
	if held, err := tx.Topics(ctx, key); err != nil || len(held) > 0 {
		return err
	}
	answer, err := ReadAnswer(newest.Answer)
	if err != nil {
		return fmt.Errorf("read the topics answer on %s: %w", key, err)
	}
	pick := store.ParsePick{}
	if read := newest.Input(); read != nil {
		pick = store.ParsePick{Extractor: read.Extractor, Version: read.Version}
	}
	parse, err := tx.Parse(ctx, key, pick)
	if err != nil {
		return fmt.Errorf("read the parse that %s's topics split: %w", key, err)
	}
	if err := answer.Covers(len(parse.Units)); err != nil {
		log.ErrorContext(ctx, "the topics answer does not hold each unit of the memo once, so the memo lands no topic", "key", key, "error", err)
		return nil
	}
	sightings, err := tx.Sightings(ctx, key)
	if err != nil {
		return err
	}
	rows := make([]store.Topic, len(answer.Topics))
	for i, t := range answer.Topics {
		child, err := itemkey.Child(key, i+1)
		if err != nil {
			return err
		}
		rows[i] = store.Topic{
			ItemKey: key, N: i + 1, ChildKey: child, FirstUnit: t.FirstUnit, LastUnit: t.LastUnit, Title: t.Title, Idea: t.Idea,
			GuessedLabel: t.Guess.Label, GuessConfidence: &t.Guess.Confidence, Valence: &t.Mood.Valence, Arousal: &t.Mood.Arousal,
			Producer: newest.Producer, ProducerVersion: newest.ProducerVersion,
			InputProducer: parse.Output.Producer, InputVersion: parse.Output.ProducerVersion,
		}
	}
	if wrote, err := tx.PutTopics(ctx, rows); err != nil || !wrote {
		return err
	}
	recorded, starts := recordedAt(r.Item), startsOf(parse.Output)
	version := ParseVersion(*newest, parse.Output)
	spans := extract.LabelMeaningOf(parse.Output.Producer) == extract.LabelIsSpan
	for i, t := range answer.Topics {
		child := rows[i].ChildKey
		for _, s := range sightings {
			a := landing.Arrival{
				Connector: s.Connector, Zone: store.Owner, Key: child, MediaType: r.Item.TopicMediaType(), Tags: s.Tags,
				Context: contextOf(s), Title: t.Title, Parent: key, SourceTime: startOf(recorded, starts, t.FirstUnit),
			}
			if _, err := lander.LandIn(ctx, tx, a); err != nil {
				return fmt.Errorf("land topic %d of %s: %w", i+1, key, err)
			}
		}
		units := make([]store.Unit, 0, t.LastUnit-t.FirstUnit+1)
		for _, u := range parse.Units[t.FirstUnit-1 : t.LastUnit] {
			unit := store.Unit{N: len(units) + 1, Label: u.Label, Text: u.Text}
			if !spans {
				unit.Label = nil
			}
			units = append(units, unit)
		}
		out := store.Output{ItemKey: child, Stage: store.StageParse, StageRun: store.StageRun{Producer: Producer, ProducerVersion: version, State: store.OutputDone}}
		if err := tx.PutOutputWithUnits(ctx, out, units); err != nil {
			return fmt.Errorf("write the parse of topic %d of %s: %w", i+1, key, err)
		}
		if _, err := tx.Enqueue(ctx, store.Task{ItemKey: &child, Stage: store.StageScan, Capability: scan.Capability}); err != nil {
			return err
		}
	}
	log.InfoContext(ctx, "split the memo into its topics", "key", key, "topics", len(rows), "units", len(parse.Units))
	return nil
}

// recordedAt is when the memo was recorded, its source time, and nil where
// the push named none.
func recordedAt(memo store.Item) *time.Time {
	if memo.SourceTS == nil {
		return nil
	}
	at, err := time.Parse(time.RFC3339Nano, *memo.SourceTS)
	if err != nil {
		return nil
	}
	return &at
}

// startsOf is where each unit of an audio-whisper parse starts in the
// recording, in milliseconds, and nil where the parse keeps none.
func startsOf(parse store.Output) []int64 {
	var a extract.AudioAnswer
	if len(parse.Answer) == 0 || json.Unmarshal(parse.Answer, &a) != nil {
		return nil
	}
	return a.StartsMs
}

// startOf is when the unit numbered first starts, recorded plus its start in
// the recording. It is recorded where the parse keeps no start of the unit,
// as a typed note's does not, and zero where recorded is unknown.
func startOf(recorded *time.Time, starts []int64, first int) time.Time {
	switch {
	case recorded == nil:
		return time.Time{}
	case first < 1 || first > len(starts):
		return *recorded
	}
	return recorded.Add(time.Duration(starts[first-1]) * time.Millisecond)
}

// contextOf is the context that s, a sighting of the capture, keeps, which
// each of its topics' sightings keeps too, and nil where s keeps none.
func contextOf(s store.Sighting) json.RawMessage {
	if len(s.Context) == 0 || string(s.Context) == "null" {
		return nil
	}
	return s.Context
}
