// Package chapterdescriptions is the model stage that describes each chapter
// of a book in one sentence, for a learner who reads it beside the chapter at
// its destination. Its prompt and answer schema are
// prompts.ChapterDescriptions.
//
// The task's subject is the book, so one call describes every chapter. serve
// queues it in the write that ends the book's delivery to a deliverer that
// writes descriptions, once the book's chapters are queued for delivery
// there, so no call is spent on a book that no such destination holds. The
// claim hands the worker each chapter that the book's newest sections name,
// with the headings inside it. The prompt quotes those, with each chapter's
// opening pages of the pdf-text parse. The answer names each chapter by the
// number that its item's key ends in, which no later sections version renames.
//
// When the task ends done, serve sets each description on its chapter's
// deliveries. Each delivery that settled on a record of its own then queues a
// deliver-description task, which writes the description onto that record
// where it holds none. A chapter whose delivery settles later queues its write
// then. The stage sits on no item's line and holds back no delivery.
package chapterdescriptions

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/prompts"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

const (
	// Capability is the capability of every chapter-descriptions task.
	Capability = store.StageChapterDescriptions
	// Producer names the stage's outputs, whose version is the prompt's.
	Producer = "chapter-describer"
)

// Answer is the model's answer, as prompts/chapter-descriptions/answer.schema.json
// holds it. ReadAnswer decodes it.
type Answer struct {
	Chapters []AnswerChapter `json:"chapters"`
}

// AnswerChapter is one chapter's description, by the number that its item's
// key ends in.
type AnswerChapter struct {
	Chapter     int    `json:"chapter"`
	Description string `json:"description"`
}

// ReadAnswer checks raw against the answer's schema and decodes it.
func ReadAnswer(raw json.RawMessage) (Answer, error) {
	if err := prompts.ChapterDescriptions.Check(raw); err != nil {
		return Answer{}, err
	}
	var a Answer
	if err := json.Unmarshal(raw, &a); err != nil {
		return Answer{}, fmt.Errorf("decode the chapter descriptions answer: %w", err)
	}
	return a, nil
}

// Covers checks that a names only chapters, and each once, and answers how
// many of chapters it leaves out. A chapter that the answer leaves out keeps
// no description, and the rest stand.
func (a Answer) Covers(chapters []store.ChapterOutline) (int, error) {
	asked := map[int]bool{}
	for _, c := range chapters {
		asked[c.Number] = true
	}
	seen := map[int]bool{}
	for _, c := range a.Chapters {
		switch {
		case !asked[c.Chapter]:
			return 0, fmt.Errorf("the answer describes chapter %d, which the prompt did not quote", c.Chapter)
		case seen[c.Chapter]:
			return 0, fmt.Errorf("the answer describes chapter %d twice", c.Chapter)
		}
		seen[c.Chapter] = true
	}
	return len(asked) - len(seen), nil
}

// AfterDelivery is the hook that runs in the write that ends a deliver task
// done. Where the item is a book that the stage is due on, and its delivery
// settled at a deliverer that writes descriptions, it queues the book's task.
// Where the item is a chapter whose settled delivery holds a description that
// its record has not taken, it queues the write of that description.
func AfterDelivery(ctx context.Context, tx *store.Tx, task store.Task) error {
	if task.ItemKey == nil || task.Destination == nil {
		return nil
	}
	item, ok, err := tx.Item(ctx, *task.ItemKey)
	if err != nil || !ok {
		return err
	}
	set, err := connectors.AppliedSet(ctx, tx)
	if err != nil {
		return err
	}
	if item.PlacedThroughParent() {
		d, ok, err := tx.Delivery(ctx, item.Key, *task.Destination)
		if err != nil || !ok {
			return err
		}
		_, err = queueWrite(ctx, tx, set, d)
		return err
	}
	_, err = queueBook(ctx, tx, set, item.Key)
	return err
}

// AfterAnswer is the hook that runs in the write that ends a book's
// chapter-descriptions task done. It sets each description of the book's
// newest done answer on its chapter's deliveries, and queues the write of each
// onto the record that a settled delivery made. It sets none where
// store.ReadsQuotedParse finds the answer stale.
func AfterAnswer(log *slog.Logger) server.AfterStage {
	return func(ctx context.Context, tx *store.Tx, task store.Task) error {
		if task.ItemKey == nil {
			return nil
		}
		key := *task.ItemKey
		outputs, err := tx.Outputs(ctx, key)
		if err != nil {
			return err
		}
		newest := store.NewestDone(outputs, store.StageChapterDescriptions)
		if newest == nil || !store.ReadsQuotedParse(*newest, outputs) {
			return nil
		}
		answer, err := ReadAnswer(newest.Answer)
		if err != nil {
			return fmt.Errorf("read the chapter descriptions answer on %s: %w", key, err)
		}
		set, err := connectors.AppliedSet(ctx, tx)
		if err != nil {
			return err
		}
		queued := 0
		for _, c := range answer.Chapters {
			ready, err := tx.DescribeChapter(ctx, key+"#"+strconv.Itoa(c.Chapter), strings.Join(strings.Fields(c.Description), " "))
			if err != nil {
				return err
			}
			for _, d := range ready {
				did, err := queueWrite(ctx, tx, set, d)
				if err != nil {
					return err
				}
				if did {
					queued++
				}
			}
		}
		log.Info("set the book's chapter descriptions on their deliveries", "key", key, "described", len(answer.Chapters), "writes_queued", queued)
		return nil
	}
}

// AfterDescriptionWritten is the hook that runs in the write that ends a
// deliver-description task done, and stamps its delivery as one whose record
// took its description.
func AfterDescriptionWritten(ctx context.Context, tx *store.Tx, task store.Task) error {
	if task.ItemKey == nil || task.Destination == nil {
		return nil
	}
	return tx.DescriptionDelivered(ctx, *task.ItemKey, *task.Destination)
}

// queueWrite queues the write of d's description onto its record, where d's
// destination's deliverer writes descriptions under set.
func queueWrite(ctx context.Context, tx *store.Tx, set connectors.Set, d store.Delivery) (bool, error) {
	dest, ok := set.Destination(d.Destination)
	if !ok || !connectors.Describes(dest.Deliverer) || !d.TakesDescription() {
		return false, nil
	}
	return tx.QueueDescriptionDelivery(ctx, d.ItemKey, d.Destination, dest.Deliverer)
}

// queueBook queues the stage's task on the book under key where it is due,
// and a delivery of the book settled at a deliverer that writes descriptions
// under set.
func queueBook(ctx context.Context, tx *store.Tx, set connectors.Set, key string) (bool, error) {
	r, err := tx.Records(ctx, key)
	if err != nil {
		return false, err
	}
	_, open, err := tx.OpenTask(ctx, key, store.StageChapterDescriptions)
	if err != nil || !due(r, open) || !slices.ContainsFunc(r.Deliveries, func(d store.Delivery) bool {
		dest, ok := set.Destination(d.Destination)
		return ok && connectors.Describes(dest.Deliverer) && settledOnOwnRecord(d)
	}) {
		return false, err
	}
	_, err = tx.Enqueue(ctx, store.Task{ItemKey: &key, Stage: store.StageChapterDescriptions, Capability: Capability})
	return err == nil, err
}

// due says whether the stage runs on a book: no task of it is open, a
// delivery of the book settled on a record of its own, its sections name a
// chapter item, its pdf-text parse is done, and it holds no done answer of the
// prompt in force over its newest pdf-text parse.
func due(r store.ItemRecords, open bool) bool {
	return !open && slices.ContainsFunc(r.Deliveries, settledOnOwnRecord) &&
		slices.ContainsFunc(r.Sections, func(s store.Section) bool { return s.Kind == store.SectionChapter && s.ChildKey != nil }) &&
		slices.ContainsFunc(r.Outputs, func(o store.Output) bool {
			return o.Stage == store.StageParse && o.Producer == store.ExtractorPDFText && o.State == store.OutputDone
		}) &&
		!slices.ContainsFunc(r.Outputs, func(o store.Output) bool {
			return o.Stage == store.StageChapterDescriptions && o.Producer == Producer && o.ProducerVersion == prompts.ChapterDescriptions.Version &&
				o.State == store.OutputDone && store.ReadsQuotedParse(o, r.Outputs)
		})
}

func settledOnOwnRecord(d store.Delivery) bool {
	return d.Outcome == store.DeliveryDelivered || d.Outcome == store.DeliveryDeliveredToExisting
}

// Replayable is the stage as a replay runs it over each delivered book that it
// is due on, such as every book delivered before the stage existed, or with a
// new prompt. The replay first answers how many books it would run on and the
// median tokens by kind of the stage's newest stored runs, times that count,
// and queues only once a person confirms.
func Replayable(st *store.Store) server.Replayable {
	return server.Replayable{
		Capability: func(item store.Item) (string, bool) { return Capability, item.MediaType == extract.MediaTypePDF },
		Queue: func(ctx context.Context, tx *store.Tx, item store.Item) (bool, error) {
			set, err := connectors.AppliedSet(ctx, tx)
			if err != nil {
				return false, err
			}
			return queueBook(ctx, tx, set, item.Key)
		},
		Estimate: func(ctx context.Context, items []store.Item) (int, *store.Tokens, error) {
			return modelstage.Estimate(ctx, st, store.StageChapterDescriptions, items, due)
		},
	}
}
