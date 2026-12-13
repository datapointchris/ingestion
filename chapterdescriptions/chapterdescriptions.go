// Package chapterdescriptions is the model stage that describes each chapter
// of a book in one sentence, for a learner who reads it beside the chapter at
// its destination. It dispatches the fleet library's kind
// ingestion.chapters.describe, and Kind holds this build's copy of the kind's
// answer schema and inputs.
//
// The task's subject is the book, so one call describes every chapter. serve
// queues it in the write that ends the book's delivery to a deliverer that
// writes descriptions, once the book's chapters are queued for delivery
// there, so no call is spent on a book that no such destination holds. The
// claim hands the worker each chapter that the book's newest sections name,
// with the headings inside it. The prompt quotes those, with each chapter's
// opening pages of the pdf-text parse. The answer names each chapter by the
// number that its item's key ends in. sections.Write keeps that number fixed
// across sections versions.
//
// When the task ends done, serve sets each description on its chapter's
// deliveries. Each delivery that settled on a record of its own then queues a
// deliver-description task. That task writes the description onto the record
// where the record holds none, or still holds the text that ingestion last
// wrote, so a newer prompt's answer replaces ingestion's own text and never a
// person's. A chapter whose delivery settles later queues its write then. The
// stage sits on no item's line and holds back no delivery.
package chapterdescriptions

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

const (
	// Capability is the capability of every chapter-descriptions task.
	Capability = store.StageChapterDescriptions
	// Producer names the stage's outputs, whose version is the prompt's.
	Producer = "chapter-describer"
)

// Answer is the model's answer, as answer.schema.json holds it. ReadAnswer
// decodes it.
type Answer struct {
	Chapters []AnswerChapter `json:"chapters"`
}

// AnswerChapter is one chapter's description, by the id that the prompt
// quoted it under.
type AnswerChapter struct {
	ID          string `json:"id"`
	Description string `json:"description"`
}

// ChapterID is the id that the prompt quotes the chapter under whose item's
// key ends in number. Its letter keeps a model from answering with the
// chapter number that a title prints, which differs from the key's wherever
// the outline lists front matter.
func ChapterID(number int) string {
	return "k" + strconv.Itoa(number)
}

// chapterNumber is the number that id names, as ChapterID writes it.
func chapterNumber(id string) (int, bool) {
	digits, ok := strings.CutPrefix(id, "k")
	n, err := strconv.Atoi(digits)
	return n, ok && err == nil && n > 0
}

// ReadAnswer checks raw against the answer's schema and decodes it.
func ReadAnswer(raw json.RawMessage) (Answer, error) {
	if err := Kind.Check(raw); err != nil {
		return Answer{}, err
	}
	var a Answer
	if err := json.Unmarshal(raw, &a); err != nil {
		return Answer{}, fmt.Errorf("decode the chapter descriptions answer: %w", err)
	}
	return a, nil
}

// Each is the answer's description of each chapter that it names once, by
// the chapter's number, with its whitespace collapsed. A chapter that the
// answer names twice takes neither description, because nothing tells which
// one the model meant.
func (a Answer) Each() map[int]string {
	named := map[int]int{}
	for _, c := range a.Chapters {
		if n, ok := chapterNumber(c.ID); ok {
			named[n]++
		}
	}
	out := map[int]string{}
	for _, c := range a.Chapters {
		n, ok := chapterNumber(c.ID)
		if text := strings.Join(strings.Fields(c.Description), " "); ok && named[n] == 1 && text != "" {
			out[n] = text
		}
	}
	return out
}

// Covers answers the number of each of chapters that the answer leaves
// undescribed, and how many of its descriptions name no chapter that the
// prompt quoted.
func (a Answer) Covers(chapters []store.ChapterOutline) (left []int, stray int) {
	each := a.Each()
	for _, c := range chapters {
		if _, ok := each[c.Number]; !ok {
			left = append(left, c.Number)
		}
	}
	return left, len(each) - (len(chapters) - len(left))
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
		queued, each := 0, answer.Each()
		for _, number := range slices.Sorted(maps.Keys(each)) {
			ready, err := tx.DescribeChapter(ctx, key+"#"+strconv.Itoa(number), each[number])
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
		log.Info("set the book's chapter descriptions on their deliveries", "key", key, "described", len(each), "writes_queued", queued)
		return nil
	}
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
	templates, err := tx.KindTemplates(ctx)
	if err != nil {
		return false, err
	}
	r, err := tx.Records(ctx, key)
	if err != nil {
		return false, err
	}
	_, open, err := tx.OpenTask(ctx, key, store.StageChapterDescriptions)
	if err != nil || !due(templates, r, open) || !slices.ContainsFunc(r.Deliveries, func(d store.Delivery) bool {
		dest, ok := set.Destination(d.Destination)
		return ok && connectors.Describes(dest.Deliverer) && settledOnOwnRecord(d)
	}) {
		return false, err
	}
	_, err = tx.Enqueue(ctx, store.Task{ItemKey: &key, Stage: store.StageChapterDescriptions, Capability: Capability})
	return err == nil, err
}

// due says whether the stage runs on a book: no task of it is open, a
// delivery of the book settled on a record of its own, its newest sections
// name a chapter item, its pdf-text parse is done, and it holds no done answer
// of the kind's version in force, as templates holds it, over that parse. A
// done answer describes every chapter, because the handler fails one that
// leaves a chapter out. A new version of the kind or a new parse makes every
// book due again.
func due(templates store.KindTemplates, r store.ItemRecords, open bool) bool {
	return !open && slices.ContainsFunc(r.Deliveries, settledOnOwnRecord) &&
		len(store.ChapterOutlinesOf(r.Item.Key, r.Sections)) > 0 &&
		slices.ContainsFunc(r.Outputs, func(o store.Output) bool {
			return o.Stage == store.StageParse && o.Producer == store.ExtractorPDFText && o.State == store.OutputDone
		}) &&
		!slices.ContainsFunc(r.Outputs, func(o store.Output) bool {
			return o.Stage == store.StageChapterDescriptions && o.Producer == Producer && templates.Current(store.KindChapterDescriptions, o.ProducerVersion) &&
				o.State == store.OutputDone && store.ReadsQuotedParse(o, r.Outputs)
		})
}

func settledOnOwnRecord(d store.Delivery) bool {
	return d.Outcome == store.DeliveryDelivered || d.Outcome == store.DeliveryDeliveredToExisting
}

// Replayable is the stage as a replay runs it over each delivered book that it
// is due on. That covers every book delivered before the stage existed, every
// book after a new prompt, and a book whose answer failed, such as one that
// left a chapter out. That failed call is sent again as a dispatch of its own.
// The
// replay first answers how many books it would run on and the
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
			templates, err := st.KindTemplates(ctx)
			if err != nil {
				return 0, nil, err
			}
			return modelstage.Estimate(ctx, st, store.StageChapterDescriptions, items, func(r store.ItemRecords, open bool) bool { return due(templates, r, open) })
		},
	}
}
