package store

import (
	"context"
	"fmt"
	"slices"
)

// Settled says whether a delivery's outcome is final: the destination holds
// the item, or refused it naming the record that holds it. Nothing delivers a
// settled delivery again.
func (d Delivery) Settled() bool { return d.Outcome != DeliveryPending }

// Delivery reads the item's delivery to destination, and false where the store
// holds none.
func (t *Tx) Delivery(ctx context.Context, key, destination string) (Delivery, bool, error) {
	return first[Delivery](ctx, t.tx, table("deliveries"), `item_key = ? AND destination = ?`, key, destination)
}

// Deliveries reads each of the item's deliveries, one per destination.
func (t *Tx) Deliveries(ctx context.Context, key string) ([]Delivery, error) {
	return readInto[Delivery](ctx, t.tx, table("deliveries"), `item_key = ? ORDER BY destination`, key)
}

// QueueDelivery queues the task that writes item to destination through
// deliverer, and records the delivery pending where it is new, with the
// item's title, URL and source time, path and chapter as every attempt sends
// them. path is the item's file below the deliverer's root, and nil for a
// deliverer that writes no file. chapter is where a book's chapter sits in its
// book's record, and nil for every other item. playlist is the playlist that
// a watch adds the video to, and nil for every other deliverer. It queues
// nothing where the delivery is settled, because a destination can forget a
// record it held, so a second write could save the item again. It queues
// nothing where a deliver task for the item and destination is queued or
// leased. It answers whether it queued.
func (t *Tx) QueueDelivery(ctx context.Context, item Item, path *string, chapter *ChapterInBook, playlist *string, destination, deliverer string) (bool, error) {
	key := item.Key
	held, ok, err := t.Delivery(ctx, key, destination)
	if err != nil || (ok && held.Settled()) {
		return false, err
	}
	inFlight, err := t.deliverTasks(ctx, key, `state IN ('queued', 'leased') AND destination = ?`, destination)
	if err != nil || len(inFlight) > 0 {
		return false, err
	}
	if !ok {
		d := Delivery{
			ItemKey: key, Destination: destination, Outcome: DeliveryPending, Title: item.Title, URL: item.URL, SourceTS: item.SourceTS,
			Path: path, Playlist: playlist,
		}
		if chapter != nil {
			d.BookDestinationID, d.PDFPageStart, d.PDFPageEnd = &chapter.BookDestinationID, &chapter.PDFPageStart, &chapter.PDFPageEnd
			d.PrintedPageStart, d.PrintedPageEnd = chapter.PrintedPageStart, chapter.PrintedPageEnd
		}
		if err := t.PutDelivery(ctx, d); err != nil {
			return false, err
		}
	}
	_, err = t.Enqueue(ctx, Task{ItemKey: &key, Destination: &destination, Stage: StageDeliver, Capability: DeliverCapability(deliverer)})
	return err == nil, err
}

// WithdrawDeliveries ends each queued deliver task of the item under key whose
// destination is not keep, and says on its pending delivery why it stopped.
// keep is the destination that the item's decisions now send it to, and "" for
// none, as after a drop. A task already leased runs on, and its report records
// what the destination answered.
func (t *Tx) WithdrawDeliveries(ctx context.Context, key, keep string) error {
	queued, err := t.deliverTasks(ctx, key, `state = 'queued' AND destination != ?`, keep)
	if err != nil {
		return err
	}
	for _, task := range queued {
		why := fmt.Sprintf("withdrawn: the item's newest placement no longer sends it to %s", *task.Destination)
		if _, err := t.tx.ExecContext(ctx, `UPDATE tasks SET state = 'done', error = ?, updated_ts = ? WHERE id = ?`,
			why, t.stamp(), task.ID); err != nil {
			return fmt.Errorf("withdraw task %s: %w", task.ID, err)
		}
		d, ok, err := t.Delivery(ctx, key, *task.Destination)
		if err != nil {
			return err
		}
		if ok && !d.Settled() {
			d.LastError = &why
			if err := t.PutDelivery(ctx, d); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *Tx) deliverTasks(ctx context.Context, key, where string, args ...any) ([]Task, error) {
	return readInto[Task](ctx, t.tx, table("tasks"), `item_key = ? AND stage = ? AND `+where,
		append([]any{key, StageDeliver}, args...)...)
}

// DeliveryAttempt is how one run of a deliver task ended: the outcome, the
// destination's own id for the record that holds the item, and the
// destination's answer where it is pending or refused.
type DeliveryAttempt struct {
	Outcome       string
	DestinationID *string
	Error         *string
}

// RecordDelivery writes how the deliver task's run ended into its delivery,
// counting the attempt. A pending attempt keeps the id an earlier one found.
func (t *Tx) RecordDelivery(ctx context.Context, task Task, a DeliveryAttempt) error {
	if task.ItemKey == nil || task.Destination == nil || task.Stage != StageDeliver {
		return fmt.Errorf("task %s is no deliver task, so it records no delivery", task.ID)
	}
	if !slices.Contains([]string{DeliveryPending, DeliveryDelivered, DeliveryDeliveredToExisting, DeliveryRefused}, a.Outcome) {
		return fmt.Errorf("a delivery ends pending, delivered, delivered-to-existing or refused, not %q", a.Outcome)
	}
	d, _, err := t.Delivery(ctx, *task.ItemKey, *task.Destination)
	if err != nil {
		return err
	}
	d.ItemKey, d.Destination, d.Outcome, d.LastError = *task.ItemKey, *task.Destination, a.Outcome, a.Error
	d.Attempts++
	if a.DestinationID != nil {
		d.DestinationID = a.DestinationID
	}
	return t.PutDelivery(ctx, d)
}

// UnsettledKeysReadAs reads the key of each item whose newest read decision
// has verdict and that holds no settled delivery: each item that a changed set
// may now send to a destination. A book's chapters follow each other in their
// order, so #2 comes before #10.
func (t *Tx) UnsettledKeysReadAs(ctx context.Context, verdict string) ([]string, error) {
	rows, err := t.tx.QueryContext(ctx, `
SELECT i.key FROM items i
WHERE (SELECT d.verdict FROM decisions d WHERE d.item_key = i.key AND d.gate = ? ORDER BY d.sequence DESC LIMIT 1) = ?
	AND NOT EXISTS (SELECT 1 FROM deliveries x WHERE x.item_key = i.key AND x.outcome != ?)
ORDER BY coalesce(i.parent_key, i.key), length(i.key), i.key`, GateRead, verdict, DeliveryPending)
	if err != nil {
		return nil, fmt.Errorf("select the items read %s that hold no settled delivery: %w", verdict, err)
	}
	defer func() { _ = rows.Close() }()
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, rows.Err()
}

// DescribeChapter sets description on each delivery of the chapter under key.
// A delivery that held other text is written again, so its stamp clears. It
// answers each delivery that can take its description now: one that settled
// on a record of its own and whose write has not ended. A refused delivery
// names another's record, so it takes none.
func (t *Tx) DescribeChapter(ctx context.Context, key, description string) ([]Delivery, error) {
	held, err := t.Deliveries(ctx, key)
	if err != nil {
		return nil, err
	}
	var ready []Delivery
	for _, d := range held {
		if d.Description == nil || *d.Description != description {
			d.Description, d.DescriptionDeliveredTS = &description, nil
			if err := t.PutDelivery(ctx, d); err != nil {
				return nil, err
			}
		}
		if d.TakesDescription() {
			ready = append(ready, d)
		}
	}
	return ready, nil
}

// TakesDescription says whether the delivery's record can take its
// description now: it holds one that no record took, and it settled on a
// record of its own.
func (d Delivery) TakesDescription() bool {
	return d.Description != nil && d.DescriptionDeliveredTS == nil && d.DestinationID != nil &&
		(d.Outcome == DeliveryDelivered || d.Outcome == DeliveryDeliveredToExisting)
}

// QueueDescriptionDelivery queues the task that writes the description of the
// item's delivery to destination onto the destination's record, through
// deliverer. It queues none where the delivery cannot take it now, as
// TakesDescription answers, or where such a task is queued or leased. It
// answers whether it queued.
func (t *Tx) QueueDescriptionDelivery(ctx context.Context, key, destination, deliverer string) (bool, error) {
	d, ok, err := t.Delivery(ctx, key, destination)
	if err != nil || !ok || !d.TakesDescription() {
		return false, err
	}
	open, err := readInto[Task](ctx, t.tx, table("tasks"), `item_key = ? AND stage = ? AND destination = ? AND state IN ('queued', 'leased')`,
		key, StageDeliverDescription, destination)
	if err != nil || len(open) > 0 {
		return false, err
	}
	_, err = t.Enqueue(ctx, Task{ItemKey: &key, Destination: &destination, Stage: StageDeliverDescription, Capability: DeliverDescriptionCapability(deliverer)})
	return err == nil, err
}

// RecordDescription writes how the deliver-description task's write ended
// into its delivery. Under DeliveryDelivered the record took the delivery's
// description, which becomes DescriptionWritten. Under DeliveryRefused the
// record kept a description that someone else wrote, so DescriptionWritten
// clears and no later write replaces that text. Either way the write is
// stamped as ended.
func (t *Tx) RecordDescription(ctx context.Context, task Task, outcome string) error {
	if task.ItemKey == nil || task.Destination == nil || task.Stage != StageDeliverDescription {
		return fmt.Errorf("task %s is no deliver-description task, so it records no description", task.ID)
	}
	if outcome != DeliveryDelivered && outcome != DeliveryRefused {
		return fmt.Errorf("a description's write ends delivered or refused, not %q", outcome)
	}
	d, ok, err := t.Delivery(ctx, *task.ItemKey, *task.Destination)
	if err != nil || !ok {
		return err
	}
	stamp := t.stamp()
	d.DescriptionDeliveredTS, d.DescriptionWritten = &stamp, nil
	if outcome == DeliveryDelivered {
		d.DescriptionWritten = d.Description
	}
	return t.PutDelivery(ctx, d)
}

// UndeliveredChapterKeys reads the key of each book's chapter that holds no
// delivery while its book holds one delivered or delivered to existing, each
// book's chapters in their order.
func (t *Tx) UndeliveredChapterKeys(ctx context.Context) ([]string, error) {
	rows, err := t.tx.QueryContext(ctx, `
SELECT c.key FROM items c
WHERE c.media_type = ? AND c.parent_key IS NOT NULL
	AND NOT EXISTS (SELECT 1 FROM deliveries x WHERE x.item_key = c.key)
	AND EXISTS (SELECT 1 FROM deliveries b WHERE b.item_key = c.parent_key AND b.outcome IN (?, ?))
ORDER BY c.parent_key, length(c.key), c.key`, MediaTypeChapter, DeliveryDelivered, DeliveryDeliveredToExisting)
	if err != nil {
		return nil, fmt.Errorf("select the chapters of delivered books that hold no delivery: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, rows.Err()
}
