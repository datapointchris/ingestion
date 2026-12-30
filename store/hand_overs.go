package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/datapointchris/ingestion/store/queries"
)

// StageHandOver sends a finished item whole to the content library, a dropped
// or archived one too, and again whenever what it sends changes. Its
// capability is its name. It sits on no item's line, so its tasks move no
// item's phase, and no placement withdraws it.
const StageHandOver = "hand-over"

// HandOver is an item's row of hand_overs: the revision that its next
// hand-over sends, and the digest of what that revision holds.
type HandOver struct {
	ItemKey  string
	Revision int
	Digest   string
	QueuedTS string
}

// Settled runs in each write, once for each item whose rows the write stamped,
// after the write settles the item's phase. r holds the item's records as the
// write left them, with the phase it settled. moved says whether this write
// moved that phase. Its rows land in the write.
type Settled func(ctx context.Context, tx *Tx, r ItemRecords, moved bool) error

// WithSettled runs settled on each item that a write touches.
func WithSettled(settled Settled) Option {
	return func(s *Store) { s.settled = settled }
}

// HandOver reads the item's row of hand_overs, and false where no hand-over
// of it was ever queued.
func (t *Tx) HandOver(ctx context.Context, key string) (HandOver, bool, error) {
	return handOverOf(ctx, t.q, key)
}

func handOverOf(ctx context.Context, q *queries.Queries, key string) (HandOver, bool, error) {
	row, err := q.HandOverOf(ctx, key)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return HandOver{}, false, nil
	case err != nil:
		return HandOver{}, false, fmt.Errorf("read %s's hand-over: %w", key, err)
	}
	return HandOver{ItemKey: key, Revision: int(row.Revision), Digest: row.Digest, QueuedTS: row.QueuedTs}, true, nil
}

// QueueHandOver records digest as the item's next revision, queues the task
// that sends it, and answers that revision. Where a hand-over task of the item
// already waits queued, it queues no second one, because that task reads the
// item whole when its worker asks.
func (t *Tx) QueueHandOver(ctx context.Context, key, digest string) (int, error) {
	held, ok, err := t.HandOver(ctx, key)
	if err != nil {
		return 0, err
	}
	revision := 1
	if ok {
		revision = held.Revision + 1
	}
	if err := t.q.PutHandOver(ctx, queries.PutHandOverParams{
		ItemKey: key, Revision: int64(revision), Digest: digest, QueuedTs: t.stamp(),
	}); err != nil {
		return 0, fmt.Errorf("keep %s's hand-over: %w", key, err)
	}
	_, waiting, err := fromRow[Task](t.q.TaskInState(ctx, queries.TaskInStateParams{ItemKey: &key, Stage: StageHandOver, State: TaskQueued}))
	if err != nil || waiting {
		return revision, err
	}
	_, err = t.Enqueue(ctx, Task{ItemKey: &key, Stage: StageHandOver, Capability: StageHandOver})
	return revision, err
}

// NeverHandedOver reads up to limit keys after after, in key order, of items
// that no hand-over was ever queued for and that may be finished: no book's
// chapter, and no item that waits in review or split into topics. The caller
// reads each one's records to know.
func (t *Tx) NeverHandedOver(ctx context.Context, after string, limit int) ([]string, error) {
	keys, err := t.q.NeverHandedOver(ctx, queries.NeverHandedOverParams{
		After: after, ChapterMediaType: MediaTypeChapter, UnfinishedPhases: []string{PhaseReview, PhaseSplit}, RowLimit: int64(limit),
	})
	if err != nil {
		return nil, fmt.Errorf("read the items never handed over: %w", err)
	}
	return keys, nil
}

// HandedOver reads up to limit keys after after, in key order, of items that
// a hand-over was queued for.
func (t *Tx) HandedOver(ctx context.Context, after string, limit int) ([]string, error) {
	keys, err := t.q.HandedOver(ctx, queries.HandedOverParams{After: after, RowLimit: int64(limit)})
	if err != nil {
		return nil, fmt.Errorf("read the items handed over: %w", err)
	}
	return keys, nil
}

// HandOverRead is what one hand-over of an item reads, in one snapshot: the
// item's records and the revision it sends, and through EachUnit the units of
// a parse, a page at a time.
type HandOverRead struct {
	Records ItemRecords
	// Revision is the revision that the item's newest queued hand-over
	// recorded, and 0 where none was queued.
	Revision int
	q        *queries.Queries
}

// ReadHandOver reads the item under key for its hand-over in one snapshot,
// and hands what it read to read while the snapshot holds. It answers
// ErrNoItem where the store holds no such item.
func (s *Store) ReadHandOver(ctx context.Context, key string, read func(HandOverRead) error) error {
	tx, err := s.snapshot(ctx)
	if err != nil {
		return err
	}
	defer rollback(ctx, tx)
	q := queries.New(tx)
	records, err := itemRecords(ctx, q, key)
	if err != nil {
		return err
	}
	held, _, err := handOverOf(ctx, q, key)
	if err != nil {
		return err
	}
	return read(HandOverRead{Records: records, Revision: held.Revision, q: q})
}

// unitPage bounds how many units EachUnit holds at once.
const unitPage = 32

// EachUnit hands each unit of parse to each, in order, and stops once each
// answers false. It reads unitPage units at a time, so a parse of any length
// reads in the memory of that many units.
func (h HandOverRead) EachUnit(ctx context.Context, parse Output, each func(Unit) (more bool, err error)) error {
	var after int64
	for {
		page, err := h.q.ParseUnitsAfter(ctx, queries.ParseUnitsAfterParams{
			ItemKey: parse.ItemKey, Extractor: parse.Producer, ExtractorVersion: parse.ProducerVersion, After: after, RowLimit: unitPage,
		})
		if err != nil {
			return fmt.Errorf("read %s's units: %w", parse.ItemKey, err)
		}
		for _, u := range page {
			more, err := each(Unit{N: int(u.N), Label: u.Label, Text: u.Text})
			if err != nil || !more {
				return err
			}
			after = u.N
		}
		if len(page) < unitPage {
			return nil
		}
	}
}
