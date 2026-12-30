package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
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
	return handOverOf(ctx, t.tx, key)
}

func handOverOf(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, key string,
) (HandOver, bool, error) {
	h := HandOver{ItemKey: key}
	err := db.QueryRowContext(ctx, `SELECT revision, digest, queued_ts FROM hand_overs WHERE item_key = ?`, key).
		Scan(&h.Revision, &h.Digest, &h.QueuedTS)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return HandOver{}, false, nil
	case err != nil:
		return HandOver{}, false, fmt.Errorf("read %s's hand-over: %w", key, err)
	}
	return h, true, nil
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
	if _, err := t.tx.ExecContext(ctx, `INSERT INTO hand_overs (item_key, revision, digest, queued_ts) VALUES (?, ?, ?, ?)
		ON CONFLICT (item_key) DO UPDATE SET revision = excluded.revision, digest = excluded.digest, queued_ts = excluded.queued_ts`,
		key, revision, digest, t.stamp()); err != nil {
		return 0, fmt.Errorf("keep %s's hand-over: %w", key, err)
	}
	_, waiting, err := first[Task](ctx, t.tx, table("tasks"), `item_key = ? AND stage = ? AND state = ?`, key, StageHandOver, TaskQueued)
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
	rows, err := t.tx.QueryContext(ctx, `SELECT key FROM items
		WHERE key > ? AND media_type <> ? AND coalesce(phase, '') NOT IN (?, ?)
			AND NOT EXISTS (SELECT 1 FROM hand_overs WHERE item_key = items.key)
		ORDER BY key LIMIT ?`, after, MediaTypeChapter, PhaseReview, PhaseSplit, limit)
	if err != nil {
		return nil, fmt.Errorf("read the items never handed over: %w", err)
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

// HandedOver reads up to limit keys after after, in key order, of items that
// a hand-over was queued for.
func (t *Tx) HandedOver(ctx context.Context, after string, limit int) ([]string, error) {
	rows, err := t.tx.QueryContext(ctx, `SELECT item_key FROM hand_overs WHERE item_key > ? ORDER BY item_key LIMIT ?`, after, limit)
	if err != nil {
		return nil, fmt.Errorf("read the items handed over: %w", err)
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

// HandOverRead is what one hand-over of an item reads, in one snapshot: the
// item's records and the revision it sends, and through EachUnit the units of
// a parse, a row at a time.
type HandOverRead struct {
	Records ItemRecords
	// Revision is the revision that the item's newest queued hand-over
	// recorded, and 0 where none was queued.
	Revision int
	tx       *sql.Tx
}

// ReadHandOver reads the item under key for its hand-over in one snapshot,
// and hands what it read to read while the snapshot holds. It answers
// ErrNoItem where the store holds no such item.
func (s *Store) ReadHandOver(ctx context.Context, key string, read func(HandOverRead) error) error {
	tx, err := s.snapshot(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	records, err := itemRecords(ctx, tx, key)
	if err != nil {
		return err
	}
	held, _, err := handOverOf(ctx, tx, key)
	if err != nil {
		return err
	}
	return read(HandOverRead{Records: records, Revision: held.Revision, tx: tx})
}

// EachUnit hands each unit of parse to each, in order, one row at a time, and
// stops once each answers false. No unit is held once each returns, so a
// parse of any length reads in the memory of its longest unit.
func (h HandOverRead) EachUnit(ctx context.Context, parse Output, each func(Unit) (more bool, err error)) error {
	rows, err := h.tx.QueryContext(ctx, `SELECT n, label, text FROM parse_units
		WHERE item_key = ? AND extractor = ? AND extractor_version = ? ORDER BY n`, parse.ItemKey, parse.Producer, parse.ProducerVersion)
	if err != nil {
		return fmt.Errorf("read %s's units: %w", parse.ItemKey, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var u Unit
		var label sql.NullString
		if err := rows.Scan(&u.N, &label, &u.Text); err != nil {
			return fmt.Errorf("read %s's units: %w", parse.ItemKey, err)
		}
		u.Label = nullable(label)
		more, err := each(u)
		if err != nil || !more {
			return err
		}
	}
	return rows.Err()
}
