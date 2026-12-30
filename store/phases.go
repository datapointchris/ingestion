package store

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/datapointchris/ingestion/store/queries"
)

// phaseBatch bounds how many items one read settles.
const phaseBatch = 500

// itemColumn is a logged table's column that joins its rows to items, the
// same way that recordsOf joins them.
type itemColumn struct {
	table  Table
	column string
	// blob says the column holds a blob's SHA-256, which joins a row to each
	// item whose blob_sha256 it is.
	blob bool
}

// itemColumns is how each logged table joins its rows to items, from the
// schema's columns: items by its key, blobs by its SHA-256, and every other
// table by its item_key column, or by its blob_sha256 where it has none. When
// a stage adds a table with either column, this finds it unchanged.
func itemColumns(columns []queries.TableColumnsRow) []itemColumn {
	names := map[string]map[string]bool{}
	for _, c := range columns {
		if names[c.TableName] == nil {
			names[c.TableName] = map[string]bool{}
		}
		names[c.TableName][c.ColumnName] = true
	}
	var out []itemColumn
	for _, t := range Tables {
		switch {
		case t.Name == "items":
			out = append(out, itemColumn{table: t, column: "key"})
		case t.Name == "blobs":
			out = append(out, itemColumn{table: t, column: "sha256", blob: true})
		case names[t.Name]["item_key"]:
			out = append(out, itemColumn{table: t, column: "item_key"})
		case names[t.Name]["blob_sha256"]:
			out = append(out, itemColumn{table: t, column: "blob_sha256", blob: true})
		}
	}
	return out
}

// settleTouched settles the phase of each item that a row this write stamped
// joins to. The guard refuses a row stamped other than by the write in flight,
// so the stamp finds each row that the write added or changed, by put or by
// SQL. The store deletes no row, so no change goes unstamped. It names each
// table that Tables declares, so it is not a sqlc query.
func (s *Store) settleTouched(ctx context.Context, tx *Tx) error {
	selects := make([]string, len(s.itemColumns))
	for i, ic := range s.itemColumns {
		touched := `SELECT ` + quote(ic.column) + ` FROM ` + ic.table.Name +
			` WHERE ` + ic.table.StampSQL("") + ` = $1 AND ` + quote(ic.column) + ` IS NOT NULL`
		if ic.blob {
			touched = `SELECT key FROM items WHERE blob_sha256 IN (` + touched + `)`
		}
		selects[i] = touched
	}
	rows, err := tx.tx.Query(ctx, strings.Join(selects, ` UNION `), tx.stamp())
	if err != nil {
		return fmt.Errorf("read the items a write touched: %w", err)
	}
	keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("read the items a write touched: %w", err)
	}
	slices.Sort(keys)
	_, err = tx.settlePhases(ctx, keys, true)
	return err
}

// PhaseMove runs in the write that moves an item's phase, with the item's
// records as the write left them and the phase it held before, nil where it
// held none. Its rows land in that write.
type PhaseMove func(ctx context.Context, tx *Tx, r ItemRecords, from *string) error

// WithPhaseMove runs move in each write that moves an item's phase, such as
// into review or out of it.
func WithPhaseMove(move PhaseMove) Option {
	return func(s *Store) { s.phaseMove = move }
}

// settlePhases writes the phase that Phase decides on each item under keys
// whose row holds another, and answers how many it moved. The write stamps
// the row, so the outbox ships the item again with its new phase. It runs the
// store's PhaseMove on each item it moves, and where touched says that the
// write's own rows named keys, its Settled on each item.
func (t *Tx) settlePhases(ctx context.Context, keys []string, touched bool) (int, error) {
	moved := 0
	for start := 0; start < len(keys); start += phaseBatch {
		batch := keys[start:min(start+phaseBatch, len(keys))]
		items, err := fromRows[Item](t.q.ItemsByKeys(ctx, batch))
		if err != nil {
			return moved, err
		}
		records, err := recordsOf(ctx, t.q, items)
		if err != nil {
			return moved, err
		}
		for _, r := range records {
			phase := r.Phase()
			moves := r.Item.Phase == nil || *r.Item.Phase != phase
			if moves {
				if err := t.q.SetItemPhase(ctx, queries.SetItemPhaseParams{Phase: &phase, UpdatedTs: t.stamp(), Key: r.Item.Key}); err != nil {
					return moved, fmt.Errorf("keep %s's phase: %w", r.Item.Key, err)
				}
				if t.phaseMove != nil {
					if err := t.phaseMove(ctx, t, r, r.Item.Phase); err != nil {
						return moved, fmt.Errorf("act on %s's move to %s: %w", r.Item.Key, phase, err)
					}
				}
				moved++
			}
			if touched && t.settled != nil {
				r.Item.Phase = &phase
				if err := t.settled(ctx, t, r, moves); err != nil {
					return moved, fmt.Errorf("act on the write that touched %s: %w", r.Item.Key, err)
				}
			}
		}
	}
	return moved, nil
}

// SettlePhases settles every item's phase, a batch to a write, and answers how
// many items it read and how many it moved. A store that an earlier release
// wrote holds no phase, or one that an earlier Phase decided, and each item
// it moves ships again. Other writes run between its batches, each settling
// the phases of its own items. Once every batch is written, Items trusts the
// stored phase.
func (s *Store) SettlePhases(ctx context.Context) (items, moved int, err error) {
	after := ""
	for {
		var keys []string
		var n int
		err := s.Update(ctx, func(tx *Tx) error {
			var err error
			keys, err = tx.q.ItemKeysAfter(ctx, queries.ItemKeysAfterParams{After: after, RowLimit: phaseBatch})
			if err != nil {
				return err
			}
			n, err = tx.settlePhases(ctx, keys, false)
			return err
		})
		if err != nil {
			return items, moved, fmt.Errorf("settle each item's phase: %w", err)
		}
		items, moved = items+len(keys), moved+n
		if len(keys) < phaseBatch {
			s.phasesSettled.Store(true)
			return items, moved, nil
		}
		after = keys[len(keys)-1]
	}
}
