package store

import (
	"context"
	"fmt"
	"time"

	"github.com/datapointchris/ingestion/store/queries"
)

// OutboxMark is how far the outbox has shipped one table: through each row
// stamped before ThroughStamp, and each at it whose stored_order is at most
// ThroughOrder.
type OutboxMark struct {
	Table        string
	ThroughStamp string
	ThroughOrder int64
	// Shipped counts the records every accepted batch carried, resends
	// included.
	Shipped int64
}

// OutboxMarks reads every table's mark. A table missing from the answer has
// shipped nothing.
func (s *Store) OutboxMarks(ctx context.Context) (map[string]OutboxMark, error) {
	rows, err := s.q.OutboxMarks(ctx)
	if err != nil {
		return nil, fmt.Errorf("read the outbox's marks: %w", err)
	}
	marks := make(map[string]OutboxMark, len(rows))
	for _, r := range rows {
		marks[r.SourceTable] = OutboxMark{Table: r.SourceTable, ThroughStamp: r.ThroughStamp, ThroughOrder: r.ThroughStoredOrder, Shipped: r.Shipped}
	}
	return marks, nil
}

// KeepOutboxMark writes m, under the release that moved it.
func (s *Store) KeepOutboxMark(ctx context.Context, m OutboxMark, version string) error {
	err := s.q.KeepOutboxMark(ctx, queries.KeepOutboxMarkParams{
		SourceTable: m.Table, ThroughStamp: m.ThroughStamp, ThroughStoredOrder: &m.ThroughOrder, Shipped: m.Shipped,
		MovedTs: Stamp(time.Now()), ServiceVersion: version,
	})
	if err != nil {
		return fmt.Errorf("keep %s's outbox mark: %w", m.Table, err)
	}
	return nil
}
