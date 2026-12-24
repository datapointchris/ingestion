package handover

import (
	"context"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/store"
)

// Reconcile is the store's Settled hook. It queues a hand-over of a finished
// item where this write finished it, and again where an item handed over
// before now sends something else. A finished item that was never handed
// over, and that this write did not finish, waits for Queue, so the writes
// that touch past items send none of them.
func Reconcile(ctx context.Context, tx *store.Tx, r store.ItemRecords, moved bool) error {
	if !Finished(r) {
		return nil
	}
	held, handed, err := tx.HandOver(ctx, r.Item.Key)
	if err != nil || (!handed && !moved) {
		return err
	}
	digest, err := Digest(r, placedOnIn(ctx, tx))
	if err != nil || (handed && held.Digest == digest) {
		return err
	}
	_, err = tx.QueueHandOver(ctx, r.Item.Key, digest)
	return err
}

// Queue queues the first hand-over of up to limit finished items that were
// never handed over, in key order after the key after. It answers the keys it
// queued, the last key it read, and whether no key is left past that one.
func Queue(ctx context.Context, tx *store.Tx, after string, limit int) (queued []string, last string, done bool, err error) {
	const page = 200
	placedOn := placedOnIn(ctx, tx)
	last = after
	for len(queued) < limit {
		keys, err := tx.NeverHandedOver(ctx, last, page)
		if err != nil {
			return queued, last, false, err
		}
		for _, key := range keys {
			last = key
			r, err := tx.Records(ctx, key)
			if err != nil {
				return queued, last, false, err
			}
			if !Finished(r) {
				continue
			}
			digest, err := Digest(r, placedOn)
			if err != nil {
				return queued, last, false, err
			}
			if _, err := tx.QueueHandOver(ctx, key, digest); err != nil {
				return queued, last, false, err
			}
			if queued = append(queued, key); len(queued) == limit {
				return queued, last, false, nil
			}
		}
		if len(keys) < page {
			return queued, last, true, nil
		}
	}
	return queued, last, false, nil
}

// placedOnIn reads each placement's destination in the set in force, read
// once on its first call. A set that does not read names none.
func placedOnIn(ctx context.Context, src connectors.AppliedSource) PlacedOn {
	var set *connectors.Set
	return func(side store.Decision) (connectors.Destination, bool) {
		if set == nil {
			read, err := connectors.AppliedSet(ctx, src)
			if err != nil {
				return connectors.Destination{}, false
			}
			set = &read
		}
		if side.Destination != nil {
			return set.Destination(*side.Destination)
		}
		return set.SideDefault(side.Verdict)
	}
}
