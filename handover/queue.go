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

// Past names the past items that Queue reads.
type Past string

const (
	// PastSettled is each finished item that was never handed over, such as
	// one that finished before the service held the stage.
	PastSettled Past = "settled"
	// PastChanged is each item handed over before whose hand-over now sends
	// something else, with no write since that touched it, such as after a
	// release that sends a new field. Reconcile runs only in a write that
	// touches an item, so it queues none of them.
	PastChanged Past = "changed"
)

// Queue queues a hand-over of up to limit of the past items that past names,
// in key order after the key after, from one page of keys. It answers the keys
// it queued, the last key it read, and whether no key is left past that one.
// A page to a call keeps a write that queues few items as short as one that
// queues many.
func Queue(ctx context.Context, tx *store.Tx, past Past, after string, limit int) (queued []string, last string, done bool, err error) {
	const page = 200
	read := tx.NeverHandedOver
	if past == PastChanged {
		read = tx.HandedOver
	}
	keys, err := read(ctx, after, page)
	if err != nil {
		return nil, after, false, err
	}
	placedOn := placedOnIn(ctx, tx)
	last = after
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
		if past == PastChanged {
			held, _, err := tx.HandOver(ctx, key)
			if err != nil {
				return queued, last, false, err
			}
			if held.Digest == digest {
				continue
			}
		}
		if _, err := tx.QueueHandOver(ctx, key, digest); err != nil {
			return queued, last, false, err
		}
		if queued = append(queued, key); len(queued) == limit {
			return queued, last, false, nil
		}
	}
	return queued, last, len(keys) < page, nil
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
