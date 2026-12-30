package handover

import (
	"context"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/store"
)

// Reconciler is the store's Settled hook, under the homes whose files travel
// whole. It queues a hand-over of a finished item where this write finished
// it, and again where an item handed over before now sends something else. A
// finished item that was never handed over, and that this write did not
// finish, waits for Queue, so the writes that touch past items send none of
// them.
func Reconciler(whole WholeHomes) store.Settled {
	return func(ctx context.Context, tx *store.Tx, r store.ItemRecords, moved bool) error {
		if !Finished(r) {
			return nil
		}
		held, handed, err := tx.HandOver(ctx, r.Item.Key)
		if err != nil || (!handed && !moved) {
			return err
		}
		digest, err := Digest(r, setInForce(ctx, tx), whole)
		if err != nil || (handed && held.Digest == digest) {
			return err
		}
		_, err = tx.QueueHandOver(ctx, r.Item.Key, digest)
		return err
	}
}

// Past names the past items that Queue reads.
type Past string

const (
	// PastSettled is each finished item that was never handed over, such as
	// one that finished before the service held the stage.
	PastSettled Past = "settled"
	// PastChanged is each item handed over before whose hand-over now sends
	// something else, with no write since that touched it, such as after a
	// release that sends a new field, or a home that joins WholeHomes. The
	// Reconciler's hook runs only in a write that touches an item, so it
	// queues none of them.
	PastChanged Past = "changed"
)

// Queue queues a hand-over of up to limit of the past items that past names,
// in key order after the key after, from one page of keys, digesting each
// under whole. It answers the keys it queued, the last key it read, and
// whether no key is left past that one. A page to a call keeps a write that
// queues few items as short as one that queues many.
func Queue(ctx context.Context, tx *store.Tx, past Past, after string, limit int, whole WholeHomes) (queued []string, last string, done bool, err error) {
	const page = 200
	read := tx.NeverHandedOver
	if past == PastChanged {
		read = tx.HandedOver
	}
	keys, err := read(ctx, after, page)
	if err != nil {
		return nil, after, false, err
	}
	declared := setInForce(ctx, tx)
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
		digest, err := Digest(r, declared, whole)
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

// setInForce reads the set in force from src on its first call that reads
// one, and keeps it. A call whose read fails answers false.
func setInForce(ctx context.Context, src connectors.AppliedSource) SetInForce {
	var set *connectors.Set
	return func() (connectors.Set, bool) {
		if set == nil {
			read, err := connectors.AppliedSet(ctx, src)
			if err != nil {
				return connectors.Set{}, false
			}
			set = &read
		}
		return *set, true
	}
}
