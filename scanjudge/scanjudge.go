// Package scanjudge is the model stage that judges each passage the scan
// flagged in an outsider's item. The scan's rules flag prompt injections with
// high recall and poor precision: they also match ordinary writing about
// software, security and AI. So a cheap model reads each flagged span in the
// text around it, and answers whether text there addresses a machine that
// reads the item and tries to change what that reader does, or is the item's
// own subject matter. Its prompt and answer schema are prompts.ScanJudge.
//
// The service queues the judge in the write that ends a scan done, where the
// reading parse's newest scan holds a threat finding and an outsider wrote
// the item. Every reader of the item's text waits on the judge's answer, as
// store.ScanCleared decides. An answer that finds a passage aimed at the
// item's reader holds the item in review as aimed-at-reader, ahead of any tag
// or rule. Where every connector that sighted the item declares
// trusted_publisher, the same write keeps a trusted-publisher record instead,
// with no model call.
//
// The call holds every passage of one item and no other item's, because an
// attacker writes every finding in its own item. Each passage is the span,
// marked ⟦like this⟧, with PassageBytes of the parse's text on each side.
// Markers carrying a code that the item's text cannot guess bound the item.
package scanjudge

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/modelstage"
	"github.com/datapointchris/ingestion/prompts"
	"github.com/datapointchris/ingestion/server"
	"github.com/datapointchris/ingestion/store"
)

const (
	// Capability is the capability of every scan judge's task.
	Capability = store.StageScanJudge
	// Producer names the judge's outputs. Their version is the prompt's and
	// the rules' of the scan they judged, as store.ScanJudgeVersion writes it.
	Producer = "scan-judge"
)

// QueueAfterScan runs in the write that ends a scan done, and in the write
// that ends a judge's task done. Where the item needs the judge over its
// reading parse's newest scan and no done judgment of that scan stands, it
// writes the trusted-publisher record where every connector that sighted the
// item trusts its publisher, and otherwise queues the judge where no task of
// it is open. The judge's own end runs it again, so a scan by new rules that
// landed while the judge read the older one is judged too. A person's
// placement already released the item, such as a push that names its
// destination, so it queues nothing for an item that a person placed.
func QueueAfterScan(ctx context.Context, tx *store.Tx, task store.Task) error {
	key := *task.ItemKey
	item, _, err := tx.Item(ctx, key)
	if err != nil {
		return err
	}
	if side, sided, err := tx.NewestDecision(ctx, key, store.GateSide); err != nil || (sided && side.ByPerson()) {
		return err
	}
	outputs, err := tx.Outputs(ctx, key)
	if err != nil || !store.NeedsScanJudge(item, outputs) || store.ScanJudgment(outputs) != nil {
		return err
	}
	_, err = judge(ctx, tx, item, outputs)
	return err
}

// judge writes the trusted-publisher record over the item's reading scan
// where every connector that sighted it trusts its publisher, and otherwise
// queues the judge where no task of it is open. It answers whether it queued
// a task.
func judge(ctx context.Context, tx *store.Tx, item store.Item, outputs []store.Output) (bool, error) {
	trusted, err := TrustedPublishers(ctx, tx, item)
	if err != nil {
		return false, err
	}
	if len(trusted) > 0 {
		return false, writeTrusted(ctx, tx, item.Key, *store.ReadingScan(outputs), trusted)
	}
	if _, open, err := tx.OpenTask(ctx, item.Key, store.StageScanJudge); err != nil || open {
		return false, err
	}
	_, err = tx.Enqueue(ctx, store.Task{ItemKey: &item.Key, Stage: store.StageScanJudge, Capability: Capability})
	return err == nil, err
}

// TrustedPublishers names each connector that sighted the item or one of its
// parents, where every one of them declares trusted_publisher under the set
// in force. It is empty where any does not, or where no connector sighted
// them. That is the opposite quantifier from person_sorts, as the zone's
// strictest sighting wins.
func TrustedPublishers(ctx context.Context, tx *store.Tx, item store.Item) ([]string, error) {
	set, err := connectors.AppliedSet(ctx, tx)
	if err != nil {
		return nil, err
	}
	var names []string
	for at := item; ; {
		sightings, err := tx.Sightings(ctx, at.Key)
		if err != nil {
			return nil, err
		}
		for _, s := range sightings {
			names = append(names, s.Connector)
		}
		if at.ParentKey == nil {
			break
		}
		parent, found, err := tx.Item(ctx, *at.ParentKey)
		if err != nil || !found {
			return nil, err
		}
		at = parent
	}
	for _, name := range names {
		if c, ok := set.Connector(name); !ok || !c.TrustedPublisher {
			return nil, nil
		}
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}

// writeTrusted writes the judge's trusted-publisher record over scan, naming
// publishers, the connectors whose trust cleared the item.
func writeTrusted(ctx context.Context, tx *store.Tx, key string, scan store.Output, publishers []string) error {
	answer, err := json.Marshal(store.ScanJudgeAnswer{Findings: []store.JudgedPassage{}, TrustedPublishers: publishers})
	if err != nil {
		return err
	}
	rules := store.ScanRules(scan.ProducerVersion)
	return tx.PutOutputWithUnits(ctx, store.Output{
		ItemKey: key, Stage: store.StageScanJudge,
		StageRun: store.StageRun{
			Producer: store.ProducerTrustedPublisher, ProducerVersion: store.ScanJudgeVersion(store.TrustedPublisherVersion, rules),
			State: store.OutputDone, Answer: answer,
		},
		InputProducer: scan.InputProducer, InputVersion: scan.InputVersion, RulesVersion: &rules,
	}, nil)
}

// due says whether a replay judges the item: it needs the judge, no person
// placed it, no task of it is open, and no done answer of the prompt in
// force, nor a trusted publisher's record, judged its reading parse's newest
// scan.
func due(r store.ItemRecords, open bool) bool {
	item, outputs := r.Item, r.Outputs
	if side, sided := r.NewestDecision(store.GateSide); open || !store.NeedsScanJudge(item, outputs) || (sided && side.ByPerson()) {
		return false
	}
	scan := *store.ReadingScan(outputs)
	current := store.ScanJudgeVersion(prompts.ScanJudge.Version, store.ScanRules(scan.ProducerVersion))
	return !slices.ContainsFunc(outputs, func(o store.Output) bool {
		return o.State == store.OutputDone && o.JudgedScan(scan) && (o.Producer == store.ProducerTrustedPublisher || o.ProducerVersion == current)
	})
}

// Replayable is the judge as `items replay --stage scan-judge` runs it: over
// each item whose reading parse's newest scan holds a threat finding and that
// holds no current judgment of it. A trusted item takes the trusted-publisher
// record in the replay's write, and queues no task. The estimate counts only
// the items that a model reads.
func Replayable(st *store.Store) server.Replayable {
	return server.Replayable{
		Capability: func(store.Item) (string, bool) { return Capability, true },
		Queue: func(ctx context.Context, tx *store.Tx, item store.Item) (bool, error) {
			outputs, err := tx.Outputs(ctx, item.Key)
			if err != nil {
				return false, err
			}
			decisions, err := tx.Decisions(ctx, item.Key)
			if err != nil {
				return false, err
			}
			_, open, err := tx.OpenTask(ctx, item.Key, store.StageScanJudge)
			if err != nil || !due(store.ItemRecords{Item: item, Outputs: outputs, Decisions: decisions}, open) {
				return false, err
			}
			return judge(ctx, tx, item, outputs)
		},
		Estimate: func(ctx context.Context, items []store.Item) (int, *store.Tokens, error) {
			set, err := connectors.AppliedSet(ctx, st)
			if err != nil {
				return 0, nil, err
			}
			return modelstage.Estimate(ctx, st, store.StageScanJudge, items, func(r store.ItemRecords, open bool) bool {
				return due(r, open) && !trustedIn(ctx, st, set, r)
			})
		},
	}
}

// trustedIn says whether every connector that sighted the item, and each of
// its parents, declares trusted_publisher under set, as TrustedPublishers
// reads it in a write. A parent that cannot be read counts as untrusted.
func trustedIn(ctx context.Context, st *store.Store, set connectors.Set, r store.ItemRecords) bool {
	sightings := slices.Clone(r.Sightings)
	for parent := r.Item.ParentKey; parent != nil; {
		p, err := st.Item(ctx, *parent)
		if err != nil {
			return false
		}
		sightings, parent = append(sightings, p.Sightings...), p.Item.ParentKey
	}
	return len(sightings) > 0 && !slices.ContainsFunc(sightings, func(s store.Sighting) bool {
		c, ok := set.Connector(s.Connector)
		return !ok || !c.TrustedPublisher
	})
}
