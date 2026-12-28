package store

import (
	"context"
	"fmt"
	"sort"
	"strings"
)

// Why an item waits on a person where no side or read decision sent it to
// review, in the words of schemas/review-list.schema.json. Every other reason
// is the cause of the decision that sent the item to review. ReasonShelved is
// an item that a person put on the shelf and nobody opened or took off it,
// which waits on them again, because review offers no shelf.
const (
	ReasonNoParse       = "no-parse"
	ReasonQualityReview = "quality-review"
	ReasonShelved       = "shelved"
)

// Waiting is one item that waits on a person's placement.
type Waiting struct {
	ItemRecords
	// Reason is why it waits, in the words of schemas/review-list.schema.json.
	Reason string
	// Since is when it began to wait.
	Since string
	// Topic is the topic row of a capture's part, with its guess and its
	// mood, and nil for any other item.
	Topic *Topic
}

// WaitsOnPerson says why the item waits on a person's placement, and since
// when. It is the one answer that Phase, the review queue and each connector's
// count read. A chapter whose book waits in review waits too, on the book's
// placement. An item waits where its newest side decision sent it to review,
// under that decision's cause. It waits too where that decision placed it on a
// side and its newest read decision sent it to review, as a note's draft below
// its floor does, under the read decision's cause, and as shelved where that
// read put it on the shelf and nobody opened it or took it off. Where no side
// decision holds it, the item waits as no-parse where no parse is usable, and as
// quality-review where the quality gate's newest decision sent it there. It is
// false where the item waits on nobody.
func (r ItemRecords) WaitsOnPerson() (reason, since string, ok bool) {
	if side, sided := r.NewestDecision(GateSide); sided {
		if _, onASide := r.Side(); onASide {
			read, ok := r.NewestDecision(GateRead)
			switch {
			case ok && read.Verdict == VerdictReview:
				return read.Cause, read.DecidedTS, true
			case ok && read.Verdict == VerdictShelf && read.Cause != CauseShelfOpen && read.Cause != CauseShelfRemove:
				return ReasonShelved, read.DecidedTS, true
			}
		}
		return side.Cause, side.DecidedTS, side.Verdict == VerdictReview
	}
	if r.NoUsableParse() {
		since = r.Item.CreatedTS
		for _, t := range r.Tasks {
			if t.Stage == StageParse && t.State == TaskFailed && t.UpdatedTS > since {
				since = t.UpdatedTS
			}
		}
		return ReasonNoParse, since, true
	}
	if quality, decided := r.NewestDecision(GateQuality); decided && quality.Verdict == VerdictReview {
		return ReasonQualityReview, quality.DecidedTS, true
	}
	return "", "", false
}

// reviewCandidates selects every item that may wait on a person, as a superset
// that WaitsOnPerson narrows: each one that a side or read decision sent to
// review or a read put on the shelf, and each one that holds no side decision.
// It leaves out a book's chapter, as ReviewQueue's PlacedThroughParent check
// does, so the queue never loads a book's chapters.
const reviewCandidates = `
SELECT DISTINCT d.item_key FROM decisions d
WHERE ((d.gate IN ('side', 'read') AND d.verdict = '` + VerdictReview + `') OR (d.gate = 'read' AND d.verdict = '` + VerdictShelf + `'))
	AND d.item_key NOT IN (SELECT c.key FROM items c WHERE c.media_type = '` + MediaTypeChapter + `')
UNION
SELECT i.key FROM items i WHERE i.media_type != '` + MediaTypeChapter + `'
	AND NOT EXISTS (SELECT 1 FROM decisions x WHERE x.item_key = i.key AND x.gate = 'side')`

// ReviewQueue reads every item that waits on a person's placement, the
// longest waiting first.
func (s *Store) ReviewQueue(ctx context.Context) ([]Waiting, error) {
	keys, err := s.reviewCandidateKeys(ctx)
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return []Waiting{}, nil
	}
	tx, err := s.snapshot(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	items, err := readInto[Item](ctx, tx, table("items"), `key IN (?`+strings.Repeat(", ?", len(keys)-1)+`)`, keys...)
	if err != nil {
		return nil, err
	}
	records, err := recordsOf(ctx, tx, items)
	if err != nil {
		return nil, err
	}
	var parts []string
	for _, it := range items {
		if it.IsTopic() {
			parts = append(parts, it.Key)
		}
	}
	topics, err := topicsOfParts(ctx, tx, parts)
	if err != nil {
		return nil, err
	}
	out := make([]Waiting, 0, len(records))
	for _, r := range records {
		if r.Item.PlacedThroughParent() {
			continue
		}
		if reason, since, ok := r.WaitsOnPerson(); ok {
			w := Waiting{ItemRecords: r, Reason: reason, Since: since}
			if t, ok := topics[r.Item.Key]; ok {
				w.Topic = &t
			}
			out = append(out, w)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Since != out[j].Since {
			return out[i].Since < out[j].Since
		}
		return out[i].Item.Key < out[j].Item.Key
	})
	return out, nil
}

// reviewPlaced selects every item whose newest side decision a person made
// and that holds a review, as a superset that ReviewPlacement narrows.
const reviewPlaced = `
SELECT d.item_key FROM decisions d
WHERE d.gate = 'side' AND d.decided_by LIKE 'person:%'
	AND d.sequence = (SELECT max(x.sequence) FROM decisions x WHERE x.item_key = d.item_key AND x.gate = 'side')
	AND EXISTS (SELECT 1 FROM decisions r WHERE r.item_key = d.item_key AND r.verdict = 'review')`

// ReviewPlacedItems reads every labeled item, each one that a person placed
// after the gates sent it to review, with its records, oldest first.
func (s *Store) ReviewPlacedItems(ctx context.Context) ([]ItemRecords, error) {
	keys, err := s.selectKeys(ctx, reviewPlaced, "select the items a person placed from review")
	if err != nil || len(keys) == 0 {
		return []ItemRecords{}, err
	}
	tx, err := s.snapshot(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	items, err := readInto[Item](ctx, tx, table("items"), `key IN (?`+strings.Repeat(", ?", len(keys)-1)+`) ORDER BY created_ts, key`, keys...)
	if err != nil {
		return nil, err
	}
	records, err := recordsOf(ctx, tx, items)
	if err != nil {
		return nil, err
	}
	labeled := records[:0]
	for _, r := range records {
		if _, ok := r.ReviewPlacement(); ok {
			labeled = append(labeled, r)
		}
	}
	return labeled, nil
}

// drafted selects every item that holds a done note draft.
const drafted = `SELECT DISTINCT item_key FROM outputs WHERE stage = '` + StageNote + `' AND state = '` + OutputDone + `'`

// DraftedItems reads every item that holds a done note draft, with its
// records, oldest first.
func (s *Store) DraftedItems(ctx context.Context) ([]ItemRecords, error) {
	keys, err := s.selectKeys(ctx, drafted, "select the items holding a note draft")
	if err != nil || len(keys) == 0 {
		return []ItemRecords{}, err
	}
	tx, err := s.snapshot(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	items, err := readInto[Item](ctx, tx, table("items"), `key IN (?`+strings.Repeat(", ?", len(keys)-1)+`) ORDER BY created_ts, key`, keys...)
	if err != nil {
		return nil, err
	}
	return recordsOf(ctx, tx, items)
}

// reviewCandidateKeys reads the key of each item that may wait in review.
func (s *Store) reviewCandidateKeys(ctx context.Context) ([]any, error) {
	return s.selectKeys(ctx, reviewCandidates, "select the items waiting in review")
}

// selectKeys reads the item key in each row that query answers, and wraps an
// error in what.
func (s *Store) selectKeys(ctx context.Context, query, what string) ([]any, error) {
	rows, err := s.read.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	defer func() { _ = rows.Close() }()
	var keys []any
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, rows.Err()
}
