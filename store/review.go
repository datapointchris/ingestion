package store

import (
	"context"
	"fmt"
	"sort"

	"github.com/datapointchris/ingestion/store/queries"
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
	defer rollback(ctx, tx)
	q := queries.New(tx)
	items, err := fromRows[Item](q.ItemsByKeys(ctx, keys))
	if err != nil {
		return nil, err
	}
	records, err := recordsOf(ctx, q, items)
	if err != nil {
		return nil, err
	}
	var parts []string
	for _, it := range items {
		if it.IsTopic() {
			parts = append(parts, it.Key)
		}
	}
	topics, err := topicsOfParts(ctx, q, parts)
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

// ReviewPlacedItems reads every labeled item, each one that a person placed
// after the gates sent it to review, with its records, oldest first.
func (s *Store) ReviewPlacedItems(ctx context.Context) ([]ItemRecords, error) {
	keys, err := s.q.ReviewPlacedKeys(ctx)
	if err != nil {
		return nil, fmt.Errorf("select the items a person placed from review: %w", err)
	}
	records, err := s.oldestFirst(ctx, keys)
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

// DraftedItems reads every item that holds a done note draft, with its
// records, oldest first.
func (s *Store) DraftedItems(ctx context.Context) ([]ItemRecords, error) {
	keys, err := s.q.DraftedKeys(ctx)
	if err != nil {
		return nil, fmt.Errorf("select the items holding a note draft: %w", err)
	}
	return s.oldestFirst(ctx, keys)
}

// oldestFirst reads the items under keys with their records, oldest first, in
// one snapshot.
func (s *Store) oldestFirst(ctx context.Context, keys []string) ([]ItemRecords, error) {
	if len(keys) == 0 {
		return []ItemRecords{}, nil
	}
	tx, err := s.snapshot(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(ctx, tx)
	q := queries.New(tx)
	items, err := fromRows[Item](q.ItemsByKeysOldestFirst(ctx, keys))
	if err != nil {
		return nil, err
	}
	return recordsOf(ctx, q, items)
}

// reviewCandidateKeys reads the key of each item that may wait in review.
func (s *Store) reviewCandidateKeys(ctx context.Context) ([]string, error) {
	keys, err := s.q.ReviewCandidateKeys(ctx, queries.ReviewCandidateKeysParams{
		Review: VerdictReview, Shelf: VerdictShelf, ChapterMediaType: MediaTypeChapter,
	})
	if err != nil {
		return nil, fmt.Errorf("select the items waiting in review: %w", err)
	}
	return keys, nil
}
