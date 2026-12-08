package route

import (
	"context"
	"strings"

	"github.com/datapointchris/ingestion/gatetrust"
	"github.com/datapointchris/ingestion/store"
)

// Rating is a person's score of an item from LowestScore, garbage, to
// HighestScore, great, and why in their own words, sent with a choice.
type Rating struct {
	Score  int
	Reason string
}

// The scores that a rating holds: 1 garbage, 2 weak, 3 okay, 4 good, 5 great.
const (
	LowestScore  = 1
	HighestScore = 5
)

// ScoreWords names each score, ScoreWords[score-1].
var ScoreWords = []string{"garbage", "weak", "okay", "good", "great"}

// Band is what a rating's score says of the item to every reader of it.
type Band int

// The bands of a score. Neutral neither agrees nor disagrees with any answer.
const (
	BandNeutral Band = iota
	BandLow
	BandKept
)

// BandOf is the band of score: low for 1 and 2, kept for 4 and 5, and neutral
// for 3.
func BandOf(score int) Band {
	switch {
	case score <= 2:
		return BandLow
	case score >= 4:
		return BandKept
	}
	return BandNeutral
}

// MarkOf is the mark that a rating's score teaches the quality gate:
// low-quality for BandLow, read for BandKept, and none for BandNeutral.
func MarkOf(score int) string {
	switch BandOf(score) {
	case BandLow:
		return gatetrust.MarkLowQuality
	case BandKept:
		return gatetrust.MarkRead
	}
	return ""
}

// rate appends the person's rating of the item under key, sent with choice,
// in the write that appends the choice's decisions. It then writes the mark
// that the score teaches, in place of the choice's own, unless the caller may
// not write marks.
func rate(ctx context.Context, tx *store.Tx, key string, r Rating, choice, decidedBy, clientID string, unmarked bool) error {
	rating := store.Rating{ItemKey: key, Score: r.Score, Source: store.RatedInReview, Choice: &choice, RatedBy: decidedBy}
	if clientID != "" {
		rating.ClientID = &clientID
	}
	if reason := strings.TrimSpace(r.Reason); reason != "" {
		rating.Reason = &reason
	}
	if _, err := tx.AddRating(ctx, rating); err != nil {
		return err
	}
	mark := MarkOf(r.Score)
	if mark == "" || unmarked {
		return nil
	}
	_, _, err := gatetrust.Mark(ctx, tx, key, gatetrust.Marking{Mark: mark, DecidedBy: decidedBy, ClientID: clientID})
	return err
}

// rateRepeat appends a rating sent with a choice that repeats the item's
// newest decisions, as when a person rates an item they already decided. The
// first choice already taught the gate its word, so the rating writes no mark.
func rateRepeat(ctx context.Context, tx *store.Tx, key string, r *Rating, choice, decidedBy, clientID string) error {
	if r == nil {
		return nil
	}
	return rate(ctx, tx, key, *r, choice, decidedBy, clientID, true)
}
