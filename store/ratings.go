package store

import (
	"context"
	"database/sql"
	"fmt"
)

// RatedInReview is a rating's source where a person rated the item with a
// choice on its review card.
const RatedInReview = "review"

// Rating is a person's score of an item, as ratings holds it.
type Rating struct {
	ItemKey  string `json:"item_key"`
	Sequence int    `json:"sequence"`
	// Score runs from 1, garbage, to 5, great.
	Score  int     `json:"score"`
	Reason *string `json:"reason"`
	Source string  `json:"source"`
	// Choice is the review choice that the person made with the rating.
	Choice   *string `json:"choice"`
	RatedBy  string  `json:"rated_by"`
	ClientID *string `json:"client_id"`
	RatedTS  string  `json:"rated_ts"`
}

// AddRating appends a rating of an item, numbered after the item's last, and
// answers it as written.
func (t *Tx) AddRating(ctx context.Context, r Rating) (Rating, error) {
	var last sql.NullInt64
	if err := t.tx.QueryRowContext(ctx, `SELECT max(sequence) FROM ratings WHERE item_key = ?`, r.ItemKey).Scan(&last); err != nil {
		return r, fmt.Errorf("number a rating of %s: %w", r.ItemKey, err)
	}
	r.Sequence = int(last.Int64) + 1
	r.RatedTS = t.stamp()
	return r, t.put(ctx, table("ratings"), r)
}

// NewestRating is the item's newest rating, its label, and false where
// nobody rated it.
func (r ItemRecords) NewestRating() (Rating, bool) {
	if len(r.Ratings) == 0 {
		return Rating{}, false
	}
	return r.Ratings[len(r.Ratings)-1], true
}
