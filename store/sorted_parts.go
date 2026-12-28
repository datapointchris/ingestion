package store

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// SortedPart is one capture's part that a person sorted under a capture
// label, as the topics stage quotes it as an example: the label, and the
// opening of the part's text, SortedPartTextChars characters at most.
type SortedPart struct {
	Label string `json:"label"`
	Text  string `json:"text"`
}

// SortedPartTextChars bounds the text of each example that SortedPartsLike
// answers, so eight examples from hour-long takes still fit the prompt.
const SortedPartTextChars = 600

// SortPart derives the part under key's row of sorted_parts, replacing what
// the table held for it. A capture's part takes one row where the newest side
// decision that a person made on it names a sorted label: that label, and the
// text of the part's reading parse, its units joined. Any other item, a part
// whose newest such decision names no label, as a drop does, and a part whose
// parse is gone take none. route.decide runs it in the write that appends a
// person's side decision on a part, and rebuildSortedParts runs it over every
// item that such a decision names.
func (t *Tx) SortPart(ctx context.Context, key string) error {
	if _, err := t.tx.ExecContext(ctx, `DELETE FROM sorted_parts WHERE item_key = ?`, key); err != nil {
		return fmt.Errorf("remove %s's sorted part: %w", key, err)
	}
	item, ok, err := t.Item(ctx, key)
	if err != nil || !ok || !item.IsTopic() {
		return err
	}
	sort, ok, err := first[Decision](ctx, t.tx, table("decisions"),
		`item_key = ? AND gate = ? AND decided_by LIKE ? ORDER BY sequence DESC`, key, GateSide, personPrefix+"%")
	if err != nil || !ok || sort.SortedLabel == nil {
		return err
	}
	parse, err := t.Parse(ctx, key, ParsePick{})
	if errors.Is(err, ErrNoParse) {
		return nil
	} else if err != nil {
		return err
	}
	text, _ := JoinUnits(parse.Units)
	if _, err := t.tx.ExecContext(ctx, `INSERT INTO sorted_parts (item_key, label, text) VALUES (?, ?, ?)`, key, *sort.SortedLabel, text); err != nil {
		return fmt.Errorf("write %s's sorted part: %w", key, err)
	}
	return nil
}

// rebuildSortedParts fills sorted_parts whole, deriving the row of each item
// that a side decision sorted under a label.
func rebuildSortedParts(ctx context.Context, t *Tx) error {
	if _, err := t.tx.ExecContext(ctx, `DELETE FROM sorted_parts`); err != nil {
		return fmt.Errorf("empty sorted_parts: %w", err)
	}
	keys, err := t.ids(ctx, `SELECT DISTINCT item_key FROM decisions WHERE gate = ? AND sorted_label IS NOT NULL ORDER BY item_key`, GateSide)
	if err != nil {
		return fmt.Errorf("find each item sorted under a label: %w", err)
	}
	for _, key := range keys {
		if err := t.SortPart(ctx, key); err != nil {
			return err
		}
	}
	return nil
}

// SortedPartsLike reads at most limit sorted parts whose text holds any of
// terms in its text, the most like them first by bm25, on the read pool. Each
// term is quoted, so a term reads as a word and never as FTS5's syntax. No
// terms answer none.
func (s *Store) SortedPartsLike(ctx context.Context, terms []string, limit int) ([]SortedPart, error) {
	if len(terms) == 0 || limit <= 0 {
		return nil, nil
	}
	quoted := make([]string, len(terms))
	for i, term := range terms {
		quoted[i] = `"` + strings.ReplaceAll(term, `"`, `""`) + `"`
	}
	rows, err := s.read.QueryContext(ctx, `SELECT label, substr(text, 1, ?) FROM sorted_parts WHERE text MATCH ?
		ORDER BY bm25(sorted_parts) LIMIT ?`, SortedPartTextChars, strings.Join(quoted, " OR "), limit)
	if err != nil {
		return nil, fmt.Errorf("read the sorted parts like a capture: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []SortedPart
	for rows.Next() {
		var p SortedPart
		if err := rows.Scan(&p.Label, &p.Text); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// QueryTerms is at most n words of units' text that SortedPartsLike matches
// on: each word of three letters or more that is not a common one, the most
// often used first and then the first used, lowercased. A word is a run of
// letters and digits, as FTS5's unicode61 tokenizer splits text. It bounds the
// query, because an hour-long take runs to thousands of words.
func QueryTerms(units []Unit, n int) []string {
	counts, first := map[string]int{}, map[string]int{}
	at := 0
	for _, u := range units {
		for _, word := range strings.FieldsFunc(u.Text, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }) {
			word = strings.ToLower(word)
			if length := utf8.RuneCountInString(word); length < 3 || length > 40 || commonWords[word] {
				continue
			}
			if _, seen := first[word]; !seen {
				first[word] = at
				at++
			}
			counts[word]++
		}
	}
	words := slices.SortedFunc(maps.Keys(counts), func(a, z string) int { return cmp.Or(counts[z]-counts[a], first[a]-first[z]) })
	return words[:min(len(words), n)]
}

// commonWords are English words that say nothing of a part's subject, so
// QueryTerms leaves them out of a query.
var commonWords = map[string]bool{}

func init() {
	for _, w := range strings.Fields(`the and for are but not you all any can had her was one our out has him his how its may new now
		see two way who did get got let say she too use that this with have from they will would there their what about which when
		make like time just know take into year your good some could them than then look only come over think also back after work
		first well even want because these give most very much more such here where were been being does doing done going really
		thing things something anything nothing yeah okay right gonna wanna kind sort maybe should need still those each other`) {
		commonWords[w] = true
	}
}

// GuessRecord is how often the topics stage's guess named the label that a
// person then sorted a part under: Matched of the Sorts newest parts sorted,
// each counted once by its newest sort. A drop names no label, so a dropped
// part's guess never matched.
type GuessRecord struct {
	Matched int `json:"matched"`
	Sorts   int `json:"sorts"`
}

// GuessRecordSorts is how many of the newest sorted parts GuessRecord counts.
const GuessRecordSorts = 20

// GuessRecord reads how often the guess matched over the newest sorts parts
// sorted, on the read pool.
func (s *Store) GuessRecord(ctx context.Context, sorts int) (GuessRecord, error) {
	var r GuessRecord
	err := s.read.QueryRowContext(ctx, `SELECT count(*), coalesce(sum(matched), 0) FROM (
		SELECT coalesce(d.sorted_label = d.guessed_label, 0) AS matched FROM decisions d
		WHERE d.gate = 'side' AND d.guessed_label IS NOT NULL
			AND d.sequence = (SELECT max(x.sequence) FROM decisions x WHERE x.item_key = d.item_key AND x.gate = 'side' AND x.guessed_label IS NOT NULL)
		ORDER BY d.decided_ts DESC, d.rowid DESC LIMIT ?)`, sorts).Scan(&r.Sorts, &r.Matched)
	if err != nil {
		return r, fmt.Errorf("count the guesses that matched a sort: %w", err)
	}
	return r, nil
}
