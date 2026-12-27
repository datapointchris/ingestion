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

// SortPart keeps sorted_parts in step with a person's side decision on the
// part under key, in the write that appends it. It replaces the part's row
// with label and the text of the part's reading parse, its units joined, or
// removes the row where label is nil, as a drop names no label. A part whose
// parse is gone takes no row.
func (t *Tx) SortPart(ctx context.Context, key string, label *string) error {
	if _, err := t.tx.ExecContext(ctx, `DELETE FROM sorted_parts WHERE item_key = ?`, key); err != nil {
		return fmt.Errorf("remove %s's sorted part: %w", key, err)
	}
	if label == nil {
		return nil
	}
	parse, err := t.Parse(ctx, key, ParsePick{})
	if errors.Is(err, ErrNoParse) {
		return nil
	} else if err != nil {
		return err
	}
	text, _ := JoinUnits(parse.Units)
	if _, err := t.tx.ExecContext(ctx, `INSERT INTO sorted_parts (item_key, label, text) VALUES (?, ?, ?)`, key, *label, text); err != nil {
		return fmt.Errorf("write %s's sorted part: %w", key, err)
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
