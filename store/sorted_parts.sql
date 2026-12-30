-- One row per capture's part whose newest side decision a person made under a
-- capture label: the part's key, that label, and the text of its parse, its
-- units joined. The topics stage's claim reads the parts most like a new
-- capture's text, by bm25, as the examples that its guess learns from. The
-- table derives from decisions and parse_units, so the outbox never ships it.
-- The write that appends a person's side decision on a part replaces its row,
-- or removes it where the decision names no label, such as a drop. Open drops
-- the table and rebuilds it whole wherever its definition here changes. The porter
-- tokenizer matches a word's other forms, so watering matches water. FTS5
-- indexes the key and the label too, because sqlfluff's sqlite grammar parses
-- no UNINDEXED. So a query matches on the text column alone, and a word such
-- as fleet never matches a part by its label.

CREATE VIRTUAL TABLE IF NOT EXISTS sorted_parts USING fts5(
    item_key,
    label,
    text,
    tokenize = 'porter unicode61'
);
