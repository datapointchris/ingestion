-- A rating is a person's score of an item from 1 to 5, with a reason in the
-- person's own words, appended. 1 is garbage, 2 weak, 3 okay, 4 good and 5
-- great. source names where the person rated it, review for a choice on the
-- review card, and choice names that choice. The item's newest rating is its
-- label: 1 and 2 read as low quality, 4 and 5 as worth keeping, and 3 as
-- neither.

CREATE TABLE IF NOT EXISTS ratings (
    item_key  TEXT NOT NULL REFERENCES items (key),
    sequence  INTEGER NOT NULL,
    score     INTEGER NOT NULL CHECK (score BETWEEN 1 AND 5),
    reason    TEXT,
    source    TEXT NOT NULL,
    choice    TEXT,
    rated_by  TEXT NOT NULL,
    client_id TEXT,
    rated_ts  TEXT NOT NULL,
    PRIMARY KEY (item_key, sequence)
);
CREATE INDEX IF NOT EXISTS ratings_by_stamp ON ratings (rated_ts);
