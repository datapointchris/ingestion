-- Each gate decision is appended, and the newest at a gate decides. A row is
-- never updated, so the outbox ships each once. A model read's lens names how
-- the model reads the item. client_id names the client that sent a person's
-- decision, which for a service sending it on a person's behalf is the only
-- record of the service. presented is the review card as the person saw it
-- when they decided, as JSON, and decided_after_ms how long after the card
-- was drawn they decided. Both are null where no card preceded the decision.
-- playlist is the playlist that a person's watch adds the video to, and null
-- on every other decision. liked_match is the match that an archive's
-- channel like implies, as JSON in a routing rule's match shape: the
-- connector that sighted the item, the field that holds the channel's id, and
-- the id. It is null on every other decision. marks is the JSON list of
-- capture marks that the decision names, and null on a decision that names
-- none. An empty list clears the marks that the item's sightings carry.
-- sorted_label is the capture label that a person's side decision sorted the
-- owner's own words under: the label that a sort by label named, or on a
-- capture's part, the label of the destination that it places the part on.
-- It is null for a drop and on every other decision. guessed_label is the
-- label that the topics stage guessed for a part, on a person's side decision
-- on it, and null where the guess named none and on every other decision. A
-- sort is a decision whose guessed_label is set.

CREATE TABLE IF NOT EXISTS decisions (
    item_key         TEXT NOT NULL REFERENCES items (key),
    gate             TEXT NOT NULL CHECK (gate IN ('quality', 'side', 'read')),
    sequence         INTEGER NOT NULL,
    verdict          TEXT NOT NULL,
    decided_by       TEXT NOT NULL,
    confidence       REAL,
    cause            TEXT NOT NULL,
    destination      TEXT,
    note             TEXT,
    lens             TEXT,
    client_id        TEXT,
    presented        TEXT,
    decided_after_ms INTEGER,
    playlist         TEXT,
    liked_match      TEXT,
    marks            TEXT,
    sorted_label     TEXT,
    guessed_label    TEXT,
    decided_ts       TEXT NOT NULL,
    PRIMARY KEY (item_key, gate, sequence)
);
CREATE INDEX IF NOT EXISTS decisions_by_stamp ON decisions (decided_ts);
CREATE INDEX IF NOT EXISTS decisions_sorts ON decisions (decided_ts) WHERE guessed_label IS NOT NULL;
