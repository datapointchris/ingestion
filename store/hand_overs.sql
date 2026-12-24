-- One row per item that a hand-over queued: the revision of the item that the
-- content library takes next, and the digest of what that revision sends, so a
-- write that changes nothing in it queues none. The store keeps it for itself,
-- as the outbox keeps its mark, so the outbox never ships it. Each hand-over's
-- task ships as a tasks row.
CREATE TABLE IF NOT EXISTS hand_overs (
    item_key  TEXT PRIMARY KEY REFERENCES items (key),
    revision  INTEGER NOT NULL CHECK (revision >= 1),
    digest    TEXT NOT NULL,
    queued_ts TEXT NOT NULL
);
