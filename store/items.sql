-- An item is one artifact under the key that itemkey derives. A sighting is
-- one connector's arrival of it. A blob is landed bytes under their SHA-256,
-- and a home names where a file already lives on disk. A blob's owner is a
-- record outside ingestion whose file the blob holds, so no item names it. A
-- sighting's fields
-- are values its connector read from the source's payload, such as a Reddit
-- save's subreddit, which a routing rule matches. A sighting's metrics hold
-- the source's counts by name, such as a video's views. No outsider wrote
-- them. title, url, external_key, fields and path are outsider-written. An
-- item's phase is what ItemRecords.Phase decides from its
-- records, which every write that touches the item settles. source_ts is when
-- the artifact was made at its source, such as a Reddit post's creation, and
-- null where the source gives no time. Landing writes it as a store stamp.
-- A sighting's last_seen_ts is the last arrival that changed it. Its
-- metrics_read_ts is when its counts were last taken from the source, by
-- that arrival or by a refresh of the metrics of an item in review. A
-- refresh writes the row without moving last_seen_ts, so written_ts stamps
-- every write, and is null on a row written before the store kept it. A
-- sighting's context is the moment that a person's capture was made in, a
-- JSON object that the capturing client sent and the push keeps whole, and
-- null where the arrival sent none. The person's own client wrote it.

CREATE TABLE IF NOT EXISTS items (
    key            TEXT PRIMARY KEY,
    media_type     TEXT NOT NULL,
    zone           TEXT NOT NULL CHECK (zone IN ('outside', 'owner')),
    blob_sha256    TEXT,
    parent_key     TEXT,
    flow_id        TEXT NOT NULL,
    parent_flow_id TEXT,
    title          TEXT,
    url            TEXT,
    source_ts      TEXT,
    phase          TEXT,
    created_ts     TEXT NOT NULL,
    updated_ts     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS items_by_stamp ON items (updated_ts);
CREATE INDEX IF NOT EXISTS items_by_parent ON items (parent_key);
CREATE INDEX IF NOT EXISTS items_by_blob ON items (blob_sha256);

CREATE TABLE IF NOT EXISTS sightings (
    item_key        TEXT NOT NULL REFERENCES items (key),
    connector       TEXT NOT NULL,
    tags            TEXT NOT NULL DEFAULT '[]',
    fields          TEXT NOT NULL DEFAULT '{}',
    metrics         TEXT NOT NULL DEFAULT '{}',
    zone            TEXT NOT NULL CHECK (zone IN ('outside', 'owner')),
    cursor_position TEXT,
    external_key    TEXT NOT NULL,
    first_seen_ts   TEXT NOT NULL,
    last_seen_ts    TEXT NOT NULL,
    written_ts      TEXT,
    metrics_read_ts TEXT,
    context         TEXT,
    PRIMARY KEY (item_key, connector)
);
DROP INDEX IF EXISTS sightings_by_stamp;
CREATE INDEX IF NOT EXISTS sightings_by_write_stamp ON sightings (coalesce(written_ts, last_seen_ts));

CREATE TABLE IF NOT EXISTS blobs (
    sha256     TEXT PRIMARY KEY,
    md5        TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    media_type TEXT NOT NULL,
    created_ts TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS blobs_by_stamp ON blobs (created_ts);

CREATE TABLE IF NOT EXISTS blob_owners (
    blob_sha256 TEXT NOT NULL,
    owner       TEXT NOT NULL,
    created_ts  TEXT NOT NULL,
    PRIMARY KEY (blob_sha256, owner)
);
CREATE INDEX IF NOT EXISTS blob_owners_by_stamp ON blob_owners (created_ts);

CREATE TABLE IF NOT EXISTS homes (
    blob_sha256 TEXT NOT NULL,
    root        TEXT NOT NULL,
    path_sha256 TEXT NOT NULL,
    path        TEXT NOT NULL,
    modified_ts TEXT,
    found_ts    TEXT NOT NULL,
    gone_ts     TEXT,
    PRIMARY KEY (blob_sha256, root, path_sha256)
);
CREATE INDEX IF NOT EXISTS homes_by_stamp ON homes (coalesce(gone_ts, found_ts));
