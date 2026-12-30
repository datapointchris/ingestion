-- name: PutItem :exec
INSERT INTO items (
    key,
    media_type,
    zone,
    blob_sha256,
    parent_key,
    flow_id,
    parent_flow_id,
    title,
    url,
    source_ts,
    phase,
    created_ts,
    updated_ts
) VALUES (
    sqlc.arg(key),
    sqlc.arg(media_type),
    sqlc.arg(zone),
    sqlc.arg(blob_sha256),
    sqlc.arg(parent_key),
    sqlc.arg(flow_id),
    sqlc.arg(parent_flow_id),
    sqlc.arg(title),
    sqlc.arg(url),
    sqlc.arg(source_ts),
    sqlc.arg(phase),
    sqlc.arg(created_ts),
    sqlc.arg(updated_ts)
)
ON CONFLICT (key) DO UPDATE SET
    media_type = excluded.media_type,
    zone = excluded.zone,
    blob_sha256 = excluded.blob_sha256,
    parent_key = excluded.parent_key,
    title = excluded.title,
    url = excluded.url,
    source_ts = excluded.source_ts,
    phase = coalesce(excluded.phase, items.phase),
    updated_ts = excluded.updated_ts;

-- name: ItemByKey :one
SELECT * FROM items WHERE key = sqlc.arg(key);

-- name: ItemsByKeys :many
SELECT * FROM items WHERE key = ANY(sqlc.arg(keys)::text[]) ORDER BY key;

-- name: ItemChildren :many
SELECT * FROM items WHERE parent_key = sqlc.arg(parent_key) ORDER BY length(key), key;

-- name: ItemsWithNoSourceTime :many
SELECT * FROM items
WHERE
    key > sqlc.arg(after)
    AND source_ts IS NULL
    AND blob_sha256 IS NOT NULL
    AND media_type = ANY(sqlc.arg(media_types)::text[])
ORDER BY key
LIMIT sqlc.arg(row_limit)::bigint;

-- ItemsPage reads a page newest first. A page with no cursor names neither
-- created nor after_key. by_phase keeps only the rows whose phase is in
-- giving_phases, or is none of known_phases, or is NULL.
-- name: ItemsPage :many
SELECT * FROM items
WHERE
    (
        sqlc.narg(created)::text IS NULL
        OR created_ts < sqlc.narg(created)::text
        OR (created_ts = sqlc.narg(created)::text AND key < sqlc.arg(after_key)::text)
    )
    AND (sqlc.arg(chapters)::boolean OR NOT (media_type = sqlc.arg(chapter_media_type)::text AND parent_key IS NOT NULL))
    AND (
        NOT sqlc.arg(by_phase)::boolean
        OR phase IS NULL
        OR NOT (phase = ANY(sqlc.arg(known_phases)::text[]))
        OR phase = ANY(sqlc.arg(giving_phases)::text[])
    )
ORDER BY created_ts DESC, key DESC
LIMIT sqlc.arg(row_limit)::bigint;

-- name: ItemKeysAfter :many
SELECT key FROM items WHERE key > sqlc.arg(after) ORDER BY key LIMIT sqlc.arg(row_limit)::bigint;

-- name: SetItemPhase :exec
UPDATE items SET phase = sqlc.arg(phase), updated_ts = sqlc.arg(updated_ts) WHERE key = sqlc.arg(key);

-- UnplacedScannedKeys is each item with a done scan whose newest side
-- decision is a review or a drop, or that holds none.
-- name: UnplacedScannedKeys :many
SELECT i.key FROM items AS i
WHERE
    EXISTS (SELECT 1 FROM outputs AS o WHERE o.item_key = i.key AND o.stage = 'scan' AND o.state = 'done')
    AND coalesce((
        SELECT d.verdict FROM decisions AS d WHERE d.item_key = i.key AND d.gate = 'side'
        ORDER BY d.sequence DESC LIMIT 1
    ), 'review') IN ('review', 'drop')
ORDER BY i.key;

-- ReplayItems is every item, oldest first, that connector sighted and key
-- names, each where it is set.
-- name: ReplayItems :many
SELECT * FROM items
WHERE
    (
        sqlc.narg(connector)::text IS NULL
        OR key IN (SELECT s.item_key FROM sightings AS s WHERE s.connector = sqlc.narg(connector)::text)
    )
    AND (sqlc.narg(key)::text IS NULL OR key = sqlc.narg(key)::text)
ORDER BY created_ts, key;

-- name: ItemsByKeysOldestFirst :many
SELECT * FROM items WHERE key = ANY(sqlc.arg(keys)::text[]) ORDER BY created_ts, key;
