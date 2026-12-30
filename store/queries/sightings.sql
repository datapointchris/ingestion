-- name: PutSighting :exec
INSERT INTO sightings (
    item_key,
    connector,
    tags,
    fields,
    metrics,
    zone,
    cursor_position,
    external_key,
    first_seen_ts,
    last_seen_ts,
    written_ts,
    metrics_read_ts,
    context
) VALUES (
    sqlc.arg(item_key),
    sqlc.arg(connector),
    sqlc.arg(tags),
    sqlc.arg(fields),
    sqlc.arg(metrics),
    sqlc.arg(zone),
    sqlc.arg(cursor_position),
    sqlc.arg(external_key),
    sqlc.arg(first_seen_ts),
    sqlc.arg(last_seen_ts),
    sqlc.arg(written_ts),
    sqlc.arg(metrics_read_ts),
    sqlc.arg(context)
)
ON CONFLICT (item_key, connector) DO UPDATE SET
    tags = excluded.tags,
    fields = excluded.fields,
    metrics = excluded.metrics,
    zone = excluded.zone,
    cursor_position = excluded.cursor_position,
    external_key = excluded.external_key,
    last_seen_ts = excluded.last_seen_ts,
    written_ts = excluded.written_ts,
    metrics_read_ts = excluded.metrics_read_ts,
    context = excluded.context;

-- name: SightingOf :one
SELECT * FROM sightings WHERE item_key = sqlc.arg(item_key) AND connector = sqlc.arg(connector);

-- name: SightingsOfItems :many
SELECT * FROM sightings WHERE item_key = ANY(sqlc.arg(keys)::text[]) ORDER BY first_seen_ts, stored_order;

-- ReviewKeysSightedBy is each item in phase that one of connectors sighted,
-- leaving out each whose metrics such a sighting read at or after read_since,
-- where it is set.
-- name: ReviewKeysSightedBy :many
SELECT DISTINCT s.item_key FROM sightings AS s
INNER JOIN items AS i ON s.item_key = i.key
WHERE
    i.phase = sqlc.arg(phase)
    AND s.connector = ANY(sqlc.arg(connectors)::text[])
    AND (
        sqlc.narg(read_since)::text IS NULL
        OR NOT EXISTS (
            SELECT 1 FROM sightings AS r
            WHERE
                r.item_key = s.item_key
                AND r.connector = ANY(sqlc.arg(connectors)::text[])
                AND r.metrics_read_ts >= sqlc.narg(read_since)::text
        )
    )
ORDER BY s.item_key;

-- ConnectorCounts counts each item a connector sighted by the phase on its
-- row, which the outbox ships, so a reader of the records counts the same.
-- name: ConnectorCounts :many
SELECT
    s.connector,
    count(*) AS items,
    count(*) FILTER (WHERE i.phase = 'waiting') AS waiting,
    count(*) FILTER (WHERE i.phase = 'review') AS review,
    count(*) FILTER (WHERE i.phase = 'failed') AS failed,
    count(*) FILTER (WHERE EXISTS (
        SELECT 1 FROM tasks AS t WHERE t.item_key = s.item_key AND t.state = 'queued' AND t.held_by = s.connector
    )) AS held
FROM sightings AS s
INNER JOIN items AS i ON s.item_key = i.key
GROUP BY s.connector;

-- name: ConnectorSighted :one
SELECT EXISTS (SELECT 1 FROM sightings WHERE connector = sqlc.arg(connector))::boolean AS sighted;
