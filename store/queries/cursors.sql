-- name: PutCursor :exec
INSERT INTO cursors (
    connector,
    position,
    due_at,
    stale_at,
    last_run_ts,
    last_delivery_ts,
    last_error,
    last_error_ts,
    failures,
    first_fill,
    first_fill_item_key,
    held_ts,
    hold_decided_by,
    finished_ts,
    created_ts,
    updated_ts
) VALUES (
    sqlc.arg(connector),
    sqlc.arg(position),
    sqlc.arg(due_at),
    sqlc.arg(stale_at),
    sqlc.arg(last_run_ts),
    sqlc.arg(last_delivery_ts),
    sqlc.arg(last_error),
    sqlc.arg(last_error_ts),
    sqlc.arg(failures),
    sqlc.arg(first_fill),
    sqlc.arg(first_fill_item_key),
    sqlc.arg(held_ts),
    sqlc.arg(hold_decided_by),
    sqlc.arg(finished_ts),
    sqlc.arg(created_ts),
    sqlc.arg(updated_ts)
)
ON CONFLICT (connector) DO UPDATE SET
    position = excluded.position,
    due_at = excluded.due_at,
    stale_at = excluded.stale_at,
    last_run_ts = excluded.last_run_ts,
    last_delivery_ts = excluded.last_delivery_ts,
    last_error = excluded.last_error,
    last_error_ts = excluded.last_error_ts,
    failures = excluded.failures,
    first_fill = excluded.first_fill,
    first_fill_item_key = excluded.first_fill_item_key,
    held_ts = excluded.held_ts,
    hold_decided_by = excluded.hold_decided_by,
    finished_ts = excluded.finished_ts,
    updated_ts = excluded.updated_ts;

-- name: CursorOf :one
SELECT * FROM cursors WHERE connector = sqlc.arg(connector);

-- name: HeldCursors :many
SELECT * FROM cursors WHERE held_ts IS NOT NULL ORDER BY connector;

-- name: CursorsSighting :many
SELECT * FROM cursors
WHERE connector IN (SELECT s.connector FROM sightings AS s WHERE s.item_key = sqlc.arg(item_key))
ORDER BY connector;

-- name: HeldCursorOf :one
SELECT * FROM cursors WHERE held_ts IS NOT NULL AND connector = sqlc.arg(connector);

-- name: HeldCursorSighting :one
SELECT * FROM cursors
WHERE held_ts IS NOT NULL AND connector IN (SELECT s.connector FROM sightings AS s WHERE s.item_key = sqlc.arg(item_key))
ORDER BY connector
LIMIT 1;
