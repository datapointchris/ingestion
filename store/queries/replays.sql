-- name: InsertReplay :exec
INSERT INTO replays (
    id,
    stage,
    connector,
    item_key,
    placed_by,
    model,
    items,
    requested_by,
    requested_ts
) VALUES (
    sqlc.arg(id),
    sqlc.arg(stage),
    sqlc.arg(connector),
    sqlc.arg(item_key),
    sqlc.arg(placed_by),
    sqlc.arg(model),
    sqlc.arg(items),
    sqlc.arg(requested_by),
    sqlc.arg(requested_ts)
)
ON CONFLICT (id) DO NOTHING;

-- name: ReplayOf :one
SELECT * FROM replays WHERE id = sqlc.arg(id);
