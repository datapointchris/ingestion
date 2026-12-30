-- name: InsertMark :exec
INSERT INTO marks (
    item_key,
    sequence,
    mark,
    decided_by,
    client_id,
    gate_verdict,
    gate_decided_by,
    prompt_version,
    agreement,
    families,
    marked_ts
) VALUES (
    sqlc.arg(item_key),
    sqlc.arg(sequence),
    sqlc.arg(mark),
    sqlc.arg(decided_by),
    sqlc.arg(client_id),
    sqlc.arg(gate_verdict),
    sqlc.arg(gate_decided_by),
    sqlc.arg(prompt_version),
    sqlc.arg(agreement),
    sqlc.arg(families),
    sqlc.arg(marked_ts)
)
ON CONFLICT (item_key, sequence) DO NOTHING;

-- name: LastMarkSequence :one
SELECT coalesce(max(sequence), 0)::bigint AS sequence FROM marks WHERE item_key = sqlc.arg(item_key);

-- name: NewestMark :one
SELECT * FROM marks WHERE item_key = sqlc.arg(item_key) ORDER BY sequence DESC LIMIT 1;

-- name: MarksBetween :many
SELECT * FROM marks
WHERE marked_ts > sqlc.arg(after) AND marked_ts <= sqlc.arg(through)
ORDER BY marked_ts, item_key, sequence;
