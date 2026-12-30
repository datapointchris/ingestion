-- name: InsertRating :exec
INSERT INTO ratings (
    item_key,
    sequence,
    score,
    reason,
    source,
    choice,
    rated_by,
    client_id,
    rated_ts
) VALUES (
    sqlc.arg(item_key),
    sqlc.arg(sequence),
    sqlc.arg(score),
    sqlc.arg(reason),
    sqlc.arg(source),
    sqlc.arg(choice),
    sqlc.arg(rated_by),
    sqlc.arg(client_id),
    sqlc.arg(rated_ts)
)
ON CONFLICT (item_key, sequence) DO NOTHING;

-- name: RatingsOfItems :many
SELECT * FROM ratings WHERE item_key = ANY(sqlc.arg(keys)::text[]) ORDER BY sequence;

-- name: LastRatingSequence :one
SELECT coalesce(max(sequence), 0)::bigint AS sequence FROM ratings WHERE item_key = sqlc.arg(item_key);
