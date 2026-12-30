-- name: InsertTopic :exec
INSERT INTO topics (
    item_key,
    n,
    child_key,
    first_unit,
    last_unit,
    title,
    idea,
    guessed_label,
    guess_confidence,
    valence,
    arousal,
    producer,
    producer_version,
    input_producer,
    input_version,
    created_ts
) VALUES (
    sqlc.arg(item_key),
    sqlc.arg(n),
    sqlc.arg(child_key),
    sqlc.arg(first_unit),
    sqlc.arg(last_unit),
    sqlc.arg(title),
    sqlc.arg(idea),
    sqlc.arg(guessed_label),
    sqlc.arg(guess_confidence),
    sqlc.arg(valence),
    sqlc.arg(arousal),
    sqlc.arg(producer),
    sqlc.arg(producer_version),
    sqlc.arg(input_producer),
    sqlc.arg(input_version),
    sqlc.arg(created_ts)
)
ON CONFLICT (item_key, n) DO NOTHING;

-- name: CountTopics :one
SELECT count(*) FROM topics WHERE item_key = sqlc.arg(item_key);

-- name: TopicsOf :many
SELECT * FROM topics WHERE item_key = sqlc.arg(item_key) ORDER BY n;

-- name: TopicsOfParts :many
SELECT * FROM topics WHERE child_key = ANY(sqlc.arg(keys)::text[]) ORDER BY child_key;

-- name: TopicOfPart :one
SELECT * FROM topics WHERE child_key = sqlc.arg(child_key);
