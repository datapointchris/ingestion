-- name: HandOverOf :one
SELECT * FROM hand_overs WHERE item_key = sqlc.arg(item_key);

-- name: PutHandOver :exec
INSERT INTO hand_overs (item_key, revision, digest, queued_ts)
VALUES (sqlc.arg(item_key), sqlc.arg(revision), sqlc.arg(digest), sqlc.arg(queued_ts))
ON CONFLICT (item_key) DO UPDATE SET
    revision = excluded.revision,
    digest = excluded.digest,
    queued_ts = excluded.queued_ts;

-- NeverHandedOver is each item after after that no hand-over was queued for
-- and that may be finished: no book's chapter, and none in phase review or
-- split.
-- name: NeverHandedOver :many
SELECT i.key FROM items AS i
WHERE
    i.key > sqlc.arg(after)
    AND i.media_type <> sqlc.arg(chapter_media_type)
    AND NOT (coalesce(i.phase, '') = ANY(sqlc.arg(unfinished_phases)::text[]))
    AND NOT EXISTS (SELECT 1 FROM hand_overs AS h WHERE h.item_key = i.key)
ORDER BY i.key
LIMIT sqlc.arg(row_limit)::bigint;

-- name: HandedOver :many
SELECT item_key FROM hand_overs WHERE item_key > sqlc.arg(after) ORDER BY item_key LIMIT sqlc.arg(row_limit)::bigint;
