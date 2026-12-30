-- name: PutHome :exec
INSERT INTO homes (
    blob_sha256,
    root,
    path_sha256,
    path,
    modified_ts,
    found_ts,
    gone_ts
) VALUES (
    sqlc.arg(blob_sha256),
    sqlc.arg(root),
    sqlc.arg(path_sha256),
    sqlc.arg(path),
    sqlc.arg(modified_ts),
    sqlc.arg(found_ts),
    sqlc.arg(gone_ts)
)
ON CONFLICT (blob_sha256, root, path_sha256) DO UPDATE SET
    path = excluded.path,
    modified_ts = excluded.modified_ts,
    found_ts = excluded.found_ts,
    gone_ts = excluded.gone_ts;

-- name: HomeFoundAt :one
SELECT found_ts FROM homes
WHERE blob_sha256 = sqlc.arg(blob_sha256) AND root = sqlc.arg(root) AND path_sha256 = sqlc.arg(path_sha256);

-- name: LiveHomesAt :many
SELECT * FROM homes
WHERE root = sqlc.arg(root) AND path_sha256 = sqlc.arg(path_sha256) AND gone_ts IS NULL
ORDER BY stored_order;

-- name: LiveHomesOf :many
SELECT * FROM homes WHERE blob_sha256 = sqlc.arg(blob_sha256) AND gone_ts IS NULL ORDER BY found_ts, stored_order;

-- name: LiveHomesUnder :many
SELECT * FROM homes WHERE root = sqlc.arg(root) AND gone_ts IS NULL ORDER BY path, stored_order;

-- name: HomesOfBlobs :many
SELECT * FROM homes WHERE blob_sha256 = ANY(sqlc.arg(sums)::text[]) ORDER BY found_ts, stored_order;
