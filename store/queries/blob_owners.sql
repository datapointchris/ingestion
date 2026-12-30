-- name: InsertBlobOwner :exec
INSERT INTO blob_owners (
    blob_sha256,
    owner,
    created_ts
) VALUES (
    sqlc.arg(blob_sha256),
    sqlc.arg(owner),
    sqlc.arg(created_ts)
)
ON CONFLICT (blob_sha256, owner) DO NOTHING;

-- name: BlobOwnersOf :many
SELECT * FROM blob_owners WHERE blob_sha256 = sqlc.arg(blob_sha256) ORDER BY created_ts, owner;
