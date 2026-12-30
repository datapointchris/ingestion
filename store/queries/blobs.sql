-- name: InsertBlob :exec
INSERT INTO blobs (
    sha256,
    md5,
    size_bytes,
    media_type,
    created_ts
) VALUES (
    sqlc.arg(sha256),
    sqlc.arg(md5),
    sqlc.arg(size_bytes),
    sqlc.arg(media_type),
    sqlc.arg(created_ts)
)
ON CONFLICT (sha256) DO NOTHING;

-- name: BlobBySHA256 :one
SELECT * FROM blobs WHERE sha256 = sqlc.arg(sha256);

-- name: BlobsBySHA256s :many
SELECT * FROM blobs WHERE sha256 = ANY(sqlc.arg(sums)::text[]) ORDER BY sha256;

-- name: Blobs :many
SELECT * FROM blobs ORDER BY sha256;

-- UnnamedBlobs is each blob created before before that no item, owner, home
-- or output names.
-- name: UnnamedBlobs :many
SELECT unnamed.* FROM blobs AS unnamed
WHERE
    unnamed.created_ts < sqlc.arg(before)
    AND unnamed.sha256 IN (
        SELECT b.sha256 FROM blobs AS b
        EXCEPT SELECT i.blob_sha256 FROM items AS i WHERE i.blob_sha256 IS NOT NULL
        EXCEPT SELECT bo.blob_sha256 FROM blob_owners AS bo
        EXCEPT SELECT h.blob_sha256 FROM homes AS h
        EXCEPT SELECT o.blob_sha256 FROM outputs AS o WHERE o.blob_sha256 IS NOT NULL
        EXCEPT SELECT r.blob_sha256 FROM output_replacements AS r WHERE r.blob_sha256 IS NOT NULL
    )
ORDER BY unnamed.sha256;
