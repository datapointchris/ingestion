-- The write in flight: its lock, which every write holds to its commit, and
-- its stamp, which each logged table's guard reads.

-- name: HoldWriteLock :exec
SELECT pg_advisory_xact_lock(sqlc.arg(lock_key)::bigint);

-- name: WriteStamp :one
SELECT stamp FROM write_stamp WHERE id = 1;

-- name: SetWriteStamp :exec
INSERT INTO write_stamp (id, stamp) VALUES (1, sqlc.arg(stamp))
ON CONFLICT (id) DO UPDATE SET stamp = excluded.stamp;
