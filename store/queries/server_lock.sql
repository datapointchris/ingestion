-- The lock that keeps serve to one process: a session advisory lock that one
-- serve holds, on a connection of its own, for as long as it runs.

-- name: TryServerLock :one
SELECT pg_try_advisory_lock(sqlc.arg(lock_key)::bigint) AS held;

-- name: ServerLockHolder :one
SELECT
    a.pid,
    a.application_name::text AS application_name,
    a.backend_start::text AS backend_start
FROM pg_catalog.pg_locks AS l
INNER JOIN pg_catalog.pg_stat_activity AS a ON l.pid = a.pid
INNER JOIN pg_catalog.pg_database AS d ON l.database = d.oid
WHERE
    l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
    AND d.datname = current_database()
    AND l.classid::bigint = sqlc.arg(lock_key)::bigint >> 32
    AND l.objid::bigint = sqlc.arg(lock_key)::bigint & 4294967295;
