-- name: PutWorker :exec
INSERT INTO workers (
    id,
    capabilities,
    version,
    started_ts,
    heartbeat_ts
) VALUES (
    sqlc.arg(id),
    sqlc.arg(capabilities),
    sqlc.arg(version),
    sqlc.arg(started_ts),
    sqlc.arg(heartbeat_ts)
)
ON CONFLICT (id) DO UPDATE SET
    capabilities = excluded.capabilities,
    version = excluded.version,
    heartbeat_ts = excluded.heartbeat_ts;

-- name: WorkerOf :one
SELECT * FROM workers WHERE id = sqlc.arg(id);

-- name: WorkersSince :many
SELECT * FROM workers WHERE heartbeat_ts >= sqlc.arg(since) ORDER BY heartbeat_ts DESC;

-- name: CountWorkersBefore :one
SELECT count(*) FROM workers WHERE heartbeat_ts < sqlc.arg(since);

-- name: RecordHeartbeat :exec
UPDATE workers SET heartbeat_ts = sqlc.arg(heartbeat_ts) WHERE id = sqlc.arg(id);
