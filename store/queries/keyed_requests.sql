-- name: InsertKeyedRequest :exec
INSERT INTO keyed_requests (
    caller,
    idempotency_key,
    route,
    connector,
    fingerprint,
    status,
    answer,
    created_ts
) VALUES (
    sqlc.arg(caller),
    sqlc.arg(idempotency_key),
    sqlc.arg(route),
    sqlc.arg(connector),
    sqlc.arg(fingerprint),
    sqlc.arg(status),
    sqlc.arg(answer),
    sqlc.arg(created_ts)
)
ON CONFLICT (caller, idempotency_key) DO NOTHING;

-- name: KeyedRequestOf :one
SELECT * FROM keyed_requests WHERE caller = sqlc.arg(caller) AND idempotency_key = sqlc.arg(idempotency_key);
