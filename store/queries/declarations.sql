-- name: PutDeclarations :exec
INSERT INTO declarations (
    commit,
    applied_ts,
    applied_by,
    connectors,
    routing_rules,
    destinations,
    marks
) VALUES (
    sqlc.arg(commit),
    sqlc.arg(applied_ts),
    sqlc.arg(applied_by),
    sqlc.arg(connectors),
    sqlc.arg(routing_rules),
    sqlc.arg(destinations),
    sqlc.arg(marks)
)
ON CONFLICT (commit) DO UPDATE SET
    applied_ts = excluded.applied_ts,
    applied_by = excluded.applied_by,
    connectors = excluded.connectors,
    routing_rules = excluded.routing_rules,
    destinations = excluded.destinations,
    marks = excluded.marks;

-- name: AppliedDeclarations :one
SELECT * FROM declarations ORDER BY applied_ts DESC LIMIT 1;

-- name: NewestSetDeclaring :one
SELECT * FROM declarations
WHERE EXISTS (
    SELECT 1 FROM jsonb_array_elements(declarations.connectors::jsonb) AS declared (connector)
    WHERE declared.connector ->> 'name' = sqlc.arg(connector)::text
)
ORDER BY applied_ts DESC
LIMIT 1;
