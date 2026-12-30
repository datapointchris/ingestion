-- name: InsertRoutingRule :exec
INSERT INTO routing_rules (
    name,
    sequence,
    action,
    match_connector,
    match_tag,
    match_field,
    match_values,
    destination,
    review_share,
    retired,
    proposal,
    decided_by,
    client_id,
    decided_ts
) VALUES (
    sqlc.arg(name),
    sqlc.arg(sequence),
    sqlc.arg(action),
    sqlc.arg(match_connector),
    sqlc.arg(match_tag),
    sqlc.arg(match_field),
    sqlc.arg(match_values),
    sqlc.arg(destination),
    sqlc.arg(review_share),
    sqlc.arg(retired),
    sqlc.arg(proposal),
    sqlc.arg(decided_by),
    sqlc.arg(client_id),
    sqlc.arg(decided_ts)
)
ON CONFLICT (name, sequence) DO NOTHING;

-- name: NewestRoutingRule :one
SELECT * FROM routing_rules WHERE name = sqlc.arg(name) ORDER BY sequence DESC LIMIT 1;

-- NewestRoutingRules is the newest version of every rule by name, each
-- retired one included unless skip_retired asks for none.
-- name: NewestRoutingRules :many
SELECT r.* FROM routing_rules AS r
WHERE
    r.sequence = (SELECT max(x.sequence) FROM routing_rules AS x WHERE x.name = r.name)
    AND NOT (sqlc.arg(skip_retired)::boolean AND r.retired)
ORDER BY r.name;
