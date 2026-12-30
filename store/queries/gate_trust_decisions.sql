-- name: InsertGateTrustDecision :exec
INSERT INTO gate_trust_decisions (
    family,
    model,
    effort,
    sequence,
    item_key,
    kind,
    agreement,
    promoted,
    decided_by,
    client_id,
    gate_decided_by,
    decided_ts
) VALUES (
    sqlc.arg(family),
    sqlc.arg(model),
    sqlc.arg(effort),
    sqlc.arg(sequence),
    sqlc.arg(item_key),
    sqlc.arg(kind),
    sqlc.arg(agreement),
    sqlc.arg(promoted),
    sqlc.arg(decided_by),
    sqlc.arg(client_id),
    sqlc.arg(gate_decided_by),
    sqlc.arg(decided_ts)
)
ON CONFLICT (family, sequence) DO NOTHING;

-- name: LastGateTrustDecisionSequence :one
SELECT coalesce(max(sequence), 0)::bigint AS sequence FROM gate_trust_decisions WHERE family = sqlc.arg(family);

-- name: GateTrustDecisionsOf :many
SELECT * FROM gate_trust_decisions WHERE family = sqlc.arg(family) ORDER BY sequence;
