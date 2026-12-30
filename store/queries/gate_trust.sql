-- name: PutGateTrust :exec
INSERT INTO gate_trust (
    family,
    connector,
    prompt_version,
    model,
    effort,
    rung,
    run,
    straight_run,
    share,
    threshold,
    first_share,
    asks_promotion,
    promoted_by,
    promoted_client_id,
    promoted_ts,
    last_change,
    last_item_key,
    created_ts,
    updated_ts
) VALUES (
    sqlc.arg(family),
    sqlc.arg(connector),
    sqlc.arg(prompt_version),
    sqlc.arg(model),
    sqlc.arg(effort),
    sqlc.arg(rung),
    sqlc.arg(run),
    sqlc.arg(straight_run),
    sqlc.arg(share),
    sqlc.arg(threshold),
    sqlc.arg(first_share),
    sqlc.arg(asks_promotion),
    sqlc.arg(promoted_by),
    sqlc.arg(promoted_client_id),
    sqlc.arg(promoted_ts),
    sqlc.arg(last_change),
    sqlc.arg(last_item_key),
    sqlc.arg(created_ts),
    sqlc.arg(updated_ts)
)
ON CONFLICT (family) DO UPDATE SET
    connector = excluded.connector,
    prompt_version = excluded.prompt_version,
    model = excluded.model,
    effort = excluded.effort,
    rung = excluded.rung,
    run = excluded.run,
    straight_run = excluded.straight_run,
    share = excluded.share,
    threshold = excluded.threshold,
    first_share = excluded.first_share,
    asks_promotion = excluded.asks_promotion,
    promoted_by = excluded.promoted_by,
    promoted_client_id = excluded.promoted_client_id,
    promoted_ts = excluded.promoted_ts,
    last_change = excluded.last_change,
    last_item_key = excluded.last_item_key,
    updated_ts = excluded.updated_ts;

-- name: GateTrustOf :one
SELECT * FROM gate_trust WHERE family = sqlc.arg(family);

-- name: GateTrusts :many
SELECT * FROM gate_trust ORDER BY connector, prompt_version, model, effort;
