-- name: PutPromptProposal :exec
INSERT INTO prompt_proposals (
    id,
    prompt,
    prompt_version,
    prompt_text,
    prompt_source,
    labeled_after,
    labeled_through,
    miss_count,
    misses,
    zone,
    producer,
    producer_version,
    state,
    dispatch_id,
    run_id,
    model,
    effort,
    answered_model,
    tokens,
    answer,
    error,
    created_ts,
    updated_ts
) VALUES (
    sqlc.arg(id),
    sqlc.arg(prompt),
    sqlc.arg(prompt_version),
    sqlc.arg(prompt_text),
    sqlc.arg(prompt_source),
    sqlc.arg(labeled_after),
    sqlc.arg(labeled_through),
    sqlc.arg(miss_count),
    sqlc.arg(misses),
    sqlc.arg(zone),
    sqlc.arg(producer),
    sqlc.arg(producer_version),
    sqlc.arg(state),
    sqlc.arg(dispatch_id),
    sqlc.arg(run_id),
    sqlc.arg(model),
    sqlc.arg(effort),
    sqlc.arg(answered_model),
    sqlc.arg(tokens),
    sqlc.arg(answer),
    sqlc.arg(error),
    sqlc.arg(created_ts),
    sqlc.arg(updated_ts)
)
ON CONFLICT (id) DO UPDATE SET
    prompt = excluded.prompt,
    prompt_version = excluded.prompt_version,
    prompt_text = excluded.prompt_text,
    prompt_source = excluded.prompt_source,
    labeled_after = excluded.labeled_after,
    labeled_through = excluded.labeled_through,
    miss_count = excluded.miss_count,
    misses = excluded.misses,
    zone = excluded.zone,
    producer = excluded.producer,
    producer_version = excluded.producer_version,
    state = excluded.state,
    dispatch_id = excluded.dispatch_id,
    run_id = excluded.run_id,
    model = excluded.model,
    effort = excluded.effort,
    answered_model = excluded.answered_model,
    tokens = excluded.tokens,
    answer = excluded.answer,
    error = excluded.error,
    updated_ts = excluded.updated_ts;

-- name: PromptProposalOf :one
SELECT * FROM prompt_proposals WHERE id = sqlc.arg(id);

-- name: PromptProposals :many
SELECT * FROM prompt_proposals ORDER BY labeled_through DESC, created_ts DESC;

-- name: NewestPromptProposalIn :one
SELECT * FROM prompt_proposals
WHERE sqlc.narg(state)::text IS NULL OR state = sqlc.narg(state)::text
ORDER BY labeled_through DESC, created_ts DESC
LIMIT 1;
