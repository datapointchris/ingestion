-- name: PutOutputReplacement :exec
INSERT INTO output_replacements (
    item_key,
    stage,
    producer,
    producer_version,
    lens,
    lens_version,
    note_digest,
    input_producer,
    input_version,
    state,
    blob_sha256,
    dispatch_id,
    run_id,
    model,
    effort,
    answered_model,
    tokens,
    findings,
    rules_version,
    quality,
    fit,
    side_guess,
    side_confidence,
    hidden_characters_removed,
    spans,
    answer,
    error,
    created_ts,
    updated_ts
) VALUES (
    sqlc.arg(item_key),
    sqlc.arg(stage),
    sqlc.arg(producer),
    sqlc.arg(producer_version),
    sqlc.arg(lens),
    sqlc.arg(lens_version),
    sqlc.arg(note_digest),
    sqlc.arg(input_producer),
    sqlc.arg(input_version),
    sqlc.arg(state),
    sqlc.arg(blob_sha256),
    sqlc.arg(dispatch_id),
    sqlc.arg(run_id),
    sqlc.arg(model),
    sqlc.arg(effort),
    sqlc.arg(answered_model),
    sqlc.arg(tokens),
    sqlc.arg(findings),
    sqlc.arg(rules_version),
    sqlc.arg(quality),
    sqlc.arg(fit),
    sqlc.arg(side_guess),
    sqlc.arg(side_confidence),
    sqlc.arg(hidden_characters_removed),
    sqlc.arg(spans),
    sqlc.arg(answer),
    sqlc.arg(error),
    sqlc.arg(created_ts),
    sqlc.arg(updated_ts)
)
ON CONFLICT (item_key, stage, producer, producer_version) DO UPDATE SET
    lens = excluded.lens,
    lens_version = excluded.lens_version,
    note_digest = excluded.note_digest,
    input_producer = excluded.input_producer,
    input_version = excluded.input_version,
    state = excluded.state,
    blob_sha256 = excluded.blob_sha256,
    dispatch_id = excluded.dispatch_id,
    run_id = excluded.run_id,
    model = excluded.model,
    effort = excluded.effort,
    answered_model = excluded.answered_model,
    tokens = excluded.tokens,
    findings = excluded.findings,
    rules_version = excluded.rules_version,
    quality = excluded.quality,
    fit = excluded.fit,
    side_guess = excluded.side_guess,
    side_confidence = excluded.side_confidence,
    hidden_characters_removed = excluded.hidden_characters_removed,
    spans = excluded.spans,
    answer = excluded.answer,
    error = excluded.error,
    updated_ts = excluded.updated_ts;

-- name: ReplacementsOf :many
SELECT * FROM output_replacements
WHERE item_key = sqlc.arg(item_key) AND stage = sqlc.arg(stage)
ORDER BY created_ts, stored_order;

-- name: DeleteOutputReplacement :exec
DELETE FROM output_replacements
WHERE
    item_key = sqlc.arg(item_key)
    AND stage = sqlc.arg(stage)
    AND producer = sqlc.arg(producer)
    AND producer_version = sqlc.arg(producer_version);
