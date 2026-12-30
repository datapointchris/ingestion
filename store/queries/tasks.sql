-- name: PutTask :exec
INSERT INTO tasks (
    id,
    item_key,
    connector,
    destination,
    model,
    sighting_connector,
    proposal_id,
    source,
    stage,
    capability,
    state,
    held_by,
    lease_holder,
    lease_token,
    lease_expires_ts,
    attempts,
    lapses,
    waiting_since_ts,
    not_before_ts,
    error,
    declined_by,
    created_ts,
    updated_ts
) VALUES (
    sqlc.arg(id),
    sqlc.arg(item_key),
    sqlc.arg(connector),
    sqlc.arg(destination),
    sqlc.arg(model),
    sqlc.arg(sighting_connector),
    sqlc.arg(proposal_id),
    sqlc.arg(source),
    sqlc.arg(stage),
    sqlc.arg(capability),
    sqlc.arg(state),
    sqlc.arg(held_by),
    sqlc.arg(lease_holder),
    sqlc.arg(lease_token),
    sqlc.arg(lease_expires_ts),
    sqlc.arg(attempts),
    sqlc.arg(lapses),
    sqlc.arg(waiting_since_ts),
    sqlc.arg(not_before_ts),
    sqlc.arg(error),
    sqlc.arg(declined_by),
    sqlc.arg(created_ts),
    sqlc.arg(updated_ts)
)
ON CONFLICT (id) DO UPDATE SET
    item_key = excluded.item_key,
    connector = excluded.connector,
    destination = excluded.destination,
    model = excluded.model,
    sighting_connector = excluded.sighting_connector,
    proposal_id = excluded.proposal_id,
    source = excluded.source,
    stage = excluded.stage,
    capability = excluded.capability,
    state = excluded.state,
    held_by = excluded.held_by,
    lease_holder = excluded.lease_holder,
    lease_token = excluded.lease_token,
    lease_expires_ts = excluded.lease_expires_ts,
    attempts = excluded.attempts,
    lapses = excluded.lapses,
    waiting_since_ts = excluded.waiting_since_ts,
    not_before_ts = excluded.not_before_ts,
    error = excluded.error,
    declined_by = excluded.declined_by,
    updated_ts = excluded.updated_ts;

-- name: TasksOfItems :many
SELECT * FROM tasks WHERE item_key = ANY(sqlc.arg(keys)::text[]) ORDER BY created_ts, stored_order;

-- name: HeldTasksByConnector :many
SELECT held_by::text AS held_by, count(*) AS tasks FROM tasks
WHERE held_by IS NOT NULL AND state = 'queued'
GROUP BY held_by;

-- name: OpenTasksTo :many
SELECT * FROM tasks
WHERE
    item_key = sqlc.arg(item_key)
    AND stage = sqlc.arg(stage)
    AND destination = sqlc.arg(destination)
    AND state IN ('queued', 'leased')
ORDER BY stored_order;

-- name: QueuedTasksNotTo :many
SELECT * FROM tasks
WHERE
    item_key = sqlc.arg(item_key)
    AND stage = sqlc.arg(stage)
    AND state = 'queued'
    AND destination <> sqlc.arg(destination)
ORDER BY stored_order;

-- name: EndTask :exec
UPDATE tasks SET state = 'done', error = sqlc.arg(error), updated_ts = sqlc.arg(updated_ts) WHERE id = sqlc.arg(id);

-- name: TaskInState :one
SELECT * FROM tasks
WHERE item_key = sqlc.arg(item_key) AND stage = sqlc.arg(stage) AND state = sqlc.arg(state)
ORDER BY stored_order
LIMIT 1;

-- name: OpenTaskAt :one
SELECT * FROM tasks
WHERE stage = sqlc.arg(stage) AND state IN ('queued', 'leased')
ORDER BY created_ts, stored_order
LIMIT 1;

-- name: TaskOf :one
SELECT * FROM tasks WHERE id = sqlc.arg(id);

-- name: OpenItemTask :one
SELECT * FROM tasks
WHERE item_key = sqlc.arg(item_key) AND stage = sqlc.arg(stage) AND state IN ('queued', 'leased')
ORDER BY created_ts, stored_order
LIMIT 1;

-- name: NewestItemTask :one
SELECT * FROM tasks
WHERE item_key = sqlc.arg(item_key) AND stage = sqlc.arg(stage)
ORDER BY created_ts DESC, stored_order DESC
LIMIT 1;

-- name: ItemHeldTask :one
SELECT EXISTS (SELECT 1 FROM tasks WHERE item_key = sqlc.arg(item_key) AND stage = sqlc.arg(stage))::boolean AS held;

-- name: OpenSourceTask :one
SELECT * FROM tasks
WHERE source = sqlc.arg(source) AND stage = sqlc.arg(stage) AND state IN ('queued', 'leased')
ORDER BY created_ts, stored_order
LIMIT 1;

-- name: NewestSourceTask :one
SELECT * FROM tasks
WHERE source = sqlc.arg(source) AND stage = sqlc.arg(stage)
ORDER BY created_ts DESC, stored_order DESC
LIMIT 1;

-- name: OpenConnectorTask :one
SELECT * FROM tasks
WHERE connector = sqlc.arg(connector) AND stage = sqlc.arg(stage) AND state IN ('queued', 'leased')
ORDER BY created_ts, stored_order
LIMIT 1;

-- name: DeleteOutstanding :one
SELECT EXISTS (
    SELECT 1 FROM tasks
    WHERE
        item_key = sqlc.arg(item_key)
        AND stage = sqlc.arg(stage)
        AND sighting_connector = sqlc.arg(sighting_connector)
        AND state IN ('queued', 'leased', 'failed')
)::boolean AS outstanding;

-- name: HoldConnectorTasks :exec
UPDATE tasks SET held_by = sqlc.arg(connector)::text, updated_ts = sqlc.arg(updated_ts)
WHERE
    state = 'queued'
    AND held_by IS NULL
    AND (
        connector = sqlc.arg(connector)::text
        OR item_key IN (SELECT s.item_key FROM sightings AS s WHERE s.connector = sqlc.arg(connector)::text)
    );

-- name: CountHeldTasks :one
SELECT count(*) FROM tasks WHERE held_by = sqlc.arg(connector) AND state = 'queued';

-- ReleaseConnectorTasks moves each task that connector held to the first
-- held connector by name that holds it too, or to none: one that a person
-- holds and that polls it or sighted its item, or one whose first fill holds
-- its item at a model stage.
-- name: ReleaseConnectorTasks :many
UPDATE tasks SET
    updated_ts = sqlc.arg(updated_ts),
    held_by = CASE WHEN tasks.state = 'queued' THEN (
        SELECT c.connector FROM cursors AS c
        WHERE
            (
                c.held_ts IS NOT NULL
                AND (
                    c.connector = tasks.connector
                    OR EXISTS (SELECT 1 FROM sightings AS s WHERE s.connector = c.connector AND s.item_key = tasks.item_key)
                )
            )
            OR (
                c.first_fill = 'held'
                AND tasks.stage = ANY(sqlc.arg(model_stages)::text[])
                AND (c.first_fill_item_key IS NULL OR c.first_fill_item_key <> tasks.item_key)
                AND EXISTS (SELECT 1 FROM sightings AS s WHERE s.connector = c.connector AND s.item_key = tasks.item_key)
            )
        ORDER BY c.connector
        LIMIT 1
    ) END
WHERE tasks.held_by = sqlc.arg(connector)::text
RETURNING held_by, state;

-- ClaimableTaskIDs is the oldest tasks, at most max, that a worker holding
-- capabilities may lease: each queued past its backoff that no connector
-- holds, and each leased whose lease lapsed. A task's slot is its capability's
-- group in group_slots, else its capability, and each slot leases at most its
-- bound in bound_maxes, else max. A capability in after_capabilities waits
-- until it was created at or before its cutoff. A task that caller declined
-- is left out.
-- name: ClaimableTaskIDs :many
SELECT candidates.id FROM (
    SELECT
        eligible.id,
        eligible.created_ts,
        eligible.stored_order,
        eligible.slot,
        row_number() OVER (PARTITION BY eligible.slot ORDER BY eligible.created_ts, eligible.stored_order) AS place
    FROM (
        SELECT
            t.id,
            t.created_ts,
            t.stored_order,
            coalesce(
                (sqlc.arg(group_slots)::text[])[array_position(sqlc.arg(group_capabilities)::text[], t.capability)],
                t.capability
            ) AS slot
        FROM tasks AS t
        WHERE
            t.capability = ANY(sqlc.arg(capabilities)::text[])
            AND (
                (
                    t.state = 'queued'
                    AND t.held_by IS NULL
                    AND (t.not_before_ts IS NULL OR t.not_before_ts <= sqlc.arg(now)::text)
                )
                OR (t.state = 'leased' AND t.lease_expires_ts <= sqlc.arg(now)::text)
            )
            AND NOT coalesce(
                t.created_ts > (sqlc.arg(after_cutoffs)::text[])[array_position(sqlc.arg(after_capabilities)::text[], t.capability)],
                false
            )
            AND (sqlc.narg(caller)::text IS NULL OR NOT (t.declined_by::jsonb @> jsonb_build_array(sqlc.narg(caller)::text)))
    ) AS eligible
) AS candidates
WHERE
    candidates.place <= coalesce(
        (sqlc.arg(bound_maxes)::bigint[])[array_position(sqlc.arg(bound_slots)::text[], candidates.slot)],
        sqlc.arg(max)::bigint
    )
ORDER BY candidates.created_ts, candidates.stored_order
LIMIT sqlc.arg(max)::bigint;

-- name: HoldTaskBack :exec
UPDATE tasks SET
    state = 'queued', lease_holder = NULL, lease_expires_ts = NULL,
    not_before_ts = sqlc.arg(not_before_ts), updated_ts = sqlc.arg(updated_ts)
WHERE id = sqlc.arg(id);

-- name: FailTask :exec
UPDATE tasks SET state = 'failed', lapses = sqlc.arg(lapses), error = sqlc.arg(error), updated_ts = sqlc.arg(updated_ts)
WHERE id = sqlc.arg(id);

-- name: LeaseTask :exec
UPDATE tasks SET
    state = 'leased',
    lease_holder = sqlc.arg(lease_holder),
    lease_token = coalesce(lease_token, 0) + 1,
    lease_expires_ts = sqlc.arg(lease_expires_ts),
    attempts = attempts + 1,
    lapses = sqlc.arg(lapses),
    updated_ts = sqlc.arg(updated_ts)
WHERE id = sqlc.arg(id);

-- name: ExtendLease :exec
UPDATE tasks SET lease_expires_ts = sqlc.arg(lease_expires_ts), updated_ts = sqlc.arg(updated_ts) WHERE id = sqlc.arg(id);

-- name: EndLease :exec
UPDATE tasks SET
    state = sqlc.arg(state),
    error = sqlc.arg(error),
    not_before_ts = sqlc.arg(not_before_ts),
    held_by = sqlc.arg(held_by),
    lapses = 0,
    updated_ts = sqlc.arg(updated_ts)
WHERE id = sqlc.arg(id);

-- name: ReturnAttemptWaiting :exec
UPDATE tasks SET
    attempts = greatest(attempts - 1, 0),
    waiting_since_ts = coalesce(waiting_since_ts, sqlc.arg(since)::text)
WHERE id = sqlc.arg(id);

-- name: ReturnAttemptDeclined :exec
UPDATE tasks SET
    attempts = greatest(attempts - 1, 0),
    declined_by = (
        SELECT array_to_json(array_agg(declined.caller ORDER BY declined.caller))::text
        FROM (
            SELECT jsonb_array_elements_text(tasks.declined_by::jsonb) AS caller
            UNION
            SELECT sqlc.arg(caller)::text
        ) AS declined
    )
WHERE id = sqlc.arg(id);

-- name: WithdrawQueued :exec
UPDATE tasks SET state = 'done', error = sqlc.arg(error), updated_ts = sqlc.arg(updated_ts)
WHERE item_key = sqlc.arg(item_key) AND stage = sqlc.arg(stage) AND state = 'queued';

-- name: ClearDeclines :exec
UPDATE tasks SET declined_by = '[]', updated_ts = sqlc.arg(updated_ts) WHERE id = sqlc.arg(id);

-- name: RequeueTask :exec
UPDATE tasks SET
    state = 'queued', held_by = sqlc.arg(held_by), attempts = 0, lapses = 0, waiting_since_ts = NULL, error = NULL,
    not_before_ts = NULL, declined_by = '[]', updated_ts = sqlc.arg(updated_ts)
WHERE id = sqlc.arg(id);

-- name: TasksInStates :many
SELECT * FROM tasks
WHERE state = ANY(sqlc.arg(states)::text[])
ORDER BY updated_ts DESC, stored_order DESC
LIMIT sqlc.arg(row_limit)::bigint;

-- name: QueuedKeys :many
SELECT DISTINCT item_key::text AS item_key FROM tasks
WHERE item_key IS NOT NULL AND state = 'queued' AND stage = ANY(sqlc.arg(stages)::text[])
ORDER BY item_key;
