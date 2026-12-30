-- name: InsertDecision :exec
INSERT INTO decisions (
    item_key,
    gate,
    sequence,
    verdict,
    decided_by,
    confidence,
    cause,
    destination,
    note,
    lens,
    client_id,
    presented,
    decided_after_ms,
    playlist,
    liked_match,
    marks,
    sorted_label,
    guessed_label,
    decided_ts
) VALUES (
    sqlc.arg(item_key),
    sqlc.arg(gate),
    sqlc.arg(sequence),
    sqlc.arg(verdict),
    sqlc.arg(decided_by),
    sqlc.arg(confidence),
    sqlc.arg(cause),
    sqlc.arg(destination),
    sqlc.arg(note),
    sqlc.arg(lens),
    sqlc.arg(client_id),
    sqlc.arg(presented),
    sqlc.arg(decided_after_ms),
    sqlc.arg(playlist),
    sqlc.arg(liked_match),
    sqlc.arg(marks),
    sqlc.arg(sorted_label),
    sqlc.arg(guessed_label),
    sqlc.arg(decided_ts)
)
ON CONFLICT (item_key, gate, sequence) DO NOTHING;

-- name: NewestDecisionAt :one
SELECT * FROM decisions
WHERE item_key = sqlc.arg(item_key) AND gate = sqlc.arg(gate)
ORDER BY sequence DESC
LIMIT 1;

-- name: DecisionsOfItems :many
SELECT * FROM decisions WHERE item_key = ANY(sqlc.arg(keys)::text[]) ORDER BY gate, sequence;

-- name: LastDecisionSequence :one
SELECT coalesce(max(sequence), 0)::bigint AS sequence
FROM decisions
WHERE item_key = sqlc.arg(item_key) AND gate = sqlc.arg(gate);

-- ReviewCandidateKeys is every item that may wait on a person, as a superset
-- that WaitsOnPerson narrows: each one that a side or read decision sent to
-- review or a read put on the shelf, and each one that holds no side
-- decision. It leaves out a book's chapter.
-- name: ReviewCandidateKeys :many
SELECT d.item_key FROM decisions AS d
WHERE
    (
        (d.gate IN ('side', 'read') AND d.verdict = sqlc.arg(review)::text)
        OR (d.gate = 'read' AND d.verdict = sqlc.arg(shelf)::text)
    )
    AND d.item_key NOT IN (SELECT c.key FROM items AS c WHERE c.media_type = sqlc.arg(chapter_media_type)::text)
UNION
SELECT i.key FROM items AS i
WHERE
    i.media_type <> sqlc.arg(chapter_media_type)::text
    AND NOT EXISTS (SELECT 1 FROM decisions AS x WHERE x.item_key = i.key AND x.gate = 'side');

-- ReviewPlacedKeys is every item whose newest side decision a person made and
-- that holds a review, as a superset that ReviewPlacement narrows.
-- name: ReviewPlacedKeys :many
SELECT d.item_key FROM decisions AS d
WHERE
    d.gate = 'side'
    AND starts_with(d.decided_by, 'person:')
    AND d.sequence = (SELECT max(x.sequence) FROM decisions AS x WHERE x.item_key = d.item_key AND x.gate = 'side')
    AND EXISTS (SELECT 1 FROM decisions AS r WHERE r.item_key = d.item_key AND r.verdict = 'review');

-- name: LastRoutingRuleSequence :one
SELECT coalesce(max(sequence), 0)::bigint AS sequence FROM routing_rules WHERE name = sqlc.arg(name);

-- name: NewestDecisionBy :one
SELECT * FROM decisions
WHERE item_key = sqlc.arg(item_key) AND gate = sqlc.arg(gate) AND starts_with(decided_by, sqlc.arg(decided_by_prefix)::text)
ORDER BY sequence DESC
LIMIT 1;

-- name: SortedLabelKeys :many
SELECT DISTINCT item_key FROM decisions WHERE gate = 'side' AND sorted_label IS NOT NULL ORDER BY item_key;

-- GuessRecord counts how often the newest sorts' guesses named the label
-- that a person sorted under.
-- name: GuessRecord :one
SELECT count(*) AS sorts, count(*) FILTER (WHERE newest.matched) AS matched
FROM (
    SELECT coalesce(d.sorted_label = d.guessed_label, false) AS matched
    FROM decisions AS d
    WHERE
        d.gate = 'side'
        AND d.guessed_label IS NOT NULL
        AND d.sequence = (
            SELECT max(x.sequence) FROM decisions AS x
            WHERE x.item_key = d.item_key AND x.gate = 'side' AND x.guessed_label IS NOT NULL
        )
    ORDER BY d.decided_ts DESC, d.stored_order DESC
    LIMIT sqlc.arg(sorts)::bigint
) AS newest;
