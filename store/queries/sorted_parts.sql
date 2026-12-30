-- name: DeleteSortedPart :exec
DELETE FROM sorted_parts WHERE item_key = sqlc.arg(item_key);

-- name: DeleteSortedParts :exec
DELETE FROM sorted_parts;

-- name: InsertSortedPart :exec
INSERT INTO sorted_parts (item_key, label, text) VALUES (sqlc.arg(item_key), sqlc.arg(label), sqlc.arg(text));

-- SortedPartsMissing says whether sorted_parts holds no row while a decision
-- sorts a part under a label, as after a load of the store's rows.
-- name: SortedPartsMissing :one
SELECT (
    NOT EXISTS (SELECT 1 FROM sorted_parts)
    AND EXISTS (SELECT 1 FROM decisions WHERE gate = 'side' AND sorted_label IS NOT NULL)
)::boolean AS missing;

-- SortedPartsLike is at most row_limit sorted parts whose words match query, a
-- websearch_to_tsquery query, the most like it first, each text cut to chars
-- characters.
-- name: SortedPartsLike :many
SELECT label, left(text, sqlc.arg(chars)::integer)::text AS text
FROM sorted_parts
WHERE words @@ websearch_to_tsquery('english', sqlc.arg(query)::text)
ORDER BY ts_rank(words, websearch_to_tsquery('english', sqlc.arg(query)::text)) DESC, item_key
LIMIT sqlc.arg(row_limit)::bigint;
