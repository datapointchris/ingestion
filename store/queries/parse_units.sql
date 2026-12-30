-- name: CountParseUnits :one
SELECT count(*) FROM parse_units
WHERE item_key = sqlc.arg(item_key) AND extractor = sqlc.arg(extractor) AND extractor_version = sqlc.arg(extractor_version);

-- A parse can hold tens of thousands of units, so they copy in. The write
-- counts the version's units first, so no row conflicts.
-- name: CopyParseUnits :copyfrom
INSERT INTO parse_units (item_key, extractor, extractor_version, n, label, text, created_ts)
VALUES (
    sqlc.arg(item_key), sqlc.arg(extractor), sqlc.arg(extractor_version), sqlc.arg(n),
    sqlc.arg(label), sqlc.arg(text), sqlc.arg(created_ts)
);

-- name: ParseUnitsOf :many
SELECT * FROM parse_units
WHERE item_key = sqlc.arg(item_key) AND extractor = sqlc.arg(extractor) AND extractor_version = sqlc.arg(extractor_version)
ORDER BY n;

-- name: UnitCounts :many
SELECT item_key, extractor, extractor_version, count(*) AS units FROM parse_units
WHERE item_key = ANY(sqlc.arg(keys)::text[])
GROUP BY item_key, extractor, extractor_version;

-- name: ParseUnitsAfter :many
SELECT n, label, text FROM parse_units
WHERE
    item_key = sqlc.arg(item_key)
    AND extractor = sqlc.arg(extractor)
    AND extractor_version = sqlc.arg(extractor_version)
    AND n > sqlc.arg(after)
ORDER BY n
LIMIT sqlc.arg(row_limit)::bigint;
