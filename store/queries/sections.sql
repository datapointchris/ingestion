-- name: InsertSection :exec
INSERT INTO sections (
    item_key,
    producer,
    producer_version,
    n,
    parent_n,
    level,
    kind,
    title,
    pdf_page_start,
    pdf_page_end,
    printed_page_start,
    printed_page_end,
    start_placed_by,
    child_key,
    created_ts
) VALUES (
    sqlc.arg(item_key),
    sqlc.arg(producer),
    sqlc.arg(producer_version),
    sqlc.arg(n),
    sqlc.arg(parent_n),
    sqlc.arg(level),
    sqlc.arg(kind),
    sqlc.arg(title),
    sqlc.arg(pdf_page_start),
    sqlc.arg(pdf_page_end),
    sqlc.arg(printed_page_start),
    sqlc.arg(printed_page_end),
    sqlc.arg(start_placed_by),
    sqlc.arg(child_key),
    sqlc.arg(created_ts)
)
ON CONFLICT (item_key, producer, producer_version, n) DO NOTHING;

-- name: SectionsOfItems :many
SELECT * FROM sections
WHERE item_key = ANY(sqlc.arg(keys)::text[])
ORDER BY created_ts, producer, producer_version, n;

-- name: CountSections :one
SELECT count(*) FROM sections
WHERE item_key = sqlc.arg(item_key) AND producer = sqlc.arg(producer) AND producer_version = sqlc.arg(producer_version);

-- name: ChapterSection :one
SELECT * FROM sections
WHERE child_key = sqlc.arg(child_key) AND kind = sqlc.arg(kind)
ORDER BY created_ts DESC, stored_order DESC
LIMIT 1;
