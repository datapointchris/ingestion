-- name: PutDelivery :exec
INSERT INTO deliveries (
    item_key,
    destination,
    destination_id,
    outcome,
    attempts,
    last_error,
    title,
    url,
    source_ts,
    path,
    book_destination_id,
    pdf_page_start,
    pdf_page_end,
    printed_page_start,
    printed_page_end,
    playlist,
    description,
    description_delivered_ts,
    description_written,
    text,
    context,
    updated_ts
) VALUES (
    sqlc.arg(item_key),
    sqlc.arg(destination),
    sqlc.arg(destination_id),
    sqlc.arg(outcome),
    sqlc.arg(attempts),
    sqlc.arg(last_error),
    sqlc.arg(title),
    sqlc.arg(url),
    sqlc.arg(source_ts),
    sqlc.arg(path),
    sqlc.arg(book_destination_id),
    sqlc.arg(pdf_page_start),
    sqlc.arg(pdf_page_end),
    sqlc.arg(printed_page_start),
    sqlc.arg(printed_page_end),
    sqlc.arg(playlist),
    sqlc.arg(description),
    sqlc.arg(description_delivered_ts),
    sqlc.arg(description_written),
    sqlc.arg(text),
    sqlc.arg(context),
    sqlc.arg(updated_ts)
)
ON CONFLICT (item_key, destination) DO UPDATE SET
    destination_id = excluded.destination_id,
    outcome = excluded.outcome,
    attempts = excluded.attempts,
    last_error = excluded.last_error,
    title = excluded.title,
    url = excluded.url,
    source_ts = excluded.source_ts,
    path = excluded.path,
    book_destination_id = excluded.book_destination_id,
    pdf_page_start = excluded.pdf_page_start,
    pdf_page_end = excluded.pdf_page_end,
    printed_page_start = excluded.printed_page_start,
    printed_page_end = excluded.printed_page_end,
    playlist = excluded.playlist,
    description = excluded.description,
    description_delivered_ts = excluded.description_delivered_ts,
    description_written = excluded.description_written,
    text = excluded.text,
    context = excluded.context,
    updated_ts = excluded.updated_ts;

-- name: DeliveriesOfItems :many
SELECT * FROM deliveries WHERE item_key = ANY(sqlc.arg(keys)::text[]) ORDER BY destination;

-- name: DeliveryOf :one
SELECT * FROM deliveries WHERE item_key = sqlc.arg(item_key) AND destination = sqlc.arg(destination);

-- UnsettledKeysReadAs is each item whose newest read decision has verdict and
-- that holds no settled delivery, a book's chapters in their order.
-- name: UnsettledKeysReadAs :many
SELECT i.key FROM items AS i
WHERE
    (
        SELECT d.verdict FROM decisions AS d
        WHERE d.item_key = i.key AND d.gate = sqlc.arg(gate)
        ORDER BY d.sequence DESC LIMIT 1
    ) = sqlc.arg(verdict)::text
    AND NOT EXISTS (SELECT 1 FROM deliveries AS x WHERE x.item_key = i.key AND x.outcome <> sqlc.arg(pending)::text)
ORDER BY coalesce(i.parent_key, i.key), length(i.key), i.key;

-- UndeliveredChapterKeys is each book's chapter that holds no delivery while
-- its book holds a settled one, each book's chapters in their order.
-- name: UndeliveredChapterKeys :many
SELECT c.key FROM items AS c
WHERE
    c.media_type = sqlc.arg(chapter_media_type)
    AND c.parent_key IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM deliveries AS x WHERE x.item_key = c.key)
    AND EXISTS (
        SELECT 1 FROM deliveries AS b
        WHERE b.item_key = c.parent_key AND b.outcome = ANY(sqlc.arg(settled)::text[])
    )
ORDER BY c.parent_key, length(c.key), c.key;
