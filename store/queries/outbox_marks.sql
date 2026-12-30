-- A mark that a load copied from SQLite holds no through_stored_order, and
-- reads as 0, so the outbox ships each row at its stamp once more.
-- name: OutboxMarks :many
SELECT
    source_table,
    through_stamp,
    shipped,
    coalesce(through_stored_order, 0)::bigint AS through_stored_order
FROM outbox_marks
ORDER BY source_table;

-- name: KeepOutboxMark :exec
INSERT INTO outbox_marks (source_table, through_stamp, through_stored_order, shipped, moved_ts, service_version)
VALUES (
    sqlc.arg(source_table), sqlc.arg(through_stamp), sqlc.arg(through_stored_order), sqlc.arg(shipped),
    sqlc.arg(moved_ts), sqlc.arg(service_version)
)
ON CONFLICT (source_table) DO UPDATE SET
    through_stamp = excluded.through_stamp,
    through_stored_order = excluded.through_stored_order,
    shipped = excluded.shipped,
    moved_ts = excluded.moved_ts,
    service_version = excluded.service_version;
