-- What Open reads of the store's schema to hold it to store.Tables.

-- name: HoldsMigrations :one
SELECT EXISTS (
    SELECT FROM pg_catalog.pg_tables
    WHERE schemaname = current_schema() AND tablename = 'goose_db_version'
) AS holds_migrations;

-- name: TablesInSchema :many
SELECT c.relname::text AS table_name
FROM pg_catalog.pg_class AS c
INNER JOIN pg_catalog.pg_namespace AS n ON c.relnamespace = n.oid
WHERE n.nspname = current_schema() AND c.relkind IN ('r', 'p') AND c.relname <> 'goose_db_version'
ORDER BY c.relname;

-- name: PrimaryKeys :many
SELECT
    tc.table_name::text AS table_name,
    kcu.column_name::text AS column_name
FROM information_schema.table_constraints AS tc
INNER JOIN information_schema.key_column_usage AS kcu
    ON tc.constraint_schema = kcu.constraint_schema AND tc.constraint_name = kcu.constraint_name
WHERE tc.table_schema = current_schema() AND tc.constraint_type = 'PRIMARY KEY'
ORDER BY tc.table_name, kcu.ordinal_position;

-- name: TableGuards :many
SELECT
    c.relname::text AS table_name,
    t.tgname::text AS trigger_name,
    regexp_replace(pg_catalog.pg_get_triggerdef(t.oid), '^CREATE TRIGGER \S+ (.*) ON \S+ (.*)$', '\1 \2')::text AS definition
FROM pg_catalog.pg_trigger AS t
INNER JOIN pg_catalog.pg_class AS c ON t.tgrelid = c.oid
INNER JOIN pg_catalog.pg_namespace AS n ON c.relnamespace = n.oid
WHERE n.nspname = current_schema() AND NOT t.tgisinternal
ORDER BY c.relname, t.tgname;

-- name: TableColumns :many
SELECT
    table_name::text AS table_name,
    column_name::text AS column_name
FROM information_schema.columns
WHERE table_schema = current_schema()
ORDER BY table_name, ordinal_position;
