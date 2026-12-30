-- name: PutKindTemplate :exec
INSERT INTO kind_templates (
    kind,
    inventory_row,
    definition,
    source,
    source_text,
    prompt_version,
    relabel,
    inputs,
    sections,
    read_commands,
    library_commit,
    created_ts,
    changed_ts
) VALUES (
    sqlc.arg(kind),
    sqlc.arg(inventory_row),
    sqlc.arg(definition),
    sqlc.arg(source),
    sqlc.arg(source_text),
    sqlc.arg(prompt_version),
    sqlc.arg(relabel),
    sqlc.arg(inputs),
    sqlc.arg(sections),
    sqlc.arg(read_commands),
    sqlc.arg(library_commit),
    sqlc.arg(created_ts),
    sqlc.arg(changed_ts)
)
ON CONFLICT (kind) DO UPDATE SET
    inventory_row = excluded.inventory_row,
    definition = excluded.definition,
    source = excluded.source,
    source_text = excluded.source_text,
    prompt_version = excluded.prompt_version,
    relabel = excluded.relabel,
    inputs = excluded.inputs,
    sections = excluded.sections,
    read_commands = excluded.read_commands,
    library_commit = excluded.library_commit,
    changed_ts = excluded.changed_ts;

-- name: KindTemplates :many
SELECT * FROM kind_templates ORDER BY kind;

-- name: KindReads :many
SELECT kind, read_ts FROM kind_reads ORDER BY kind;

-- name: PutKindRead :exec
INSERT INTO kind_reads (kind, read_ts) VALUES (sqlc.arg(kind), sqlc.arg(read_ts))
ON CONFLICT (kind) DO UPDATE SET read_ts = excluded.read_ts;
