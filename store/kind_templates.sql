-- A kind_templates row is one fleet kind that a model stage dispatches, as the model port last
-- answered its template: the inventory row it runs under, the definition its last segment names,
-- the template's path in the library, and the version that each answer of the kind carries while
-- the library holds that template. The worker's kinds-refresh task reads each kind. The write
-- that ends its lease writes a row only where its template changed, and stamps changed_ts.

CREATE TABLE IF NOT EXISTS kind_templates (
    kind           TEXT PRIMARY KEY,
    inventory_row  TEXT NOT NULL,
    definition     TEXT,
    source         TEXT NOT NULL,
    source_text    TEXT,
    prompt_version TEXT NOT NULL,
    relabel        TEXT,
    inputs         TEXT NOT NULL,
    sections       TEXT,
    read_commands  TEXT,
    library_commit TEXT NOT NULL,
    created_ts     TEXT NOT NULL,
    changed_ts     TEXT NOT NULL
);

-- A kind_reads row is the newest read of one kind's template, which every kinds-refresh that
-- read the kind stamps. A due check counts the kind's version as in force only while its read is
-- within store.KindTemplatesFreshFor. The store keeps it for itself, so the outbox never ships it.
CREATE TABLE IF NOT EXISTS kind_reads (
    kind    TEXT PRIMARY KEY,
    read_ts TEXT NOT NULL
);
