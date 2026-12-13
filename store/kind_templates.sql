-- A kind_templates row is one fleet kind that a model stage dispatches, as fleet's daemon last
-- answered its template: the inventory row it runs under, the definition its last segment names,
-- the template's path in the library, and the version that each answer of the kind carries while
-- the library holds that template. The worker's kinds-refresh task reads each kind, and the write
-- that ends its lease upserts each row it read and stamps read_ts. The due checks read a version
-- as in force only while the newest read_ts is within the hour.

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
    read_ts        TEXT NOT NULL
);
