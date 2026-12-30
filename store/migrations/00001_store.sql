-- +goose Up

-- ingestion's store: every table that serve writes, the guards on each table
-- that the outbox ships, and the full-text index over sorted parts. sqlc reads
-- this directory as the schema, so it is the schema's one copy.
--
-- Each instant is text, RFC 3339 in UTC at a fixed width, as store.StampLayout
-- writes it, so the text sorts as it reads. Each JSON value is text, kept as
-- the writer encoded it. Each table that the outbox ships carries
-- stored_order, which numbers its rows in the order they were first written.
-- Every row of one write shares the write's stamp, so the outbox reads a table
-- past its mark by stamp, then stored_order.

-- The stamp of the write in flight. Update sets it as each transaction begins,
-- and each logged table's triggers refuse a row stamped otherwise, so a write
-- that forgets its stamp fails rather than hiding behind the outbox's mark.

CREATE TABLE write_stamp (
    id    BIGINT PRIMARY KEY CHECK (id = 1),
    stamp TEXT NOT NULL
);

-- An item is one artifact under the key that itemkey derives. A sighting is
-- one connector's arrival of it. A blob is landed bytes under their SHA-256,
-- and a home names where a file already lives on disk. A blob's owner is a
-- record outside ingestion whose file the blob holds, so no item names it. A
-- sighting's fields
-- are values its connector read from the source's payload, such as a Reddit
-- save's subreddit, which a routing rule matches. A sighting's metrics hold
-- the source's counts by name, such as a video's views. No outsider wrote
-- them. title, url, external_key, fields and path are outsider-written. An
-- item's phase is what ItemRecords.Phase decides from its
-- records, which every write that touches the item settles. source_ts is when
-- the artifact was made at its source, such as a Reddit post's creation, and
-- null where the source gives no time. Landing writes it as a store stamp.
-- A sighting's last_seen_ts is the last arrival that changed it. Its
-- metrics_read_ts is when its counts were last taken from the source, by
-- that arrival or by a refresh of the metrics of an item in review. A
-- refresh writes the row without moving last_seen_ts, so written_ts stamps
-- every write, and is null on a row written before the store kept it. A
-- sighting's context is the moment that a person's capture was made in, a
-- JSON object that the capturing client sent and the push keeps whole, and
-- null where the arrival sent none. The person's own client wrote it.

CREATE TABLE items (
    key            TEXT PRIMARY KEY,
    media_type     TEXT NOT NULL,
    zone           TEXT NOT NULL CHECK (zone IN ('outside', 'owner')),
    blob_sha256    TEXT,
    parent_key     TEXT,
    flow_id        TEXT NOT NULL,
    parent_flow_id TEXT,
    title          TEXT,
    url            TEXT,
    source_ts      TEXT,
    phase          TEXT,
    created_ts     TEXT NOT NULL,
    updated_ts     TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY
);
CREATE INDEX items_by_stamp ON items (updated_ts, stored_order);
CREATE INDEX items_by_parent ON items (parent_key);
CREATE INDEX items_by_blob ON items (blob_sha256);

CREATE TABLE sightings (
    item_key        TEXT NOT NULL REFERENCES items (key),
    connector       TEXT NOT NULL,
    tags            TEXT NOT NULL DEFAULT '[]',
    fields          TEXT NOT NULL DEFAULT '{}',
    metrics         TEXT NOT NULL DEFAULT '{}',
    zone            TEXT NOT NULL CHECK (zone IN ('outside', 'owner')),
    cursor_position TEXT,
    external_key    TEXT NOT NULL,
    first_seen_ts   TEXT NOT NULL,
    last_seen_ts    TEXT NOT NULL,
    written_ts      TEXT,
    metrics_read_ts TEXT,
    context         TEXT,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (item_key, connector)
);
CREATE INDEX sightings_by_write_stamp ON sightings (coalesce(written_ts, last_seen_ts), stored_order);

CREATE TABLE blobs (
    sha256     TEXT PRIMARY KEY,
    md5        TEXT NOT NULL,
    size_bytes BIGINT NOT NULL,
    media_type TEXT NOT NULL,
    created_ts TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY
);
CREATE INDEX blobs_by_stamp ON blobs (created_ts, stored_order);

CREATE TABLE blob_owners (
    blob_sha256 TEXT NOT NULL,
    owner       TEXT NOT NULL,
    created_ts  TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (blob_sha256, owner)
);
CREATE INDEX blob_owners_by_stamp ON blob_owners (created_ts, stored_order);

CREATE TABLE homes (
    blob_sha256 TEXT NOT NULL,
    root        TEXT NOT NULL,
    path_sha256 TEXT NOT NULL,
    path        TEXT NOT NULL,
    modified_ts TEXT,
    found_ts    TEXT NOT NULL,
    gone_ts     TEXT,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (blob_sha256, root, path_sha256)
);
CREATE INDEX homes_by_stamp ON homes (coalesce(gone_ts, found_ts), stored_order);

-- A cursor is one connector's position and when the scheduler next makes it
-- due. first_fill is none until an item reaches a model stage, held once one
-- has and every later item waits there, and released once a person lets the
-- rest through. held_ts is when a person held the connector, and
-- hold_decided_by who held it, both null while it is not held. A held
-- connector runs no poll or scan, and holds every queued task of its own and
-- of each item it sighted, until a person releases it. last_error and
-- last_error_ts hold the newest failed run, and failures counts the runs
-- that failed in a row. stale_at is the stale time
-- that connectors.StaleAt writes on each cursor put. finished_ts is when a
-- connector scheduled once ran a poll that ended done, after which it never
-- runs again. A cursor with no recorded creation reads as made at the Unix
-- epoch, so it comes due at once.
-- A declarations row is one applied set of connectors, routing rules,
-- destinations and capture marks, under the commit it was applied from.
-- Applying a commit again stamps it again, and the newest applied_ts is the
-- set in force.

CREATE TABLE cursors (
    connector           TEXT PRIMARY KEY,
    position            TEXT,
    due_at              TEXT NOT NULL,
    stale_at            TEXT,
    last_run_ts         TEXT,
    last_delivery_ts    TEXT,
    last_error          TEXT,
    last_error_ts       TEXT,
    failures            BIGINT NOT NULL DEFAULT 0,
    first_fill          TEXT NOT NULL CHECK (first_fill IN ('held', 'released', 'none')),
    first_fill_item_key TEXT,
    held_ts             TEXT,
    hold_decided_by     TEXT,
    finished_ts         TEXT,
    created_ts         TEXT NOT NULL DEFAULT '1970-01-01T00:00:00.000Z',
    updated_ts          TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY
);
CREATE INDEX cursors_by_stamp ON cursors (updated_ts, stored_order);

CREATE TABLE declarations (
    commit        TEXT PRIMARY KEY,
    applied_ts    TEXT NOT NULL,
    applied_by    TEXT NOT NULL,
    connectors    TEXT NOT NULL DEFAULT '[]',
    routing_rules TEXT NOT NULL DEFAULT '[]',
    destinations  TEXT NOT NULL DEFAULT '[]',
    marks         TEXT NOT NULL DEFAULT '[]',
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY
);
CREATE INDEX declarations_by_stamp ON declarations (applied_ts, stored_order);

-- Each gate decision is appended, and the newest at a gate decides. A row is
-- never updated, so the outbox ships each once. A model read's lens names how
-- the model reads the item. client_id names the client that sent a person's
-- decision, which for a service sending it on a person's behalf is the only
-- record of the service. presented is the review card as the person saw it
-- when they decided, as JSON, and decided_after_ms how long after the card
-- was drawn they decided. Both are null where no card preceded the decision.
-- playlist is the playlist that a person's watch adds the video to, and null
-- on every other decision. liked_match is the match that an archive's
-- channel like implies, as JSON in a routing rule's match shape: the
-- connector that sighted the item, the field that holds the channel's id, and
-- the id. It is null on every other decision. marks is the JSON list of
-- capture marks that the decision names, and null on a decision that names
-- none. An empty list clears the marks that the item's sightings carry.
-- sorted_label is the capture label that a person's side decision sorted the
-- owner's own words under: the label that a sort by label named, or on a
-- capture's part, the label of the destination that it places the part on.
-- It is null for a drop and on every other decision. guessed_label is the
-- label that the topics stage guessed for a part, on a person's side decision
-- on it, and null where the guess named none and on every other decision. A
-- sort is a decision whose guessed_label is set.

CREATE TABLE decisions (
    item_key         TEXT NOT NULL REFERENCES items (key),
    gate             TEXT NOT NULL CHECK (gate IN ('quality', 'side', 'read')),
    sequence         BIGINT NOT NULL,
    verdict          TEXT NOT NULL,
    decided_by       TEXT NOT NULL,
    confidence       DOUBLE PRECISION,
    cause            TEXT NOT NULL,
    destination      TEXT,
    note             TEXT,
    lens             TEXT,
    client_id        TEXT,
    presented        TEXT,
    decided_after_ms BIGINT,
    playlist         TEXT,
    liked_match      TEXT,
    marks            TEXT,
    sorted_label     TEXT,
    guessed_label    TEXT,
    decided_ts       TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (item_key, gate, sequence)
);
CREATE INDEX decisions_by_stamp ON decisions (decided_ts, stored_order);
CREATE INDEX decisions_sorts ON decisions (decided_ts) WHERE guessed_label IS NOT NULL;

-- One row per item and destination, written pending when its deliver task is
-- queued. refused is a destination's answer naming an existing record that
-- conflicts with the item, kept with that record's id and never retried.
-- title, url and source_ts are the item's when the delivery was first queued,
-- and every attempt sends them, so a retry repeats the first request. path is
-- kept the same way, for a deliverer that writes an item by its file: the
-- path of the item's live home below the root its config names, and null for
-- every other deliverer. A book's chapter keeps the same way where it sits in
-- its book: book_destination_id is the destination's id for the book's record,
-- from the book's settled delivery, and the pages are the newest sections'
-- that name the chapter. Each is null for every other item. playlist is the
-- playlist that a watch adds the video to, from the side decision, kept the
-- same way, and null for every other deliverer. last_error is the
-- destination's answer, or why the delivery was withdrawn. description is a
-- chapter's, from its book's newest chapter-descriptions answer, written onto
-- the destination's record once the delivery settles.
-- description_delivered_ts is when that write ended. description_written is
-- the text that the record took from ingestion, and null where the record kept
-- a description that someone else wrote. text and context are kept the same
-- way, for a deliverer that files a capture's words: text is the item's
-- reading parse, joined, and context the newest moment that a sighting of it
-- carried. Each is null for every other deliverer.

CREATE TABLE deliveries (
    item_key            TEXT NOT NULL REFERENCES items (key),
    destination         TEXT NOT NULL,
    destination_id      TEXT,
    outcome             TEXT NOT NULL CHECK (outcome IN ('pending', 'delivered', 'delivered-to-existing', 'refused')),
    attempts            BIGINT NOT NULL DEFAULT 0,
    last_error          TEXT,
    title               TEXT,
    url                 TEXT,
    source_ts           TEXT,
    path                TEXT,
    book_destination_id TEXT,
    pdf_page_start      BIGINT,
    pdf_page_end        BIGINT,
    printed_page_start  TEXT,
    printed_page_end    TEXT,
    playlist            TEXT,
    description         TEXT,
    description_delivered_ts TEXT,
    description_written TEXT,
    text                TEXT,
    context             TEXT,
    updated_ts          TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (item_key, destination)
);
CREATE INDEX deliveries_by_stamp ON deliveries (updated_ts, stored_order);

-- A mark is a person's word on an item: low-quality where it held nothing worth
-- keeping, and read where it was read and gave what was wanted. Each is
-- appended. It keeps the quality gate's newest decision on the item when it was
-- made, the prompt version behind that decision, whether the mark agreed with
-- it, and each family it counted toward.
--
-- A gate_trust row is one family's standing on the trust ladder: one connector
-- under one version of the quality gate's prompt, answered by one model at one
-- effort. model is the model that a run reports answering on, else the model
-- it was asked for, and default where it named none. effort is the effort it
-- was asked at, and default where it named none. Both decision rows and the
-- family row carry them. rung, run, straight_run and share are the ladder's,
-- threshold is the straight run that earns asking, and
-- first_share the share that rung 1 shows. asks_promotion is set on a family
-- not yet promoted whose straight run reached its threshold. promoted_by and
-- promoted_ts record the person's yes. last_change and last_item_key name what
-- moved the row last. The row is a cache of the standing that earnedtrust
-- reads from the family's gate_trust_decisions and its promotion, written
-- again after each of them.
--
-- A gate_trust_decisions row is one person's word that counts on a family's
-- ladder, appended in its order: a mark that agrees with the gate's drop, a
-- mark that disagrees with its answer, or a placement on a destination of an
-- item whose drop the gate showed or hid. promoted records whether the family
-- was promoted when the gate answered the item, so only a drop that the gate
-- answered after a person's yes climbs past it. Where the family answered an
-- item again, the item counts once, under its newest answer: by the words
-- against it, else by its newest earlier word, read against it.

CREATE TABLE marks (
    item_key        TEXT NOT NULL REFERENCES items (key),
    sequence        BIGINT NOT NULL,
    mark            TEXT NOT NULL CHECK (mark IN ('low-quality', 'read')),
    decided_by      TEXT NOT NULL,
    client_id       TEXT,
    gate_verdict    TEXT,
    gate_decided_by TEXT,
    prompt_version  TEXT,
    agreement       TEXT NOT NULL CHECK (agreement IN ('agreed', 'disagreed', 'neither')),
    families        TEXT NOT NULL DEFAULT '[]',
    marked_ts       TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (item_key, sequence)
);
CREATE INDEX marks_by_stamp ON marks (marked_ts, stored_order);

CREATE TABLE gate_trust (
    family             TEXT PRIMARY KEY,
    connector          TEXT NOT NULL,
    prompt_version     TEXT NOT NULL,
    model              TEXT NOT NULL,
    effort             TEXT NOT NULL,
    rung               BIGINT NOT NULL,
    run                BIGINT NOT NULL,
    straight_run       BIGINT NOT NULL,
    share              DOUBLE PRECISION NOT NULL,
    threshold          BIGINT NOT NULL,
    first_share        DOUBLE PRECISION NOT NULL,
    asks_promotion     BOOLEAN NOT NULL,
    promoted_by        TEXT,
    promoted_client_id TEXT,
    promoted_ts        TEXT,
    last_change        TEXT NOT NULL,
    last_item_key      TEXT,
    created_ts         TEXT NOT NULL,
    updated_ts         TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY
);
CREATE INDEX gate_trust_by_stamp ON gate_trust (updated_ts, stored_order);

CREATE TABLE gate_trust_decisions (
    family          TEXT NOT NULL REFERENCES gate_trust (family),
    model           TEXT NOT NULL,
    effort          TEXT NOT NULL,
    sequence        BIGINT NOT NULL,
    item_key        TEXT NOT NULL REFERENCES items (key),
    kind            TEXT NOT NULL CHECK (kind IN ('mark', 'placement')),
    agreement       TEXT NOT NULL CHECK (agreement IN ('agreed', 'disagreed')),
    promoted        BOOLEAN NOT NULL,
    decided_by      TEXT NOT NULL,
    client_id       TEXT,
    gate_decided_by TEXT NOT NULL,
    decided_ts      TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (family, sequence)
);
CREATE INDEX gate_trust_decisions_by_stamp ON gate_trust_decisions (decided_ts, stored_order);

-- One row per item that a hand-over queued: the revision of the item that the
-- content library takes next, and the digest of what that revision sends, so a
-- write that changes nothing in it queues none. The store keeps it for itself,
-- as the outbox keeps its mark, so the outbox never ships it. Each hand-over's
-- task ships as a tasks row.
CREATE TABLE hand_overs (
    item_key  TEXT PRIMARY KEY REFERENCES items (key),
    revision  BIGINT NOT NULL CHECK (revision >= 1),
    digest    TEXT NOT NULL,
    queued_ts TEXT NOT NULL
);

-- A keyed request is one request a caller sent under an Idempotency-Key, with
-- the status and body it answered. A retry under the key answers the same, and
-- a request with another fingerprint under it is refused.

CREATE TABLE keyed_requests (
    caller          TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    route           TEXT NOT NULL,
    connector       TEXT,
    fingerprint     TEXT NOT NULL,
    status          BIGINT NOT NULL,
    answer          TEXT NOT NULL,
    created_ts      TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (caller, idempotency_key)
);
CREATE INDEX keyed_requests_by_stamp ON keyed_requests (created_ts, stored_order);

-- A kind_templates row is one fleet kind that a model stage dispatches, as the model port last
-- answered its template: the inventory row it runs under, the definition its last segment names,
-- the template's path in the library, and the version that each answer of the kind carries while
-- the library holds that template. The worker's kinds-refresh task reads each kind. The write
-- that ends its lease writes a row only where its template changed, and stamps changed_ts.

CREATE TABLE kind_templates (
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
    changed_ts     TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY
);

-- A kind_reads row is the newest read of one kind's template, which every kinds-refresh that
-- read the kind stamps. A due check counts the kind's version as in force only while its read is
-- within store.KindTemplatesFreshFor. The store keeps it for itself, so the outbox never ships it.
CREATE TABLE kind_reads (
    kind    TEXT PRIMARY KEY,
    read_ts TEXT NOT NULL
);

-- How far the outbox has shipped each table. The collector accepted every row
-- up to through_stamp and through_stored_order. shipped counts the records
-- every accepted batch carried, resends included. through_rowid is the SQLite
-- rowid that a mark loaded from ingestion's SQLite store held, which no read
-- takes. A loaded mark holds no through_stored_order, so the outbox ships each
-- row at its through_stamp once more, and the collector folds the repeats.

CREATE TABLE outbox_marks (
    source_table    TEXT PRIMARY KEY,
    through_stamp   TEXT NOT NULL,
    through_rowid   BIGINT,
    through_stored_order BIGINT,
    shipped         BIGINT NOT NULL,
    moved_ts        TEXT NOT NULL,
    service_version TEXT NOT NULL
);

-- One row per item, stage, producer and producer version, so a new extractor,
-- rule set or prompt writes beside the old one. A parse's units are rows of
-- parse_units, so text and units stay null, kept for a store that holds them.
-- text, units, spans, answer and error are outsider-written. A model stage's model and effort are what it
-- asked its run for, and answered_model is the model its run reports.
-- rules_version is the scanner rules' version that made findings: a scan's
-- over its parse, and a model read's over its suggestion sentence. On a scan
-- judge's output, it names the rules of the scan whose findings it judged.
-- hidden_characters_removed counts the characters that the scrub removed from
-- a parse's units before they were stored.
-- note_digest is the hex SHA-256 of the note that a model read answered, and
-- null where it answered none. input_producer and input_version name the
-- parse that a scan read, or that a model stage's prompt quoted, so a model
-- stage's answer over an older parse is due again. quality, fit, side_guess
-- and side_confidence are the quality gate's, fit null where the gate read no
-- context.

CREATE TABLE outputs (
    item_key         TEXT NOT NULL REFERENCES items (key),
    stage            TEXT NOT NULL,
    producer         TEXT NOT NULL,
    producer_version TEXT NOT NULL,
    lens             TEXT,
    lens_version     TEXT,
    note_digest      TEXT,
    input_producer   TEXT,
    input_version    TEXT,
    state            TEXT NOT NULL CHECK (state IN ('waiting', 'done', 'failed', 'deferred')),
    blob_sha256      TEXT,
    dispatch_id      TEXT,
    run_id           TEXT,
    model            TEXT,
    effort           TEXT,
    answered_model   TEXT,
    tokens           TEXT,
    findings         TEXT,
    rules_version    TEXT,
    quality          BIGINT,
    fit              BIGINT,
    side_guess       TEXT,
    side_confidence  DOUBLE PRECISION,
    hidden_characters_removed BIGINT,
    text             TEXT,
    units            TEXT,
    spans            TEXT,
    answer           TEXT,
    error            TEXT,
    created_ts       TEXT NOT NULL,
    updated_ts       TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (item_key, stage, producer, producer_version)
);
CREATE INDEX outputs_by_stamp ON outputs (updated_ts, stored_order);

-- An output_replacements row is a model stage's output that is not done yet,
-- over another parse than the item's done output under the same stage,
-- producer and version. It holds the call's dispatch beside the done answer,
-- which stays the item's answer until the call answers and its output takes
-- the done one's place. The store keeps it for itself, so the outbox never
-- ships it, and the task's state and error say how the call stands.

CREATE TABLE output_replacements (
    item_key         TEXT NOT NULL REFERENCES items (key),
    stage            TEXT NOT NULL,
    producer         TEXT NOT NULL,
    producer_version TEXT NOT NULL,
    lens             TEXT,
    lens_version     TEXT,
    note_digest      TEXT,
    input_producer   TEXT,
    input_version    TEXT,
    state            TEXT NOT NULL CHECK (state IN ('waiting', 'failed')),
    blob_sha256      TEXT,
    dispatch_id      TEXT,
    run_id           TEXT,
    model            TEXT,
    effort           TEXT,
    answered_model   TEXT,
    tokens           TEXT,
    findings         TEXT,
    rules_version    TEXT,
    quality          BIGINT,
    fit              BIGINT,
    side_guess       TEXT,
    side_confidence  DOUBLE PRECISION,
    hidden_characters_removed BIGINT,
    text            TEXT,
    units            TEXT,
    spans            TEXT,
    answer           TEXT,
    error            TEXT,
    created_ts       TEXT NOT NULL,
    updated_ts       TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (item_key, stage, producer, producer_version)
);

-- One row per unit of one parse: a thread's post or comment, a book's page, a
-- transcript's segment. A parse's whole text is its units' text in order,
-- joined by a blank line, so the text has one owner. An extractor version's
-- units are written once, beside every other version's. label and text are
-- outsider-written. Each unit ships apart, so no parse is too large for one
-- record.

CREATE TABLE parse_units (
    item_key          TEXT NOT NULL REFERENCES items (key),
    extractor         TEXT NOT NULL,
    extractor_version TEXT NOT NULL,
    n                 BIGINT NOT NULL CHECK (n >= 1),
    label             TEXT,
    text              TEXT NOT NULL,
    created_ts        TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (item_key, extractor, extractor_version, n)
);
CREATE INDEX parse_units_by_stamp ON parse_units (created_ts, stored_order);

-- A prompt_proposals row is one draft of a change to a model stage's prompt,
-- made from the quality gate's misses against a person's word. serve writes it
-- when a schedule's time finds misses labeled after labeled_after, through
-- labeled_through, and queues the prompt-proposal task that drafts it. misses
-- holds the projection that the draft reads, and miss_count counts it. prompt
-- names the stage whose prompt the draft changes, prompt_version the version
-- that the draft changes, and prompt_text that version's template, so a worker
-- of another build drafts against the same text. prompt_source is the
-- template's path in the library, which an accepted change edits, and null on
-- a proposal of a prompt that ingestion embedded.
--
-- The task's run writes the rest, as a model stage writes an item's output.
-- producer and producer_version name the drafting prompt. state, dispatch_id,
-- run_id, model, effort, answered_model, tokens and error follow the run, and
-- answer holds the draft. zone is owner, because the projection holds only
-- keys, enums, numbers and a person's own words, and a model's output takes
-- its input's zone.

CREATE TABLE prompt_proposals (
    id               TEXT PRIMARY KEY,
    prompt           TEXT NOT NULL,
    prompt_version   TEXT NOT NULL,
    prompt_text      TEXT NOT NULL,
    prompt_source    TEXT,
    labeled_after    TEXT,
    labeled_through  TEXT NOT NULL,
    miss_count       BIGINT NOT NULL,
    misses           TEXT NOT NULL,
    zone             TEXT NOT NULL CHECK (zone IN ('outside', 'owner')),
    producer         TEXT NOT NULL,
    producer_version TEXT NOT NULL,
    state            TEXT NOT NULL CHECK (state IN ('waiting', 'done', 'failed')),
    dispatch_id      TEXT,
    run_id           TEXT,
    model            TEXT,
    effort           TEXT,
    answered_model   TEXT,
    tokens           TEXT,
    answer           TEXT,
    error            TEXT,
    created_ts       TEXT NOT NULL,
    updated_ts       TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY
);
CREATE INDEX prompt_proposals_by_stamp ON prompt_proposals (updated_ts, stored_order);
CREATE INDEX prompt_proposals_by_labeled_through ON prompt_proposals (labeled_through);

-- A rating is a person's score of an item from 1 to 5, with a reason in the
-- person's own words, appended. 1 is garbage, 2 weak, 3 okay, 4 good and 5
-- great. source names where the person rated it, review for a choice on the
-- review card, and choice names that choice. The item's newest rating is its
-- label, read through route.BandOf.

CREATE TABLE ratings (
    item_key  TEXT NOT NULL REFERENCES items (key),
    sequence  BIGINT NOT NULL,
    score     BIGINT NOT NULL CHECK (score BETWEEN 1 AND 5),
    reason    TEXT,
    source    TEXT NOT NULL,
    choice    TEXT,
    rated_by  TEXT NOT NULL,
    client_id TEXT,
    rated_ts  TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (item_key, sequence)
);
CREATE INDEX ratings_by_stamp ON ratings (rated_ts, stored_order);

-- One row per replay that queued a stage again over landed items. Its id
-- derives from the caller and its Idempotency-Key, so a retry after a lost
-- answer finds the replay the first request queued rather than queueing the
-- stage twice. model is the model that a measurement arm's replay asked each
-- task's run for.

CREATE TABLE replays (
    id           TEXT PRIMARY KEY,
    stage        TEXT NOT NULL,
    connector    TEXT,
    item_key     TEXT,
    placed_by    TEXT,
    model        TEXT,
    items        BIGINT NOT NULL,
    requested_by TEXT NOT NULL,
    requested_ts TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY
);
CREATE INDEX replays_by_stamp ON replays (requested_ts, stored_order);

-- A routing_rules row is one version of a routing rule that a person
-- accepted, appended in its order under the rule's name. A rule written by
-- hand stays in the declaration set's routing-rules.yml. The newest version
-- of a name is in force unless it is retired, and the side gate reads each
-- rule in force at its rule rung, after every declared rule.
--
-- action is block, which drops each item that the rule matches, or keep,
-- which places it on destination. The match columns are a declared rule's
-- match: the connector that sighted the item, a tag of a sighting, and a
-- field of a sighting with the values it holds for. match_values copies a
-- source's field. review_share is the share of
-- matched items that wait in review as rule-would-hide instead, picked by a
-- seeded draw over the rule's name and the item's key. retired marks a
-- version that takes the rule out of force, copying the version before it.
-- proposal names the proposal that the person accepted, where one did.
-- decided_by is person:<login>, or service:<client id> where a service named
-- nobody, and client_id the client that sent it.

CREATE TABLE routing_rules (
    name            TEXT NOT NULL,
    sequence        BIGINT NOT NULL,
    action          TEXT NOT NULL CHECK (action IN ('block', 'keep')),
    match_connector TEXT,
    match_tag       TEXT,
    match_field     TEXT,
    match_values    TEXT NOT NULL DEFAULT '[]',
    destination     TEXT,
    review_share    DOUBLE PRECISION NOT NULL CHECK (review_share >= 0 AND review_share <= 1),
    retired         BOOLEAN NOT NULL,
    proposal        TEXT,
    decided_by      TEXT NOT NULL,
    client_id       TEXT,
    decided_ts      TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (name, sequence)
);
CREATE INDEX routing_rules_by_stamp ON routing_rules (decided_ts, stored_order);

-- One row per entry of one item's sections, as one producer at one version
-- found them: outline from the PDF's own outline, contents from its printed
-- contents pages. A version's rows are written once, beside every other
-- version's. n numbers the entries from 1 in their order, and parent_n names
-- the entry that holds this one, null at the top. A part holds chapters, and
-- a chapter holds sections. Front and back matter, such as a preface or an
-- index, keep their kind and are no chapter. pdf_page_start and pdf_page_end
-- count from 1. printed_page_start and printed_page_end are the pages as the
-- book prints them, from its page labels, else its measured offset, and null
-- where neither gives one. start_placed_by says how the start page was found,
-- such as outline or whole-file. child_key names the item made for a chapter,
-- and is null on every row of a version that made no children. title is
-- outsider-written.

CREATE TABLE sections (
    item_key           TEXT NOT NULL REFERENCES items (key),
    producer           TEXT NOT NULL CHECK (producer IN ('outline', 'contents')),
    producer_version   TEXT NOT NULL,
    n                  BIGINT NOT NULL CHECK (n >= 1),
    parent_n           BIGINT,
    level              BIGINT NOT NULL CHECK (level >= 1),
    kind               TEXT NOT NULL CHECK (kind IN ('part', 'chapter', 'section', 'front-matter', 'back-matter')),
    title              TEXT,
    pdf_page_start     BIGINT NOT NULL CHECK (pdf_page_start >= 1),
    pdf_page_end       BIGINT NOT NULL,
    printed_page_start TEXT,
    printed_page_end   TEXT,
    start_placed_by    TEXT NOT NULL,
    child_key          TEXT,
    created_ts         TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (item_key, producer, producer_version, n)
);
CREATE INDEX sections_by_stamp ON sections (created_ts, stored_order);
CREATE INDEX sections_by_child ON sections (child_key);

-- One row per capture's part whose newest side decision a person made under a
-- capture label: the part's key, that label, and the text of its parse, its
-- units joined. The topics stage's claim reads the parts most like a new
-- capture's text, ranked by ts_rank, as the examples that its guess learns
-- from. The table derives from decisions and parse_units, so the outbox never
-- ships it, and a load of the store's rows leaves it empty. The write that
-- appends a person's side decision on a part replaces its row, or removes it
-- where the decision names no label, such as a drop. Open rebuilds the table
-- whole wherever it holds no row and a decision sorts a part. words indexes the
-- text alone, under the english configuration, whose stemmer matches a word's
-- other forms, so watering matches water. A word such as fleet never matches a
-- part by its label.

CREATE TABLE sorted_parts (
    item_key TEXT PRIMARY KEY,
    label    TEXT NOT NULL,
    text     TEXT NOT NULL,
    words    TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', text)) STORED
);
CREATE INDEX sorted_parts_by_words ON sorted_parts USING gin (words);

-- A task is one stage's work on one item, one poll of a connector, the draft
-- of one prompt proposal, one refresh of a source's metrics, or one read of
-- the fleet kinds' templates, leased by a worker holding its capability. It
-- names exactly one of the four: source names the source whose metrics a
-- refresh-metrics task reads again, or fleet for a kinds-refresh task.
-- lease_token rises with every claim, so a report under an older token is
-- refused. held_by names the connector that holds a queued task, by a
-- person's hold on it or by its first fill at a model stage, which no claim
-- takes until a person releases the connector.
-- destination names the destination a deliver task writes its item to. model names the model that a measurement arm's task asks its
-- run for. sighting_connector names the connector whose sighting a delete
-- task removes from that connector's source. attempts counts every claim but
-- one that ended waiting, and lapses the leases in a row that lapsed with no
-- report accepted, which any accepted report resets. waiting_since_ts is when
-- a report first said the task waits on its far end or a stopping worker, and
-- null where none has. error is outsider-written, because an extractor's
-- stderr can quote the item. declined_by is a JSON array of each caller,
-- the client and person that a token names, whose worker handed the task back
-- after its run failed, and no claim by one of them leases the task again. A
-- person's retry of the task empties it.

CREATE TABLE tasks (
    id               TEXT PRIMARY KEY,
    item_key         TEXT REFERENCES items (key),
    connector        TEXT,
    destination      TEXT,
    model            TEXT,
    sighting_connector TEXT,
    proposal_id      TEXT REFERENCES prompt_proposals (id),
    source           TEXT,
    stage            TEXT NOT NULL,
    capability       TEXT NOT NULL,
    state            TEXT NOT NULL CHECK (state IN ('queued', 'leased', 'done', 'failed')),
    held_by          TEXT,
    lease_holder     TEXT,
    lease_token      BIGINT,
    lease_expires_ts TEXT,
    attempts         BIGINT NOT NULL DEFAULT 0,
    lapses           BIGINT NOT NULL DEFAULT 0,
    waiting_since_ts TEXT,
    not_before_ts    TEXT,
    error            TEXT,
    declined_by      TEXT NOT NULL DEFAULT '[]',
    created_ts       TEXT NOT NULL,
    updated_ts       TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY,
    CHECK (num_nonnulls(item_key, connector, proposal_id, source) = 1)
);
CREATE INDEX tasks_by_stamp ON tasks (updated_ts, stored_order);
CREATE INDEX tasks_claimable ON tasks (capability, state, created_ts);
CREATE INDEX tasks_by_item ON tasks (item_key, stage);
CREATE INDEX tasks_by_connector ON tasks (connector, state);
CREATE INDEX tasks_held ON tasks (held_by) WHERE held_by IS NOT NULL;
CREATE INDEX tasks_by_source ON tasks (source, created_ts) WHERE source IS NOT NULL;

CREATE TABLE workers (
    id           TEXT PRIMARY KEY,
    capabilities TEXT NOT NULL DEFAULT '[]',
    version      TEXT NOT NULL,
    started_ts   TEXT NOT NULL,
    heartbeat_ts TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY
);
CREATE INDEX workers_by_stamp ON workers (heartbeat_ts, stored_order);

-- One row per topic of one memo, as the topics stage split its transcript.
-- A memo's topics are written once, in the write that lands each as a child
-- item. n numbers the topics from 1 in their order, and child_key names the
-- topic's item, memo/<hash>#n. first_unit and last_unit are the units of the
-- memo's parse that the topic holds, counted from 1, and the topics of one
-- memo cover every unit in order. producer and producer_version name the
-- topics output that answered, and input_producer and input_version the parse
-- that it split. title and idea are a model's words over the transcript.
-- guessed_label and guess_confidence are the label that the answer guessed
-- the owner would sort the topic under, null where the prompt quoted no
-- label, and how sure it was. valence and arousal are the mood that the
-- answer read in the topic. A topic written before the store kept them holds
-- null in all four.

CREATE TABLE topics (
    item_key         TEXT NOT NULL REFERENCES items (key),
    n                BIGINT NOT NULL CHECK (n >= 1),
    child_key        TEXT NOT NULL,
    first_unit       BIGINT NOT NULL CHECK (first_unit >= 1),
    last_unit        BIGINT NOT NULL,
    title            TEXT NOT NULL,
    idea             TEXT NOT NULL,
    guessed_label    TEXT,
    guess_confidence DOUBLE PRECISION,
    valence          DOUBLE PRECISION,
    arousal          DOUBLE PRECISION,
    producer         TEXT NOT NULL,
    producer_version TEXT NOT NULL,
    input_producer   TEXT NOT NULL,
    input_version    TEXT NOT NULL,
    created_ts       TEXT NOT NULL,
    stored_order     BIGINT GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (item_key, n),
    CHECK (last_unit >= first_unit)
);
CREATE INDEX topics_by_stamp ON topics (created_ts, stored_order);
CREATE INDEX topics_by_child ON topics (child_key);
-- Each table that the outbox ships refuses a write that would hide a version
-- from it: a row stamped other than by the write in flight, which write_stamp
-- holds, and any update of a table that is appended. A write that forgets its
-- stamp then fails at the write rather than leaving bronze short. Each guard
-- names the table's stamp columns, whose first non-null value is the row's
-- stamp. store.Tables declares the same columns and how each table is written,
-- and Open refuses a store whose guards differ from it.

-- +goose StatementBegin
CREATE FUNCTION refuse_row_stamped_otherwise() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    stamp text;
    stamp_column text;
BEGIN
    FOREACH stamp_column IN ARRAY tg_argv LOOP
        EXECUTE format('SELECT ($1).%I', stamp_column) INTO stamp USING new;
        EXIT WHEN stamp IS NOT NULL;
    END LOOP;
    IF stamp IS DISTINCT FROM (SELECT w.stamp FROM write_stamp AS w) THEN
        RAISE EXCEPTION '% rows carry the stamp of the write that %', tg_table_name,
            CASE tg_op WHEN 'INSERT' THEN 'adds them' ELSE 'changes them' END;
    END IF;
    RETURN new;
END
$$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE FUNCTION refuse_update_of_appended_row() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is appended, so no row is updated', tg_table_name;
END
$$;
-- +goose StatementEnd

CREATE TRIGGER items_logged_inserts_stamped BEFORE INSERT ON items
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('updated_ts');
CREATE TRIGGER items_logged_updates_stamped BEFORE UPDATE ON items
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('updated_ts');
CREATE TRIGGER sightings_logged_inserts_stamped BEFORE INSERT ON sightings
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('written_ts', 'last_seen_ts');
CREATE TRIGGER sightings_logged_updates_stamped BEFORE UPDATE ON sightings
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('written_ts', 'last_seen_ts');
CREATE TRIGGER blobs_logged_inserts_stamped BEFORE INSERT ON blobs
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('created_ts');
CREATE TRIGGER blobs_logged_appends_only BEFORE UPDATE ON blobs
    FOR EACH ROW EXECUTE FUNCTION refuse_update_of_appended_row();
CREATE TRIGGER blob_owners_logged_inserts_stamped BEFORE INSERT ON blob_owners
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('created_ts');
CREATE TRIGGER blob_owners_logged_appends_only BEFORE UPDATE ON blob_owners
    FOR EACH ROW EXECUTE FUNCTION refuse_update_of_appended_row();
CREATE TRIGGER homes_logged_inserts_stamped BEFORE INSERT ON homes
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('gone_ts', 'found_ts');
CREATE TRIGGER homes_logged_updates_stamped BEFORE UPDATE ON homes
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('gone_ts', 'found_ts');
CREATE TRIGGER outputs_logged_inserts_stamped BEFORE INSERT ON outputs
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('updated_ts');
CREATE TRIGGER outputs_logged_updates_stamped BEFORE UPDATE ON outputs
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('updated_ts');
CREATE TRIGGER parse_units_logged_inserts_stamped BEFORE INSERT ON parse_units
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('created_ts');
CREATE TRIGGER parse_units_logged_appends_only BEFORE UPDATE ON parse_units
    FOR EACH ROW EXECUTE FUNCTION refuse_update_of_appended_row();
CREATE TRIGGER sections_logged_inserts_stamped BEFORE INSERT ON sections
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('created_ts');
CREATE TRIGGER sections_logged_appends_only BEFORE UPDATE ON sections
    FOR EACH ROW EXECUTE FUNCTION refuse_update_of_appended_row();
CREATE TRIGGER topics_logged_inserts_stamped BEFORE INSERT ON topics
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('created_ts');
CREATE TRIGGER topics_logged_appends_only BEFORE UPDATE ON topics
    FOR EACH ROW EXECUTE FUNCTION refuse_update_of_appended_row();
CREATE TRIGGER replays_logged_inserts_stamped BEFORE INSERT ON replays
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('requested_ts');
CREATE TRIGGER replays_logged_appends_only BEFORE UPDATE ON replays
    FOR EACH ROW EXECUTE FUNCTION refuse_update_of_appended_row();
CREATE TRIGGER decisions_logged_inserts_stamped BEFORE INSERT ON decisions
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('decided_ts');
CREATE TRIGGER decisions_logged_appends_only BEFORE UPDATE ON decisions
    FOR EACH ROW EXECUTE FUNCTION refuse_update_of_appended_row();
CREATE TRIGGER deliveries_logged_inserts_stamped BEFORE INSERT ON deliveries
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('updated_ts');
CREATE TRIGGER deliveries_logged_updates_stamped BEFORE UPDATE ON deliveries
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('updated_ts');
CREATE TRIGGER tasks_logged_inserts_stamped BEFORE INSERT ON tasks
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('updated_ts');
CREATE TRIGGER tasks_logged_updates_stamped BEFORE UPDATE ON tasks
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('updated_ts');
CREATE TRIGGER workers_logged_inserts_stamped BEFORE INSERT ON workers
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('heartbeat_ts');
CREATE TRIGGER workers_logged_updates_stamped BEFORE UPDATE ON workers
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('heartbeat_ts');
CREATE TRIGGER cursors_logged_inserts_stamped BEFORE INSERT ON cursors
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('updated_ts');
CREATE TRIGGER cursors_logged_updates_stamped BEFORE UPDATE ON cursors
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('updated_ts');
CREATE TRIGGER declarations_logged_inserts_stamped BEFORE INSERT ON declarations
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('applied_ts');
CREATE TRIGGER declarations_logged_updates_stamped BEFORE UPDATE ON declarations
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('applied_ts');
CREATE TRIGGER keyed_requests_logged_inserts_stamped BEFORE INSERT ON keyed_requests
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('created_ts');
CREATE TRIGGER keyed_requests_logged_appends_only BEFORE UPDATE ON keyed_requests
    FOR EACH ROW EXECUTE FUNCTION refuse_update_of_appended_row();
CREATE TRIGGER marks_logged_inserts_stamped BEFORE INSERT ON marks
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('marked_ts');
CREATE TRIGGER marks_logged_appends_only BEFORE UPDATE ON marks
    FOR EACH ROW EXECUTE FUNCTION refuse_update_of_appended_row();
CREATE TRIGGER ratings_logged_inserts_stamped BEFORE INSERT ON ratings
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('rated_ts');
CREATE TRIGGER ratings_logged_appends_only BEFORE UPDATE ON ratings
    FOR EACH ROW EXECUTE FUNCTION refuse_update_of_appended_row();
CREATE TRIGGER gate_trust_logged_inserts_stamped BEFORE INSERT ON gate_trust
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('updated_ts');
CREATE TRIGGER gate_trust_logged_updates_stamped BEFORE UPDATE ON gate_trust
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('updated_ts');
CREATE TRIGGER gate_trust_decisions_logged_inserts_stamped BEFORE INSERT ON gate_trust_decisions
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('decided_ts');
CREATE TRIGGER gate_trust_decisions_logged_appends_only BEFORE UPDATE ON gate_trust_decisions
    FOR EACH ROW EXECUTE FUNCTION refuse_update_of_appended_row();
CREATE TRIGGER prompt_proposals_logged_inserts_stamped BEFORE INSERT ON prompt_proposals
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('updated_ts');
CREATE TRIGGER prompt_proposals_logged_updates_stamped BEFORE UPDATE ON prompt_proposals
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('updated_ts');
CREATE TRIGGER routing_rules_logged_inserts_stamped BEFORE INSERT ON routing_rules
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('decided_ts');
CREATE TRIGGER routing_rules_logged_appends_only BEFORE UPDATE ON routing_rules
    FOR EACH ROW EXECUTE FUNCTION refuse_update_of_appended_row();
CREATE TRIGGER kind_templates_logged_inserts_stamped BEFORE INSERT ON kind_templates
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('changed_ts');
CREATE TRIGGER kind_templates_logged_updates_stamped BEFORE UPDATE ON kind_templates
    FOR EACH ROW EXECUTE FUNCTION refuse_row_stamped_otherwise('changed_ts');
