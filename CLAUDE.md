# ingestion

ingestion takes items in from outside sources: exports, feeds, playlists, watched folders, and
links pushed from a phone or a browser. It takes the person's own captures too: a memo, or a note
typed at a desk, each under the label that places it. It lands each item once under one key, then
parses and scans it. It gates the item by quality and by side, and delivers it to the one place it belongs. It is a
Go service on Postgres with a leasing worker, and the same binary is the CLI that talks to it.

ingestion runs only on the fleet's boxes, so this repo names the fleet's own tools freely. The
critique's prompt names `learning`, for one. A deployment's connector declarations live outside
this repo, because they name one person's sources.

## Layout

`main.go` calls `cmd.Execute`. `cmd/` is the cobra command package. `root.go` builds the root
command. Each command's file adds the command to its parent from its own `init`. The parent is
`rootCmd`, or a group such as `itemsCmd` for `mark.go` and `gatesCmd` for `routing_rules.go`.
`config.go` reads the config file, and `help_wrap.go` wraps help text. Neither holds a command.

Every other package sits flat beside `main.go`, one per stage, with no `internal/` or `pkg/`. Five
kinds of package nest one level down:

- the TUI's tabs, under `views/`: `views/review` and `views/history`
- a stage's own command: `redditexport/bookmarklet` and `scan/build-rules`
- a test's stand-in for another service: `lens/slatestandin`
- the client module's fake: `client/ingestionfake`
- the store's generated queries and a test's database: `store/queries` and `store/storetest`

A package is created with its stage's first code, never ahead of it. A stage's code goes in its
own package.

`docs/package-layout.md` holds the table of every package and what it holds. Read a package's row before editing the package, and add a row with a new one.

`views/` holds the TUI's tabs, one package each, so a later tab joins as its own package beside
`review` and `history`. A tab is a read model, as in CQRS: its reader builds a snapshot from the service's
routes, its renderer turns it into a frame, and `--json` prints the snapshot so a script reads
what a person reads.

`schemas/` holds the JSON Schema of each record the outbox ships, of each API answer and of each
declaration file. Its one Go file embeds and compiles them, so `connectors` checks a declaration,
and `server` the card sent with a decision, against the same file a catalog reads. Each store table's columns are its fields in `ingestion-record.schema.json`. A
test in the package that writes a shape validates real output against its file. A data catalog
builds its contracts from these files, so a reader points at them rather than copying the fields.

`openapi.json` is the OpenAPI document of every typed route. `server/openapi_document_test.go`
reflects it from the route table's Go types, with each type's comment as its description.
`client/` is a module of its own, `github.com/datapointchris/ingestion/client`. oapi-codegen
generates its types, its client and a strict server interface from the document.
The module embeds a copy of the document, and holds each operation's scope as a constant, such
as `MarkItemScope`. `client/ingestionfake` serves that interface in another repo's test, from the
answers the test supplies. It checks each JSON body against the document first, and refuses a
break as the service does. So the document carries what a handler checks of a body: the published
schema that `publishedBodyChecks` names is laid over the reflected one, and `bodyValues` gives a
property the Go list its handler checks. `tools/`'s `go.mod` pins each code generator and API
checker, run as `go -C tools tool <name>`. `task api-spec-write` rewrites the document and the
generated code, and `task api-spec-check` fails where a committed copy differs. The cmd tests serve the API through
`answersHoldToTheDocument`, so each typed answer that a scenario reads, a refusal included, is
validated against the document.

`examples/declarations/` holds a declaration set to start from. A test reads it whole and checks
each file against its schema.

`store/` keeps the store's rows in Postgres through pgx. `store/migrations/` holds the schema as
goose migrations. `ingestion store migrate` applies them as the database's owner, from the
release's migrate Job, and serve logs in as a role that changes no schema. A migration has no
down section, because one run by mistake would drop rows. A migration leaves the schema readable
and writable by the release before it, because that release serves until the new one replaces
it. `Open` refuses a database that lacks a migration of this build, and allows a newer one, so a
reverted release keeps a later one's columns and tables. Under a newer migration, `Open` leaves
each table that this build does not declare as it is.

`store/queries/` holds each query as SQL, and sqlc generates its Go beside it, reading the
migrations as the schema. So a query that names a column no migration makes fails `sqlc
generate`, and the `sqlc-diff` hook fails on generated Go that its SQL no longer makes. A
record's JSON names are its columns, so `fromRow` and `toParams` convert between a record and a
query's row through JSON, and refuse a pair whose names differ. Two statements stay outside
sqlc, because each takes a table's name from `Tables`: the outbox's walk, through `ReadRows`, and
the read of which items a write touched.

A stage declares each table it adds in `store/tables.go`, naming its key, its stamp, its text
columns, and whether it appends or upserts. `Open` refuses a table that is neither declared there
nor listed as unlogged, and a declared one whose key or guards differ. The outbox ships every
declared table. Each logged table carries `stored_order`, an identity column that numbers its rows
in the order they were written, and the outbox walks a table by its stamp, then `stored_order`.
Every write runs through `Store.Update`. It holds the database's advisory lock until it commits,
and reads its stamp once it holds it, so each write's stamp is later than every committed one.
Its statements' arguments lose each NUL character through `withoutNUL`, because Postgres's text
refuses the byte and jsonb its `\u0000` escape, which an outsider's PDF can carry.
Each logged table's triggers refuse a row stamped other than by that write. A derived table, such
as `sorted_parts`, is declared in `derived` with the function that rebuilds it from the logged
tables. `Open` rebuilds it where it holds no row while its sources hold some, as after a load of
the store's rows.

`deploy/` holds the Kubernetes manifests, and `release/` the scripts that the release job runs to
pin and publish them. The `Dockerfile` builds the one image that `serve` and `worker run` share.

## Every item passes one line of stages

```text
land → parse → structure → contents → sections → scan → scan judge → topics → quality gate → side → read → note → model read → deliver
```

Only a memo or a typed note passes the topics stage, and neither passes a quality gate.
`audio-whisper` parses a memo's recording, one unit per segment of speech, in the heavy slot
group. `markdown-sections` parses a note, one unit per heading. Each capture's scan then queues
`topics`. That stage's answer splits the capture into runs of units, each with a guess at its
label and its mood, which its `topics` row keeps. Its prompt quotes, as examples, the parts that
a person sorted whose text is most like the capture's, as DSPy's `KNNFewShot` picks its
demonstrations. The claim reads them from `sorted_parts`, a full-text index ranked by `ts_rank`
over a bounded set of the capture's words. serve lands each run as a topic, an item of the owner's under
`<capture key>#<n>` with the capture as its parent. Each topic takes a sighting from each of the capture's connectors, with
that sighting's tags and context, and a parse of its units, and passes the line from its scan on.
So a labeled capture's topic takes its label at the tag rung. The capture itself reads `split`
once its topics land, and routes nothing of its own. A capture that a tag, a rule or a person
placed whole never splits, so its task is never queued, and a claim withdraws one that a retry
queued.

A PDF's structure, contents and sections run beside its scan, and only a PDF passes them. Only a
PDF of `sections.WholeFilePages` pages or more whose outline gives it no sections passes the
contents stage. A PDF whose profile is code-heavy and math-light takes a second parse, by
Docling, which its structure queues and which writes beside `pdf-text`'s. A video's parse reads
ypl's captions. Where the video has no caption track, that parse ends `deferred`, which the parse
condition reads as Unknown, so nothing after the parse runs on the description alone. The write
that ends it queues the Whisper parse, which writes beside it. `extract.AfterParse` routes that
write on the parse's own output, so a deferral queues the Whisper parse and a done parse queues
the scan. Once no parse task is open and one failed, a deferral reads False. Sections and contents
read `pdf-text`'s parse alone, and a delivery reads none. Every other reader reads the item's
reading parse: the newest done parse by an extractor that `store.PreferParse` registered, such as
Docling, and the newest done parse otherwise.

- **Each stage writes its own record, and an item's phase is derived from which records exist.** A
  tag, a rule or a person can settle an item before the quality gate reads it, and a model stage
  can wait while later model-free work runs elsewhere. A
  single status column would misread both. Kubernetes derives status from conditions for the same
  reason.
- **The store keeps the derived phase on the item's row, so the outbox ships it.** Before
  `Store.Update` commits, it settles the phase of each item whose rows the write stamped, as
  `ItemRecords.Phase` decides it. `serve` settles every item's once it listens, so a release that
  changes `Phase` ships each item it moves. A stage extends `Phase` and writes no phase of its own, and a reader
  of the records counts by the shipped phase rather than deriving it again.
- **A stage that needs a model never holds up a model-free one.** Landing, parsing, scanning, rules
  and deliveries run whatever the model budget. An item waits only at a model stage, and a waiting
  item holds no worker slot.
- **A rule placed before the model always wins over it.** A tag or a routing rule decides first.
  The quality gate answers the item too, so its connector's family earns trust from every
  answer, and the rule's placement stands. The model drops an item only above a high confidence.
- **No model reads an outsider's flagged text before the scan judge clears it.** The scan's rules
  match attacks with high recall, and ordinary writing about software and AI too. So the judge
  reads each flagged span in the text around it, and answers whether it addresses the item's
  machine reader or is the item's own subject matter. The side gate waits on
  `store.ScanCleared`, and so does each model stage that `store.WaitsOnScanJudge` names. Such a
  stage checks it when it queues a task, and the claim checks it again through
  `scanjudge.AdmitReader`. So when a reader's task was queued before the judge answered, the task
  waits at its claim. The note and the model read follow a side decision. That decision waited on
  the judge already. The owner's words, and
  an item with no threat finding, need no judge. An item that holds a passage aimed at its reader
  waits in review as `aimed-at-reader`, ahead of every tag and rule. Its quality task is
  withdrawn, and it takes no critique. Review shows each held passage with the judge's reason. It
  shows no answer that a model wrote after reading the item. A person's placement releases the
  item. Once an item's side is settled, its scan queues no judge. A person's placement settles
  it, as a push that names its destination does. A tag or a rule settles it too. A judgment
  covers one scan, under one version of its kind, so a scan by new rules is judged again.
- **The quality gate never reads the owner's own words.** It judges what an outsider wrote, so
  `store.Item.SkipsQualityGate` names each item in the owner's zone, and no scan queues its task.
  The topics stage guesses a part's label, but the guess never places the part or marks it. Where
  no tag or rule places it, the item waits in review as `owners-words`. A failed quality task stays `no-guess`, whatever the connector declares.
- **A rule that a person accepted is a row of `routing_rules`, and a hand-written one stays in
  the declaration set.** `AcceptRule` and `RetireRule` append a version through `PUT
  /api/v1/routing-rules/{name}` and its retire route, under `ingestion.routing-rules.write`. The
  rule rung reads each one in force after every declared rule. A block drops what it matches and
  keeps its row. Its `review_share` waits in review as `rule-would-hide` instead, by a seeded draw
  over the rule's name and the item's key, so a wrong rule shows itself and a replay draws the
  same items. Each write reopens the rule's own drops and drawn reviews, so they follow its newest
  version, and a retire brings them back to the rungs below. A rule never weighs in the review
  tab's order.
- **An accepted rule and the declaration set are checked against each other in both
  directions.** `connectors.Set.AcceptedRuleProblems` is the one check, run by `AcceptRule`
  against the set in force. `connectors.Apply` runs it in its write over each rule in force against
  the incoming set. It refuses any set that declares an accepted rule's name, retired ones
  included, so `rule:<name>` names one rule.
- **The gate hides a drop only where every family of the item has earned it.** A family is one
  connector under one prompt version, answered by one model at one effort, and declared as an
  `earnedtrust.Family`. A new model or effort earns its own trust from rung 0. Its standing is what
  earnedtrust reads from the family's `gate_trust_decisions` and its promotion, and `gate_trust`
  caches it. Each family starts on rung 0, which shows every drop in review. A person's
  agreements with its drops and one promote climb it, and any disagreement returns it to rung 0.
- **A drop is soft.** The item keeps its row and its one-line idea, and a person can still send it
  to a model read.
- **A model drafts the note where no person wrote one.** A read by a model answers a note: the
  questions it should answer and why the item was saved. Where the read carries no person's note,
  the note stage drafts one from the title, the URL and the opening of the reading parse. Where a
  person placed the item, the draft becomes the read's note at any confidence, so an item never
  returns to the person who placed it. Where a tag or a rule placed it, a draft at or above
  `[note] floor` becomes the read's note. Below it, the item waits in review as `note-unclear`,
  showing the draft's summary, relation and idea. A person's note replaces the
  draft, and a placement with no note takes it. A draft never reaches a decision's note, because a
  model wrote it over outsider text. The model read quotes it under its own heading, as questions
  that are not the owner's. Sometimes a draft over an older parse decided the read. Once the gate
  answers over the new reading parse, `route.RedraftAfterAnswer` appends the side's read again
  and drafts the note over that parse. When a connector's `read_rule` decides a model read and the
  connector declares a `read_note`, the read takes that note as the owner's, so no draft runs.
- **A lens's context is the owner's current work, read through a registered reader.** A
  `[lens.<name>.context]` table names a reader that the build registers, and how a worker reaches
  its API. The note and the model read under that lens read the context beside the item, cached so a
  batch reads it once. With no reader opened, each stage runs without a context. A read that
  fails costs only the context, so the stage runs beside the last context read, or none.
- **Each of review's choices is a route.** articles, learning and watch deliver through
  their deliverers as is. suggestion reads the item by a model under the fleet lens. psyche
  only places it at psyche. No client opens a program after a placement. Archive keeps the record with no destination and read verdict
  `archive`, whose phase is `archived`, and writes the read mark. An archive labels no side for
  the gate's agreement or its prompt's misses. Drop drops it, and a drop for low quality writes
  the low-quality mark. A service's token writes either mark only where it holds
  `ingestion.marks.write`, because a mark against a drop raises the trust that hides drops. A
  read decision of verdict `shelf` that no opening followed waits in review as `shelved`, and a
  learning sort that the gate did not pass as `learning-refused`.
- **The owner's words sort by label, beside the topics stage's guess.** Under a set that declares
  a capture label, review's choices bind only on an outsider's item. On the owner's, each capture
  label of the set in force binds its declared key in uppercase, and `route.ChooseLabel` places the item on the label's destination,
  read as is. So the `fleet` label places a part on `fleet-captures`, while `suggestion` places an
  outsider's item on the fleet side's default. Each mark's key toggles the mark, and the sort sends
  it in the side decision's `marks`. That decision keeps the label in `sorted_label`, and on a
  capture's part the guess in `guessed_label`, so a sort is a decision whose `guessed_label` is
  set. The write that appends a person's side decision on a part replaces its `sorted_parts` row,
  which the next split's prompt quotes. The card counts how often the guess matched the newest
  sorts, and no `earnedtrust` family reads them.
- **A choice may carry a person's rating from 1 to 5, with a reason.** The decision's write
  appends it to `ratings`. The score's mark replaces the choice's own word to the gate: its mark,
  or a placement's disagreement with the gate's drop. `route.BandOf` reads the score. 1 or 2
  writes `low-quality`, 4 or 5 writes `read`, and 3 writes none. When a choice repeats the
  item's newest decisions, `route.rateRepeat` appends the rating with no mark. `accuracy` takes
  the label's quality from the item's newest rating.
- **The critique and the comments' read sit on no item's line.** A person's ask on the review
  card queues each one. No item takes a critique unasked, because many items leave review
  without one being read. The write that moves an item out of review withdraws its queued
  critique.
- **The hand-over sits on no item's line.** It sends what the item's records hold once its
  outcome is placed, archived or dropped, so it moves no phase and no placement withdraws it.
  The content library keeps the newest revision it took and refuses an older one, so a task
  that runs late sends the item as the store holds it then. `route.ListOf` names the library's
  list that a placed item goes on: its destination's `capture_label` list, else the list its
  name gives, as review's articles and psyche choices name theirs. Each declared mark that the
  item carries adds the mark's list. The item's marks are its sightings' tags, unless a decision
  names marks. Then the newest such decision's `marks` take their place. A dropped or archived
  item goes on no list. The hand-over types a `note/` item, and each of its parts, as a note.
  Where an item's parse failed and none is done, the hand-over sends a `text-not-read`
  annotation that says why.
- **serve alone decides whether an original goes to the library whole.** `handover.originalOf`
  is the one place that decides. Up to `MaxOriginalBytes`, an original with no home goes as
  bytes, and so does one below a root that `[serve] homes_handed_over_whole` names. The body
  still names its home, because the library's decoder refuses an unknown field. serve answers
  each body with `Hand-Over-Original: bytes` or `place`, and the worker reads that header alone.
  `handover.Digest` covers the choice, so a root that joins the list makes each item below it
  due to `hand-over send --changed`. serve's blob route answers `blob_bytes_missing` only where
  a live home's file holds other bytes, or is absent from a root that lists files. A home that it
  could not read answers 503 `blob_home_unread`, which the worker tries again.
- **`ingestion push` starts no model stage.** A push of an item that the service holds starts no
  stage. A push of a new link lands it as the person's, placed at psyche, or with `--to articles`
  on the articles destination, and read as is, so only its parse, its scan and its hand-over run.
  psyche's relate is its only model call. Only a person runs it, on the machine where psyche runs,
  once the content library holds the item. psyche reads the item there by its key, and nothing in
  the service calls psyche.
- **The browser tab button pushes each tab's link as the person, through the CLI.** A browser
  starts `ingestion` as its native messaging host, with the extension's origin as the one
  argument. `runBare` hands that start to `browsertabs.Serve`. The host pushes under the CLI's own
  login, so the extension holds no secret and each push is the person's. It names no
  destination, so the gates place each item.
- **The host keeps the extension current, so an update needs no step from the person.** Before
  it serves, the host brings the extension's files to its own copy, in the directory that install
  recorded, else the default one. Its answer names the version that the directory then holds,
  and why a refresh failed. The extension reloads at that version once the press's tabs are
  handled, and shows a failed refresh's reason instead. The answer's schema keeps `extension_version` in
  every later version. So when an extension cannot read the rest of a newer answer, it still reloads into a copy that
  can.
- **A pushed link lands only where an extractor reads it at its source, or fetches its page.**
  `youtube-captions` reads a YouTube video's link through ypl. Any other link that keys as a `url`
  lands as `text/html` with no bytes. Its `article-trafilatura` parse on the worker then GETs the
  page through `publicweb`, and serve keeps the page as the item's bytes. When the page is a PDF,
  the item becomes a PDF, and `pdf-text` parses it. The service stores only what it fetched
  itself. The push route refuses any other link before it writes. The item lands
  under the URL that its source names it by. Whichever connector lands it first, its URL is the
  same. When a feed's entry links the same page, the entry adds a sighting to the one item.
- **A pushed page's GET runs in its parse on the worker, never in serve's request.** serve is the
  store's one writer, so it sends no request to an outsider's site. `deploy/` lists each one's
  egress. The push answers without waiting on the site. When the page refuses the GET, the parse
  fails with the refusal, and the item's progress shows it. A refusal that may clear, such as a
  503, queues the parse again until its claims reach `extract.ReadAttempts`. When a feed's entry
  later lands the page's content, the failed parse queues again and reads it. When a feed's
  entry lands the page while the parse GETs it, the parse keeps nothing and runs again over the
  feed's bytes.
- **The push route tells a memo from a link by the body's opening.** An iPhone Shortcut sends a
  file's bytes under a Content-Type that it does not choose. So the route reads the first bytes.
  It reads a `{` as JSON: a link's `url`, a typed note's `text`, or a Reddit thread's
  `reddit_export`. `server.SniffMemo` reads an
  M4A, MP3 or WAV header as a memo. Any other body
  answers 415 `media_not_read` before anything is stored. A memo's key, `memo/<hash>`, hashes the
  caller and the `Idempotency-Key`, so a retry lands on the first attempt's item. The route
  streams the recording to the blob store, and fingerprints the connector and the recording
  alone. So a re-share replays, however it spells `recorded_at`. A note's key, `note/<hash>`,
  hashes the same pair, and the note lands as the owner's `text/markdown`.
- **A pushed Reddit thread lands as a drop of its export lands, in the push's one write.**
  Reddit answers a thread's JSON only to a signed-in page, so a client reads the thread and
  pushes the bookmarklet's export whole as `reddit_export`. `redditexport.OneThread` refuses an
  export that carries other than one save with its thread. `redditexport.Prepare` puts the
  export's bytes and the save's in the blob store, and `Prepared.LandIn` lands both in the write that
  keeps the answer under its key. The label, the marks and the context land on the save's
  sighting alone, so the export routes nothing. A save keeps its first bytes, so a thread whose
  held save carries none answers 409 `save_held_without_thread` rather than drop the thread.
  `redditexport.Sent` carries the export as sent. Its published schema is `redditexport.Pushed`,
  which names what the route reads and leaves the rest open.
- **A capture's label rides as a tag, and the declaration set owns the labels.** Every push may
  carry a label, marks and a context. The label and each mark land as tags on the sighting, so
  `connectors.Set.Tagged` matches a label against each destination's `capture_label` name, and
  the tag rung places the capture. An undeclared label lands its tag, and its item waits in
  review, so a client that read an older label list strands nothing. The fingerprint names the
  label and the marks. The context lands whole in `sightings.context`. `GET
  /api/v1/captures/labels` serves each label and mark from the set in force, under the push
  scope, so a client's menu needs no release.
- **A desk holds every capture before its push, and sends it again until ingestion answers.**
  `ingestion captures` keeps each typed note, link and take in `deskcapture`'s store under the
  Idempotency-Key that every push of it carries, so a push whose answer was lost lands once. A
  4xx that names the capture marks it refused, and a bare send passes it. `captures held send
  <id>` clears the refusal, and `held drop <id>` removes the capture. A 401, 403, 408, 429, 5xx
  or no answer leaves it held. So do `connector_not_found` and `connector_mode`, which name the
  declaration set rather than the capture. Each capture records the server it was held for, and
  a bare send passes one held for another server. A take records through ffmpeg in a session of
  its own, so it outlives its window, and its ffmpeg holds a lock that `captures status` reads.
  `stop` frees that lock once ffmpeg ends, before its push. A fleet capture's screenshot ships
  through fleet before its push, and the push names its hash only where the ship sent it, so
  fleet's row never names a blob that ingestion lacks. fleet's ship exits 1 where its send failed
  or its scan did not finish, and a later ship may answer it. So on exit 1 the desk keeps the
  capture held with its screenshot. The next send ships it again. Any other failed ship costs only
  the screenshot. `unread` then names the screen as `not_shipped`.
- **A push-only destination takes a push's placement or the psyche choice's alone**, such as
  `psyche`, whose program a push hands the item to. No deliverer reaches it, so
  review's destinations leave it out, a placement that names it is refused, and no tag, rule or
  side default may name it.
- **Only the watch choice places an item on the `watch` destination**, because only it picks the
  playlist. The `ypl-watch` registration sets `Playlist`. Review leaves such a destination out.
  The service refuses a placement or a push that names it. No tag, rule or side default may name
  it.
- **One delivery adds the video to one playlist.** A watch is refused where the item's delivery
  holds another playlist.
- **A delivery writes through the destination's own API, and ingestion never queues a settled one
  again.** The destination keeps the item's key as its record's source key. A destination may
  later forget a record it held, so its own conflict answer cannot be the guard against a second
  copy. The `deliveries` row is that guard. It keeps the title, URL and source time that the item
  had when the delivery was first queued, and every attempt sends those, so a retry repeats the
  first request.
- **A capture for fleet files as a row of fleet's inbox, under a client of its own.** The
  `fleet-captures` deliverer takes only the owner's words. Its registration sets `Captures`, so
  its delivery keeps the item's reading parse, joined, and the newest context of its sightings.
  `Due` holds the delivery until a parse is done, and the parse's write queues it. Every attempt
  sends both, with one `Idempotency-Key` that hashes the item's key. It posts the context as it
  came, with the text beside it, as `fleet-svc-ingestion-captures`. ingestion imports no fleet
  package, because fleet's repo is private. So `deliver/testdata/inbox-capture.schema.json` is a
  byte copy of fleet's capture schema, under the `$id` that names fleet's file. The data catalog
  compares the copy with that file by its `$id`.
- **A deliverer that writes an item by its file reads its root in serve.** Its registration's
  `FilePath` names the items it writes by file, as learning names a PDF. serve reads `root` from
  its `[deliver.<name>]` table, as one of `[serve.homes]`. The deliverer takes such an item only
  with a live home below that root, and writes every other item by its link. The `deliveries` row
  keeps that home's path beside the title, because serve alone holds the homes and a worker reads
  none.
- **A book's chapter is delivered only once its book's delivery has settled.** The chapter is
  written as part of its book's record, so it waits until a record holds the book. Only a
  deliverer whose registration sets `Chapters` takes a chapter, and its `Takes` and `FilePath`
  never read one, because a chapter holds no bytes or home. The write that settles the book's
  delivery queues its chapters' deliveries, in their order, and so does a replay over the book. A
  refused book queues none. `serve` queues each undelivered chapter of a delivered book once it
  listens, so a book delivered before its deliverer wrote chapters needs no replay. The
  `deliveries` row keeps the book's record id and the chapter's pages from its newest sections, so
  a retry sends what the first attempt sent.
- **A book's chapters are described in one model call once its delivery settles at a deliverer
  that writes descriptions.** The `chapter-descriptions` stage sits on no item's line, so it moves
  no phase and holds back no delivery. Its prompt quotes each chapter's title, the headings inside
  it, and its opening pages of `pdf-text`'s parse. serve sets each description on its chapter's
  `deliveries` row. Each settled row then queues a `deliver-description` task. Each pending row
  queues one once it settles. That task writes the description where the record holds none, or
  still holds `description_written`, the text that ingestion last wrote there. A newer prompt's
  answer thus replaces ingestion's own text. A person's own description stays. An answer that
  leaves a chapter out fails, so a done answer describes every chapter. `items replay --stage
  chapter-descriptions` runs the stage over each delivered book that holds no done answer of the
  kind's version in force.
- **An item's source time is when its artifact was made at its source**, such as a Reddit post's
  creation. The hand-over sends it to the content library as `published_at`, beside the landing
  time as `arrived_at`. Reddit's saved listing holds no time of the save, so a save is
  dated by its post, the earliest it could have been saved. A source registers the reader of its
  bytes' time with `landing.RegisterSourceTime`, and `serve` fills each item that landed without
  one once it listens.

## The zone records who wrote the content, and the strictest sighting wins

Outsider-written text can carry instructions aimed at whatever model or person reads it next. The
zone tells every reader downstream which text that is.

- **`outside` marks outsider-written content**: a fetched page, a post, a comment, a transcript, a
  feed entry or a book. It stays `outside` when the owner shares the link. **`owner` marks the
  owner's own words**: a voice memo or typed text.
- **The zone names who wrote the content, never who handed it in.** A connector declares its
  content's default zone. The push route sets the zone by what the push carries. It lands a link
  `outside`, and a memo's recording or a typed note as `owner`, so a push connector declares no
  zone.
- **The strictest zone wins.** An item takes the strictest zone among its sightings. A child takes
  the stricter of its own zone and its parent's. A model's output takes its input's zone.
- **Trust in a publisher needs every sighting.** A connector declares `trusted_publisher` where
  its source publishes text that no stranger writes, such as a vendor's own documentation. An
  item skips the scan judge only where every connector that sighted it, or its parent, declares
  it. That is the opposite quantifier from `person_sorts`, so one stranger's sighting keeps the
  judge.
- **Each row ships whole, as one record.** The outbox ships every column of a row as one
  `ingestion.record`, the fields an outsider wrote included. The scan, the scrub and the judge
  decide what text the fleet takes in, so the warehouse stores it as it stores any fleet text.
  The item's `zone` column still says who wrote it.
- **An archive's channel like keeps the channel's id, never its title.** `route.Archive` writes
  the side decision's `liked_match` in a routing rule's match shape. It names the connector, the
  id's field and the id. Each source registers that field as its `ChannelID` role. The source
  assigns the id. Reddit names a subreddit by its
  name alone, so `redditexport` registers no id. A channel like on a save keeps no match.

## Every model call goes through the model port

`modelport` is the only package that reaches a model. A stage hands it a library kind, the kind's
inputs and its version, and gets back the structured answer.

- **The port has two adapters, and refuses with neither.**
  - `queue` posts the kind and its inputs to an HTTP dispatch service and reads the answer back.
  - `claude-cli` renders the kind from the library checkout, then runs `claude -p` on the host
    with the rendered prompt on stdin, under the argv that `modelport.ClaudeArgs` builds. That
    argv loads no settings, holds no tool, answers no permission prompt and keeps no session on
    disk. It passes `--safe-mode`, because without it
    the host's own instructions ride beside the prompt. It runs through `isolatedprocess`,
    inheriting only the variables that carry claude's own login. A call that the account's usage
    limit refused waits for the reset, and fails nothing.

  A model stage runs only where config names an adapter. With none named, the stage refuses, and
  the item waits there naming the missing setting. A stage never falls back to reaching a model
  some other way.
- **Each model stage holds only what its fleet agent grants.** `modelport.Request.Agent` names
  that agent. Where it is empty, the queue adapter dispatches under its default. A kind's
  dispatch names the kind, and fleet runs it under its row. The claude-cli adapter runs no agent.
  The stage's one write is its answer. serve keeps the answer on the item's row.
- **Every model stage dispatches a kind from the fleet library.** The library holds each kind's
  template, answer schema and model and effort, with golden records and a rubric where the kind
  has them, so every app that calls a kind calls one prompt. A kind's version is the library's digest of its expanded
  template. The claim hands the task the version that the newest `kinds-refresh` stored, and the
  output records it. Under the queue adapter, where the store holds no version of the kind, the
  task waits for the next refresh and spends no attempt, until `modelstage.KindWaitCeiling`
  fails it. Each stage's copy of the answer schema checks the answer that it keeps. Each stage
  registers its kinds with `store.RegisterKindStage`, each with its embedded version and its
  first library version. `store.CanonicalVersion` counts those two as one version, so the due
  checks, gate trust, accuracy and proposal misses read answers of both as one family.
- **The critique's category may be a fallback, and its kept answer says so.** `CategoryOf`
  takes the gate's `category` where its newest answer names one. It gives `minimal` below
  quality 2 and `informational` otherwise. The kept critique records that pick as
  `category_basis`: `judge`, `low-quality` or `none-named`.
- **Each stage's prompt lives in the library, and its answer type lives in ingestion.** Beside the
  stage's code sit its answer type and a byte copy of its kind's answer schema and declared
  inputs, which `modelstage.KindCopy` checks each answer and each set of inputs against.
  `modelstage`'s suite holds each copy to the library's checkout. Each output records the kind's
  version beside it, so a new version replays over what is already landed. A schema's matched
  names, such as the side and the destinations, are enums that ingestion writes, never values
  taken from the text. Each template that quotes outsider text fences it between two lines that
  carry the code that the library's renderer fills, and ingestion sends no code.
- **A note's draft and a model read run one kind per lens.** Each lens is a definition of its
  row, `ingestion.note.draft.<lens>` or `ingestion.suggestion.write.<lens>`, with a version of its
  own. The claim names the kind of the read decision's lens, and the output keeps the kind's
  version as its `lens_version`. A new version of one lens's kind makes only that lens's answers
  due. The dispatch's Idempotency-Key names the lens.
- **Each model stage's answer names the parse that its prompt quoted.** The answer counts only
  while its stage still quotes that parse. The store's table of model stages, `modelStageQuotes`,
  declares the parse that each one quotes: the reading parse unless it names an extractor. The
  claim names that parse on the task as `parse`. The stage reads it through
  `worker.Client.QuotedParse`, and the output keeps it in `input_producer` and `input_version`.
  serve names it on a report that names none, as a worker of an older build sends.
  `store.ReadsQuotedParse` decides whether a stored answer is current, and every model stage's
  replay asks it. On the worker, `own` in `modelstage` keeps only an output over the parse that
  the claim named. So a parse at a new extractor version makes each answer over the older parse
  due again. The call over the new parse waits beside the done answer in `output_replacements`.
  The done answer stays the item's answer until the call answers. The first open at the
  generation that records inputs gives each stored answer that names no parse the parse its stage
  quotes.
- **A model stage dispatches once, through `modelstage`.** `modelport.Request.IdempotencyKey`
  builds its idempotency key and names each part. The key carries the parse, because a dispatch
  service may answer an old key with the run over the old text. A weekly draft has no item, so
  its task names its proposal. It stores the dispatch id
  in the same write that ends the worker's lease. A task whose lease lapsed reads the run it
  already started, rather than paying for a second. So does a task whose answer a later step
  could not keep yet, such as a failed read of the parse that the topics split. A run that
  failed dispatches again only once `tasks retry` queues its task, under a key that also names
  the failed dispatch, because a dispatch service may answer the old key with the failed run.

## The service is the one writer, and a worker does the heavy work

- **`ingestion serve` is the single writer**, run as a Deployment of one that Recreate replaces.
  It holds the store and the blob store, serves the API, schedules polls, runs the cheap stages
  and ships the outbox. Before it opens the store, it takes the store's server lock, a Postgres
  session advisory lock on a connection of its own. A second serve, such as the replacement of
  a pod deleted by hand, waits on the lock and names its holder. Recreate orders pods only
  during a rollout, so the lock is what keeps serve to one process. A serve whose lock's
  connection ends exits, because Postgres has let the lock go.
- **Every process that opens the store waits a minute for its server**, trying once a second,
  each try for 5 seconds. `store.Open` and `store.Migrate` share that wait. It retries only a
  server that is not up yet, so a refused password or a missing database fails at once.
- **The blob store is the S3 bucket that `[serve.blobs] bucket` names, or else a volume.**
  `blobbucket` reaches the bucket through aws-sdk-go-v2, with the SDK's default checksums and
  path-style addressing. Each put names the bytes' SHA-256, so the store refuses other bytes. A
  write spools to the temporary directory first, because the hash names the object.
  `volume_fallback` reads a blob that the bucket lacks from the volume, until `blobs
  copy-to-bucket` has put every one there. A read that the bucket cannot answer still reads the
  volume and each live home. The release's serve mounts no volume, so it names a bucket and no
  fallback.
- **`ingestion worker run` runs the same image as a Deployment.** It leases tasks by capability
  under a fencing token. It reads and writes bytes through the service's blob routes, so a heavy
  extractor never shares memory with the writer. This is the external task pattern that Camunda
  uses.
- **An extractor whose library is Python runs as a program through `isolatedprocess`.** The
  image installs each one in `extract.ProgramDir`, and `extract.Program` registers it. A desk
  runs its transcriber from the release archive instead. A program reads the item's bytes on
  stdin and writes one `{"label", "text"}` line per unit on stdout. A transcriber writes its
  transcript's info line, then one segment a line, which `extract.Transcribe` reads. Each runs
  through `isolatedprocess` alone, as `yr` does, whose environment carries none of the worker's
  secrets, because the program reads outsider bytes. The worker marks itself undumpable for the
  same reason, so the program cannot read the worker's environment through `/proc`.
- **A video's extractors read through ypl, because a video's item holds no bytes.** A source
  registers such an extractor in its `sources.Registration`, and the worker opens it on the
  source's client. The Whisper extractor streams ypl's audio into `audio-whisper`, which runs
  through `isolatedprocess` as every program does.
- **Each delivery and each model run for an item carries the item's flow.** The item's `flow_id`
  is a W3C trace id. The claim hands it to the task as `flow_id`. `deliver.Handler` and the model
  stage's handler each run in the context that `itemflow.Join` builds. Each service client of
  `worker run` writes that context through goclikit's `TraceForwardingTransport`. So each request
  sends `traceparent` as `00-<flow_id>-<span>-01`, under one new span per run. Its `baggage` names
  the item's key as `ingestion.item.key`, beside any member that the context already carries.
  Neither header goes out through `publicweb`, or through a source that signs in as a person.
- **A source's metrics are read again by a task of their own, never by a poll.** A capture's
  save has left its playlist once it lands, and a poll's arrival of an item queues a delete
  for a connector that deletes after landing. So serve queues one `refresh-metrics` task a day
  per source, and the claim hands it the keys of the items in review that the source's
  connectors sighted, as they stand then. The task's subject is its source, the `source`
  column of `tasks`. serve writes the metrics onto those sightings alone in the write that
  ends the lease, however the read ended. It stamps them read in `metrics_read_ts` and leaves
  `last_seen_ts`, the last arrival, as it is. A retry's claim hands over only the keys that no
  read took since the task was queued.
- **Docling and Whisper share the slot group `heavy`, whose default `extract.SlotGroups` holds.**
  Each holds gigabytes, so a worker runs one of their parses at a time and leaves its other slots
  to every other stage. A grouped extractor sets no `SlotLimit` of its own. A `[worker.slot_limits]`
  key names a group or an ungrouped capability, and the claim bounds a group's capabilities
  together. A group with one capability on a worker travels as that capability's bound, so a
  service that reads no slot group still answers the claim.
- **A retry that waits on the far end spends no attempt.** A handler sets `worker.Result.Wait` where
  the far end asked for the wait, and a stopping worker sets it on each task it hands back. The
  store takes that claim back off `attempts` and stamps `waiting_since_ts`. The next claim answers
  `waited_seconds`, so a handler can cap a far end's total wait, as `extract.ReadWaitCeiling`
  does.
- **A worker's `[worker.claim_after]` holds a capability's tasks back, so a worker that names
  none, such as a desk's, leases them first.** The table names how long a task of a capability
  waits from its `created_ts` before that worker leases it. A desk runs `ingestion worker run`
  from the release archive, under a client of its own, with `[worker] capabilities` listing
  what it leases. It registers only those handlers. Its `[worker.whisper] command` runs a
  transcriber outside the image, such as `audio-whisper-mlx` on a Mac's GPU. The worker reads
  that program's `--describe` once at start and versions each parse by the engine, its library,
  the model, a digest of every pin and ffmpeg's version, so a desk's transcript writes beside
  the image's. A worker that lists `capabilities` declines a task whose run failed, rather than
  failing it. The decline gives the claim's attempt back, as a wait does, and records the caller
  in the task's `declined_by`. No later claim by that client leases the task, so another
  client's worker takes it once that worker's own wait has passed. `ingestion tasks retry` on a
  declined task empties `declined_by` and leaves the task queued in its place.
- **The scan runs `yr` from the worker image over a parse's units, joined as the parse's text
  joins them.** It scans the text as written and again as ATR's engine normalizes it: NFKC, no
  zero-width or bidirectional controls, homoglyphs folded to Latin. Each view lowers the case of
  every letter outside ASCII, because YARA-X folds only ASCII's. Each finding maps back to the
  text as written. `release/download-atr-rules` pins Agent Threat Rules to a commit, and
  `release/install-tools` pins `yr`. The image build runs `scan/build-rules`, which keeps a
  converted rule only where `yr` compiles it and it passes its own examples, and counts each drop
  by reason. Ingestion's own rules in `scan/ingestion-rules/` take ATR's shape and are written in
  YARA-X's regex dialect. A scan's version is the rules' version and the parse it read, so a new
  rule set replays beside the old, and each parse keeps its own scan. A finding never drops an
  item.
- **A parse's units are rows of `parse_units`, one per unit.** The parse's `outputs` row holds no
  text. Its whole text is the units joined by a blank line, which `store.JoinUnits` alone writes.
  The write that stores a done parse's units scrubs them first, with `store.ScrubHidden`. It
  removes what `ingestion.hidden-unicode` finds, and a yr test in `scan` holds the two to the
  rule's examples. The parse's output counts them in `hidden_characters_removed`. So no reader
  sees the characters that the rule flags.
  A done output is kept against a later one that is not done, so a failed rerun fails only its
  task.
- **Each route's row in `server/routes.go` declares what a repeat does.** The CLI's sender reads
  the row to decide a retry, and sets the `Idempotency-Key` of a keyed route itself. A keyed
  route's retry answers 200 with the stored answer, so the document declares 200 on every keyed
  route.
- **Every route is a row of `routeTable`, and `Router.Handle` refuses one that is not.** A row
  names its types, or says in `Untyped` why the document leaves it out. A handler reads its query
  through `readQuery` and its body through `decode`, and each panics on a type that the row does
  not name. A change to a typed row's types changes `openapi.json`. forge's `openapi-breaking`
  hook refuses a change that breaks a reader, by `oasdiff breaking --fail-on ERR` against the
  base, at each commit and in CI's hooks job.
- **A blob that no item names is kept for its owner.** A blob write's `Blob-Owner` header names the
  record outside ingestion whose file the bytes are, such as `capture/<id>` for the screenshot of a
  fleet capture. The owner is a row of `blob_owners`, which keeps the blob out of the unpaired
  report. The blob route's row names a second scope as its `NarrowScope`,
  `ingestion.captures.read`. A service that holds it and not the route's `Scope` reads only a blob
  that a capture owns. Any other hash answers `blob_not_found`, so the answer never says that the
  store holds it.
- **Every program starts through one of two doors.** A program that ingestion runs over outsider
  bytes, such as `yr` or an extractor, starts through `isolatedprocess`. It inherits no secret
  but a login that it names. A program that needs the person's own login or settings starts
  through `localprogram`. psyche and the review tab's claude are two, because the person hands an
  item to them. The one exception is `github.com/pkg/browser`, which opens the person's browser
  from `cmd/auth.go` and `cmd/tui.go`.
- **A CLI command whose server gave no answer exits 4**, and does nothing locally.
- **A command prints the service's strings for a person through `printStripped`.** An outsider
  wrote each title, so it can carry a sequence that a terminal obeys. `--json` prints the answer
  as it came, because its encoding escapes each control character.

## Testing

`task test` runs `go test ./...`, the whole suite, which is also what CI runs. The commit hook runs
`go test -short ./...`, so a slow test checks `testing.Short()` and skips. A new test pins behavior
that a user reaches and no other test already pins.

A test that opens a store takes it from `storetest`, on a database of its own. That database is
a copy of one template that the owner role migrated, and the test logs in as the app role with
the cluster's grants. The server is the one `TEST_DATABASE_URL` names, logged in as its
superuser. Without it, testcontainers starts the cluster's `postgres:16.16-alpine`, pinned by
digest, and a short run skips each such test instead.

A test that runs `yr` carries the `yr` build tag, and `validate.yml` runs those tests with the
pinned `yr` over the ATR-shaped rules in `scan/testdata/atr`. Its `image` job builds the
Dockerfile and runs `yr` in the image over a known post. Each test that reads real outsider text
takes its directory from an environment variable and skips without it, and it reports counts and
rule ids alone.

The tab button's test drives the Chromium-family browser that `INGESTION_TEST_BROWSER` names,
headless on a scratch profile, and skips without it. The browser starts the test binary itself as
the native messaging host.

The take's scenario, whose name carries `Recorded`, records a generated tone through the ffmpeg on
PATH, and skips without one. `release/install-tools <dir> ffmpeg` installs the pinned build.

## Releasing

A push to `main` runs `release.yml`. It validates through `validate.yml`, then go-semantic-release
tags a version from the conventional-commit types, and goreleaser builds linux and darwin archives
for it. `allow-initial-development-versions` holds the major at 0. Drop that input once the API is
settled enough to promise compatibility. Each archive carries `extract/programs/`, each
`release/python-requirements*.txt` and each `release/download-whisper-model*` beside the binary,
at their repo paths, so a desk builds its transcriber's venv and model from the release it runs.

A push that cut a version also builds the image `ghcr.io/datapointchris/ingestion:<version>`. It
then pushes `deploy/` as the OCI artifact `ghcr.io/datapointchris/ingestion/manifests:<version>`,
with that image pinned by digest, and signs both with cosign. `release/pin-manifests` writes the
pinned copy, and `release/install-tools` installs each tool it names at a pinned SHA-256.

The client releases on a tag stream of its own, `client/vX.Y.Z`, because the module proxy serves
`client/`'s module only from a tag under that prefix. `release/resolve-version` names the next
tag with svu, from the conventional commits under `client/`. `release/publish-github-release`
publishes the tag's GitHub release. That release never takes Latest from the CLI's.

## Never write the breaking-change trailer in a commit message

Those words cut a major once the repo is past 0.x. A major on a Go module with no `/vN` path is an
outage, because `go install …@latest` stops seeing the tag. The analyzer matches the words
anywhere in the message, so a commit that only discusses them cuts one too. Call it "that marker".
