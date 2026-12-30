// Package store holds ingestion's store in Postgres: every item, its
// sightings, its bytes' records, each stage's outputs and decisions, its
// deliveries, the task leases and the connector cursors.
//
// The schema is the goose migrations in migrations/, which `ingestion store
// migrate` applies as the database's owner. Every query whose shape is fixed
// is a sqlc query in queries/, which sqlc checks against those migrations as
// it generates. Two statements run over every table that Tables declares,
// which no fixed query can name: the outbox's walk past a table's mark,
// through ReadRows, and the read of the items that a write touched. Open holds
// Tables to the schema, so either fails at start rather than at a write.
//
// Every write runs through Update, one at a time, under a lock that Postgres
// holds for the write's transaction. Each write is stamped later than every
// write before it, so the outbox reads each table in commit order by stamp.
// Update also settles the phase of each item the write touched, on the item's
// row, so the outbox ships the phase that ItemRecords.Phase decides.
package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/datapointchris/ingestion/store/queries"
)

// StampLayout is how every table writes an instant: RFC 3339 in UTC at a fixed
// width, so the text sorts as it reads.
const StampLayout = "2006-01-02T15:04:05.000Z"

// poolConnections bounds the connections that reads and the one writer hold
// at once.
const poolConnections = 8

// writeLock is the key of the advisory lock that each write's transaction
// holds, so writes run one at a time in every process that opens the store.
const writeLock int64 = 0x696e67657374

// Store is the open database.
type Store struct {
	pool  *pgxpool.Pool
	q     *queries.Queries
	clock func() time.Time

	// itemColumns names each logged table's column that names an item.
	itemColumns []itemColumn
	// phasesSettled says that SettlePhases settled every item's stored phase
	// under this build's Phase, which every write keeps current after.
	phasesSettled atomic.Bool
	// phaseMove runs in each write that moves an item's phase, and is nil
	// where no option set it.
	phaseMove PhaseMove
	// settled runs in each write on each item that the write touched, and is
	// nil where no option set it.
	settled Settled

	// writer holds one write at a time in this process, so a write waits here
	// rather than holding a connection while it waits on the lock.
	writer sync.Mutex
	mu     sync.Mutex
	// last is the newest stamp taken, so the next is later.
	last time.Time
}

// Option changes how Open opens the store.
type Option func(*Store)

// WithClock reads now from clock rather than the system's, for a test that
// moves time past a lease.
func WithClock(clock func() time.Time) Option {
	return func(s *Store) { s.clock = clock }
}

// Open opens the database at url, which names the role that serve logs in as,
// once its server answers, and checks that its schema is the one this build's
// migrations make: every migration applied, each table that Tables declares
// with its key and its guards, and no table that neither Tables nor unlogged
// names. It rebuilds each derived index that holds no row while its sources
// hold some, such as after a load of the store's rows.
func Open(ctx context.Context, url string, options ...Option) (*Store, error) {
	if err := waitForServer(ctx, url); err != nil {
		return nil, err
	}
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("read the store's address: %w", err)
	}
	config.MaxConns = poolConnections
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("open the store: %w", err)
	}
	s := &Store{pool: pool, q: queries.New(pool), clock: time.Now}
	for _, o := range options {
		o(s)
	}
	if err := s.check(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	for _, index := range derived {
		if err := s.buildDerived(ctx, index); err != nil {
			pool.Close()
			return nil, fmt.Errorf("rebuild %s: %w", index.name, err)
		}
	}
	return s, nil
}

// check refuses a database whose schema is not the one Tables declares: one
// that lacks a migration this build holds, a table that Tables declares and
// the schema lacks, a key or a guard that differs from the declaration, and a
// table that neither Tables, unlogged nor derived names, which would sit
// unguarded and never ship. A migration newer than this build is allowed, so a
// release reverted after a later one migrated the store keeps its columns and
// its tables. Such a store's undeclared tables are the later release's, which
// guards and ships them, so this build leaves them as they are.
func (s *Store) check(ctx context.Context) error {
	holds, err := s.q.HoldsMigrations(ctx)
	if err != nil {
		return fmt.Errorf("read the store's schema: %w", err)
	}
	if !holds {
		return errors.New("the store's database holds no migration, so `ingestion store migrate` applies them as its owner")
	}
	applied, newest, err := migrationVersions(ctx, s.pool)
	if err != nil {
		return fmt.Errorf("read the store's migrations, which `ingestion store migrate` applies as the database's owner: %w", err)
	}
	if applied < newest {
		return fmt.Errorf("the store's database holds migration %d of %d, so `ingestion store migrate` applies the rest as its owner", applied, newest)
	}
	tables, err := s.q.TablesInSchema(ctx)
	if err != nil {
		return fmt.Errorf("list the store's tables: %w", err)
	}
	for _, name := range tables {
		_, logged := TableNamed(name)
		isDerived := slices.ContainsFunc(derived, func(d derivedIndex) bool { return d.name == name })
		if !logged && !isDerived && !slices.Contains(unlogged, name) && applied == newest {
			return fmt.Errorf("the store holds table %s, which store.Tables does not declare and unlogged does not name", name)
		}
	}
	keys, err := s.q.PrimaryKeys(ctx)
	if err != nil {
		return fmt.Errorf("read the store's keys: %w", err)
	}
	guards, err := s.q.TableGuards(ctx)
	if err != nil {
		return fmt.Errorf("read the store's guards: %w", err)
	}
	for _, t := range Tables {
		if !slices.Contains(tables, t.Name) {
			return fmt.Errorf("store.Tables declares %s, which the store's schema lacks", t.Name)
		}
		key := keyOf(keys, t.Name)
		if !slices.Equal(key, t.Key) {
			return fmt.Errorf("%s's primary key is (%s), and store.Tables declares its key as (%s)",
				t.Name, strings.Join(key, ", "), strings.Join(t.Key, ", "))
		}
		if err := checkGuards(t, guards); err != nil {
			return err
		}
	}
	for _, d := range derived {
		if !slices.Contains(tables, d.name) {
			return fmt.Errorf("store's derived declares %s, which the store's schema lacks", d.name)
		}
	}
	columns, err := s.q.TableColumns(ctx)
	if err != nil {
		return fmt.Errorf("read the store's columns: %w", err)
	}
	s.itemColumns = itemColumns(columns)
	return nil
}

// keyOf is table's primary key columns in their order, from keys.
func keyOf(keys []queries.PrimaryKeysRow, table string) []string {
	var key []string
	for _, k := range keys {
		if k.TableName == table {
			key = append(key, k.ColumnName)
		}
	}
	return key
}

// checkGuards refuses a table whose guards differ from what t declares: a
// trigger refusing a row stamped otherwise, on insert, naming t's stamp
// columns, and on update the same, or a refusal of any update where t is
// appended.
func checkGuards(t Table, guards []queries.TableGuardsRow) error {
	stamped := "EXECUTE FUNCTION refuse_row_stamped_otherwise('" + strings.Join(t.Stamp, "', '") + "')"
	want := map[string]string{t.Name + "_logged_inserts_stamped": "BEFORE INSERT FOR EACH ROW " + stamped}
	switch t.Writes {
	case Appends:
		want[t.Name+"_logged_appends_only"] = "BEFORE UPDATE FOR EACH ROW EXECUTE FUNCTION refuse_update_of_appended_row()"
	case Upserts:
		want[t.Name+"_logged_updates_stamped"] = "BEFORE UPDATE FOR EACH ROW " + stamped
	default:
		return fmt.Errorf("%s declares no way it is written", t.Name)
	}
	have := map[string]string{}
	for _, g := range guards {
		if g.TableName == t.Name {
			have[g.TriggerName] = g.Definition
		}
	}
	for name, call := range want {
		if have[name] != call {
			return fmt.Errorf("%s's guard %s runs %q, and store.Tables declares %q, so a migration guards the table as Tables declares it",
				t.Name, name, have[name], call)
		}
	}
	return nil
}

// buildDerived fills index whole where it holds no row, so a store whose rows
// a load copied in, which leaves each derived index out, reads it as a store
// that wrote those rows itself would.
func (s *Store) buildDerived(ctx context.Context, index derivedIndex) error {
	empty, err := index.empty(ctx, s.q)
	if err != nil || !empty {
		return err
	}
	return s.Update(ctx, func(tx *Tx) error { return index.rebuild(ctx, tx) })
}

// Close closes the pool.
func (s *Store) Close() error {
	s.pool.Close()
	return nil
}

// Reader is the pool, for a reader such as the outbox that walks a table past
// a mark.
func (s *Store) Reader() *pgxpool.Pool { return s.pool }

// snapshot begins a read-only transaction at repeatable read, so every query
// through it reads one committed state. A write that ends a task writes its
// outputs beside it, and a reader that queried each on its own could see one
// without the other. The caller ends it with rollback.
func (s *Store) snapshot(ctx context.Context) (pgx.Tx, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("begin a read: %w", err)
	}
	return tx, nil
}

// rollback ends tx, whether or not ctx is done.
func rollback(ctx context.Context, tx pgx.Tx) { _ = tx.Rollback(context.WithoutCancel(ctx)) }

// Ping says whether a read reaches the database.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Now is the store's clock.
func (s *Store) Now() time.Time { return s.clock() }

// stamp is now, or a millisecond past the newer of the last stamp this
// process took and committed, the newest that the store holds, where now is
// not later. So every write is stamped later than every write committed
// before it.
func (s *Store) stamp(committed string) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	if at, err := time.Parse(StampLayout, committed); err == nil && at.After(s.last) {
		s.last = at
	}
	at := s.clock().UTC().Truncate(time.Millisecond)
	if !at.After(s.last) {
		at = s.last.Add(time.Millisecond)
	}
	s.last = at
	return at
}

// Update runs fn inside one writing transaction, and commits what it wrote
// only where fn returns nil. Every row fn writes carries the transaction's
// stamp. Before it commits, it settles the phase of each item that fn touched.
// Writes run one at a time: each holds the store's write lock from its first
// statement to its commit.
func (s *Store) Update(ctx context.Context, fn func(*Tx) error) error {
	s.writer.Lock()
	defer s.writer.Unlock()
	pgTx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("begin a write: %w", err)
	}
	defer rollback(ctx, pgTx)
	q := queries.New(withoutNUL{pgTx})
	if err := q.HoldWriteLock(ctx, writeLock); err != nil {
		return fmt.Errorf("take the store's write lock: %w", err)
	}
	// The lock is held here, so every earlier write has committed its stamp.
	committed, err := q.WriteStamp(ctx)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("read the newest write's stamp: %w", err)
	}
	tx := &Tx{tx: pgTx, q: q, at: s.stamp(committed), phaseMove: s.phaseMove, settled: s.settled}
	if err := q.SetWriteStamp(ctx, tx.stamp()); err != nil {
		return fmt.Errorf("stamp a write: %w", err)
	}
	if err := fn(tx); err != nil {
		return err
	}
	if err := s.settleTouched(ctx, tx); err != nil {
		return err
	}
	if err := pgTx.Commit(ctx); err != nil {
		return fmt.Errorf("commit a write: %w", err)
	}
	return nil
}

// Stamp formats t as every table writes an instant.
func Stamp(t time.Time) string { return t.UTC().Format(StampLayout) }
