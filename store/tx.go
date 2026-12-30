package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/datapointchris/ingestion/store/queries"
)

// ErrNoItem is a write or read naming an item the store does not hold.
var ErrNoItem = errors.New("no such item")

// Tx is one writing transaction. Every row it writes carries its stamp.
type Tx struct {
	tx        pgx.Tx
	q         *queries.Queries
	at        time.Time
	phaseMove PhaseMove
	settled   Settled
}

// Now is the transaction's stamp, later than every write committed before it.
func (t *Tx) Now() time.Time { return t.at }

func (t *Tx) stamp() string { return Stamp(t.at) }

// Item reads the item under key as this write sees it, and false where the
// store holds none.
func (t *Tx) Item(ctx context.Context, key string) (Item, bool, error) {
	return fromRow[Item](t.q.ItemByKey(ctx, key))
}

// Children reads every item whose parent is key.
func (t *Tx) Children(ctx context.Context, key string) ([]Item, error) {
	return fromRows[Item](t.q.ItemChildren(ctx, &key))
}

// Sighting reads connector's sighting of the item under key, and false where
// the store holds none.
func (t *Tx) Sighting(ctx context.Context, key, connector string) (Sighting, bool, error) {
	return fromRow[Sighting](t.q.SightingOf(ctx, queries.SightingOfParams{ItemKey: key, Connector: connector}))
}

// Sightings reads every sighting of the item under key, the first seen first.
func (t *Tx) Sightings(ctx context.Context, key string) ([]Sighting, error) {
	return fromRows[Sighting](t.q.SightingsOfItems(ctx, []string{key}))
}

// NewestDecision reads the newest decision at gate on the item under key,
// and false where none is.
func (t *Tx) NewestDecision(ctx context.Context, key, gate string) (Decision, bool, error) {
	return fromRow[Decision](t.q.NewestDecisionAt(ctx, queries.NewestDecisionAtParams{ItemKey: key, Gate: gate}))
}

// Decisions reads every decision on the item under key, at every gate.
func (t *Tx) Decisions(ctx context.Context, key string) ([]Decision, error) {
	return fromRows[Decision](t.q.DecisionsOfItems(ctx, []string{key}))
}

// Outputs reads every output of the item under key, oldest first, in the order
// that Store.Outputs reads them.
func (t *Tx) Outputs(ctx context.Context, key string) ([]Output, error) {
	return fromRows[Output](t.q.OutputsOfItems(ctx, []string{key}))
}

// UnplacedScannedKeys reads the key of each item with a done scan whose
// newest side decision is a review or a drop, or that holds none. The side
// gate decides again only a review or a model's drop, so it narrows these to
// those, and to the items whose newest parse is the one scanned.
func (t *Tx) UnplacedScannedKeys(ctx context.Context) ([]string, error) {
	keys, err := t.q.UnplacedScannedKeys(ctx)
	if err != nil {
		return nil, fmt.Errorf("select the scanned items that no side decision placed: %w", err)
	}
	return keys, nil
}

// Blob reads the blob row for sum, and false where the store holds none.
func (t *Tx) Blob(ctx context.Context, sum string) (Blob, bool, error) {
	return fromRow[Blob](t.q.BlobBySHA256(ctx, sum))
}

// LiveHomesAt reads every home at root and pathSHA256 that is not gone,
// whatever blob it names.
func (t *Tx) LiveHomesAt(ctx context.Context, root, pathSHA256 string) ([]Home, error) {
	return fromRows[Home](t.q.LiveHomesAt(ctx, queries.LiveHomesAtParams{Root: root, PathSha256: pathSHA256}))
}

// LiveHomes reads every home of the blob sum that is not gone, oldest first.
func (t *Tx) LiveHomes(ctx context.Context, sum string) ([]Home, error) {
	return fromRows[Home](t.q.LiveHomesOf(ctx, sum))
}

// LiveHomesUnder reads every home at root that is not gone, in path order.
func (t *Tx) LiveHomesUnder(ctx context.Context, root string) ([]Home, error) {
	return fromRows[Home](t.q.LiveHomesUnder(ctx, root))
}

// PutItem writes item, keeping the created stamp and flow of a row already
// there. An item new to the store starts a fresh flow where it names none. An
// item with no phase leaves the phase that its row holds.
func (t *Tx) PutItem(ctx context.Context, item Item) error {
	item.CreatedTS, item.UpdatedTS = t.stamp(), t.stamp()
	if item.FlowID == "" {
		item.FlowID = NewFlowID()
	}
	return put(ctx, "items", item, t.q.PutItem)
}

// PutSighting writes one connector's arrival of an item, keeping when it was
// first seen. Where the arrival took the sighting's counts, the caller sets
// MetricsReadTS to the write's time.
func (t *Tx) PutSighting(ctx context.Context, s Sighting) error {
	if s.Tags == nil {
		s.Tags = []string{}
	}
	if s.Fields == nil {
		s.Fields = map[string]string{}
	}
	if s.Metrics == nil {
		s.Metrics = map[string]int64{}
	}
	stamp := t.stamp()
	s.FirstSeenTS, s.LastSeenTS, s.WrittenTS = stamp, stamp, &stamp
	return put(ctx, "sightings", s, t.q.PutSighting)
}

// metricName is a metric's name: lowercase letters, digits and underscores,
// from a letter, such as duration_s.
var metricName = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// ErrInvalidMetric is a metric whose name metricName refuses.
var ErrInvalidMetric = errors.New("a metric is named in lowercase letters, digits and underscores, from a letter")

// CheckMetrics refuses a metric in metrics whose name is not a metric's, with
// ErrInvalidMetric.
func CheckMetrics(metrics map[string]int64) error {
	for _, name := range slices.Sorted(maps.Keys(metrics)) {
		if !metricName.MatchString(name) {
			return fmt.Errorf("%w, not %q", ErrInvalidMetric, name)
		}
	}
	return nil
}

// PutSightingMetrics writes metrics, as a read of the source just took them,
// onto connector's sighting of the item under key, each by its name. It keeps
// the sighting's other metrics, its fields and tags, and when it was last
// seen, and stamps when its metrics were read, whether or not one changed. It
// writes nothing where the store holds no such sighting. It answers whether a
// metric changed.
func (t *Tx) PutSightingMetrics(ctx context.Context, key, connector string, metrics map[string]int64) (bool, error) {
	if err := CheckMetrics(metrics); err != nil {
		return false, err
	}
	s, ok, err := t.Sighting(ctx, key, connector)
	if err != nil || !ok {
		return false, err
	}
	next := maps.Clone(s.Metrics)
	if next == nil {
		next = map[string]int64{}
	}
	maps.Copy(next, metrics)
	changed := !maps.Equal(next, s.Metrics)
	stamp := t.stamp()
	s.Metrics, s.WrittenTS, s.MetricsReadTS = next, &stamp, &stamp
	return changed, put(ctx, "sightings", s, t.q.PutSighting)
}

// ReviewKeysSightedBy reads, in key order, the key of each item in phase
// review that one of connectors sighted, leaving out each item whose
// metrics such a sighting took at or after readSince, where it is not empty.
func (t *Tx) ReviewKeysSightedBy(ctx context.Context, connectors []string, readSince string) ([]string, error) {
	if len(connectors) == 0 {
		return nil, nil
	}
	phase := PhaseReview
	params := queries.ReviewKeysSightedByParams{Phase: &phase, Connectors: connectors}
	if readSince != "" {
		params.ReadSince = &readSince
	}
	keys, err := t.q.ReviewKeysSightedBy(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("select the items in review that %s sighted: %w", strings.Join(connectors, ", "), err)
	}
	return keys, nil
}

// PutBlob records landed bytes. A blob already recorded is left as it is.
func (t *Tx) PutBlob(ctx context.Context, b Blob) error {
	b.CreatedTS = t.stamp()
	return put(ctx, "blobs", b, t.q.InsertBlob)
}

// PutBlobOwner records that owner's file is the blob sum. An owner already
// recorded is left as it is.
func (t *Tx) PutBlobOwner(ctx context.Context, sum, owner string) error {
	return put(ctx, "blob_owners", BlobOwner{BlobSHA256: sum, Owner: owner, CreatedTS: t.stamp()}, t.q.InsertBlobOwner)
}

// PutHome records where a file lives. gone marks it gone from its root, and
// the item stays.
func (t *Tx) PutHome(ctx context.Context, h Home, gone bool) error {
	now := t.stamp()
	h.FoundTS, h.GoneTS = now, nil
	if gone {
		// A gone home keeps when it was found, and is stamped when it went.
		found, err := t.q.HomeFoundAt(ctx, queries.HomeFoundAtParams{BlobSha256: h.BlobSHA256, Root: h.Root, PathSha256: h.PathSHA256})
		switch {
		case err == nil:
			h.FoundTS = found
		case !errors.Is(err, pgx.ErrNoRows):
			return fmt.Errorf("read home %s:%s: %w", h.Root, h.PathSHA256, err)
		}
		h.GoneTS = &now
	}
	return put(ctx, "homes", h, t.q.PutHome)
}

// PutOutput writes one stage's output, keeping when it was first written.
func (t *Tx) PutOutput(ctx context.Context, o Output) error {
	o.CreatedTS, o.UpdatedTS = t.stamp(), t.stamp()
	return put(ctx, "outputs", o, t.q.PutOutput)
}

// AddDecision appends a gate's decision on an item, numbered after the
// item's last at that gate, and answers it as written.
func (t *Tx) AddDecision(ctx context.Context, d Decision) (Decision, error) {
	last, err := t.q.LastDecisionSequence(ctx, queries.LastDecisionSequenceParams{ItemKey: d.ItemKey, Gate: d.Gate})
	if err != nil {
		return d, fmt.Errorf("number a %s decision on %s: %w", d.Gate, d.ItemKey, err)
	}
	d.Sequence = int(last) + 1
	d.DecidedTS = t.stamp()
	return d, put(ctx, "decisions", d, t.q.InsertDecision)
}

// PutDelivery writes one item's delivery to one destination.
func (t *Tx) PutDelivery(ctx context.Context, d Delivery) error {
	d.UpdatedTS = t.stamp()
	return put(ctx, "deliveries", d, t.q.PutDelivery)
}

// PutCursor writes one connector's cursor, keeping when it was created.
func (t *Tx) PutCursor(ctx context.Context, c Cursor) error {
	c.CreatedTS, c.UpdatedTS = t.stamp(), t.stamp()
	return put(ctx, "cursors", c, t.q.PutCursor)
}

// Cursor reads connector's cursor as this write sees it, and false where the
// store holds none.
func (t *Tx) Cursor(ctx context.Context, connector string) (Cursor, bool, error) {
	return fromRow[Cursor](t.q.CursorOf(ctx, connector))
}

// PutDeclarations records one applied set of declarations, stamped now. A
// commit applied again is stamped again, so it is the set in force.
func (t *Tx) PutDeclarations(ctx context.Context, d Declarations) error {
	for _, list := range []*[]json.RawMessage{&d.Connectors, &d.RoutingRules, &d.Destinations, &d.Marks} {
		if *list == nil {
			*list = []json.RawMessage{}
		}
	}
	d.AppliedTS = t.stamp()
	return put(ctx, "declarations", d, t.q.PutDeclarations)
}

// KeyedRequest reads the request caller sent under key, and false where the
// store holds none.
func (t *Tx) KeyedRequest(ctx context.Context, caller, key string) (KeyedRequest, bool, error) {
	return fromRow[KeyedRequest](t.q.KeyedRequestOf(ctx, queries.KeyedRequestOfParams{Caller: caller, IdempotencyKey: key}))
}

// AddKeyedRequest records a request and its answer. A key the caller already
// sent is left as it is.
func (t *Tx) AddKeyedRequest(ctx context.Context, r KeyedRequest) error {
	r.CreatedTS = t.stamp()
	return put(ctx, "keyed_requests", r, t.q.InsertKeyedRequest)
}

// put writes record through write, the query that writes table's rows. An
// upserted table's query writes the row again in place, keeping its key and
// its Kept columns. An appended table's keeps the row already there.
func put[P any](ctx context.Context, table string, record any, write func(context.Context, P) error) error {
	params, err := toParams[P](record)
	if err != nil {
		return fmt.Errorf("write %s: %w", table, err)
	}
	return written(table, write(ctx, params))
}

// Row is one row as its table holds it: each column by name, a JSON column as
// json.RawMessage, and its stored_order apart from them.
type Row struct {
	Order  int64
	Values map[string]any
}

// Text is column's value as text, and "" for NULL.
func (r Row) Text(column string) string {
	switch v := r.Values[column].(type) {
	case nil:
		return ""
	case string:
		return v
	case json.RawMessage:
		return string(v)
	default:
		return fmt.Sprint(v)
	}
}

// querier is the pool or a transaction.
type querier = queries.DBTX

// ReadRows reads tab's rows matching where, which may carry ORDER BY and
// LIMIT and names its arguments $1, $2 and on, with each one's stored_order.
// It reads every row before answering, so no open cursor holds a connection
// while the caller works. It is the one read that names a table it is handed,
// so it is not a sqlc query.
func ReadRows(ctx context.Context, db querier, tab Table, where string, args ...any) ([]Row, error) {
	rows, err := db.Query(ctx, `SELECT * FROM `+tab.Name+` WHERE `+where, args...)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", tab.Name, err)
	}
	defer rows.Close()
	fields := rows.FieldDescriptions()
	var out []Row
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", tab.Name, err)
		}
		row := Row{Values: make(map[string]any, len(fields)-1)}
		for i, f := range fields {
			v := values[i]
			if f.Name == "stored_order" {
				order, ok := v.(int64)
				if !ok {
					return nil, fmt.Errorf("%s's stored_order is %T", tab.Name, v)
				}
				row.Order = order
				continue
			}
			if text, ok := v.(string); ok && tab.IsJSON(f.Name) && json.Valid([]byte(text)) {
				v = json.RawMessage(text)
			}
			row.Values[f.Name] = v
		}
		out = append(out, row)
	}
	return out, rows.Err()
}
