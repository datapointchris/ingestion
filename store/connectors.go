package store

import (
	"context"
	"fmt"

	"github.com/datapointchris/ingestion/store/queries"
)

// AppliedDeclarations reads the set in force, the one applied last, and false
// where no set has been applied.
func (s *Store) AppliedDeclarations(ctx context.Context) (Declarations, bool, error) {
	return fromRow[Declarations](s.q.AppliedDeclarations(ctx))
}

// NewestSetDeclaring reads the newest applied set that declares connector,
// which is the set in force while it declares connector, and false where no
// applied set declared it.
func (s *Store) NewestSetDeclaring(ctx context.Context, connector string) (Declarations, bool, error) {
	return fromRow[Declarations](s.q.NewestSetDeclaring(ctx, connector))
}

// Cursor reads connector's cursor, and false where the store holds none.
func (s *Store) Cursor(ctx context.Context, connector string) (Cursor, bool, error) {
	return fromRow[Cursor](s.q.CursorOf(ctx, connector))
}

// ConnectorCounts counts the items each connector sighted: all of them, and
// those that wait at a model stage, wait on a person's placement, or failed.
type ConnectorCounts struct {
	Items   int
	Waiting int
	Review  int
	Failed  int
	// Held counts the items with a queued task held by the connector, which
	// its first fill reads as the items held behind it.
	Held int
	// HeldTasks counts the queued tasks held by the connector, through a
	// person's hold or its first fill, its own polls included.
	HeldTasks int
}

// ConnectorCounts reads every connector's counts, by its name, whether or not
// the set in force declares it. A connector that sighted nothing and holds no
// task is absent.
func (s *Store) ConnectorCounts(ctx context.Context) (map[string]ConnectorCounts, error) {
	rows, err := s.q.ConnectorCounts(ctx)
	if err != nil {
		return nil, fmt.Errorf("count each connector's items: %w", err)
	}
	out := map[string]ConnectorCounts{}
	for _, r := range rows {
		out[r.Connector] = ConnectorCounts{
			Items: int(r.Items), Waiting: int(r.Waiting), Review: int(r.Review), Failed: int(r.Failed), Held: int(r.Held),
		}
	}
	held, err := s.q.HeldTasksByConnector(ctx)
	if err != nil {
		return nil, fmt.Errorf("count the tasks each connector holds: %w", err)
	}
	for _, r := range held {
		c := out[r.HeldBy]
		c.HeldTasks = int(r.Tasks)
		out[r.HeldBy] = c
	}
	return out, nil
}

// HeldConnectors is each connector that a person holds, by its name.
func (s *Store) HeldConnectors(ctx context.Context) (map[string]bool, error) {
	cursors, err := fromRows[Cursor](s.q.HeldCursors(ctx))
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, c := range cursors {
		out[c.Connector] = true
	}
	return out, nil
}

// ItemZones reads each of keys' zone, by key, and leaves out each key with
// no item.
func (s *Store) ItemZones(ctx context.Context, keys []string) (map[string]Zone, error) {
	out := map[string]Zone{}
	if len(keys) == 0 {
		return out, nil
	}
	items, err := fromRows[Item](s.q.ItemsByKeys(ctx, keys))
	if err != nil {
		return nil, err
	}
	for _, it := range items {
		out[it.Key] = it.Zone
	}
	return out, nil
}

// Outputs reads every output of the item under key, oldest first.
func (s *Store) Outputs(ctx context.Context, key string) ([]Output, error) {
	return fromRows[Output](s.q.OutputsOfItems(ctx, []string{key}))
}

// LiveHomesAt reads every home at root and pathSHA256 that is not gone,
// whatever blob it names.
func (s *Store) LiveHomesAt(ctx context.Context, root, pathSHA256 string) ([]Home, error) {
	return fromRows[Home](s.q.LiveHomesAt(ctx, queries.LiveHomesAtParams{Root: root, PathSha256: pathSHA256}))
}

// Sighted says whether connector sighted the item under key.
func (s *Store) Sighted(ctx context.Context, key, connector string) (bool, error) {
	_, ok, err := fromRow[Sighting](s.q.SightingOf(ctx, queries.SightingOfParams{ItemKey: key, Connector: connector}))
	return ok, err
}

// AppliedDeclarations reads the set in force as this write sees it, and false
// where no set has been applied.
func (t *Tx) AppliedDeclarations(ctx context.Context) (Declarations, bool, error) {
	return fromRow[Declarations](t.q.AppliedDeclarations(ctx))
}

// KeyedRequest reads the request caller sent under key, and false where the
// store holds none.
func (s *Store) KeyedRequest(ctx context.Context, caller, key string) (KeyedRequest, bool, error) {
	return fromRow[KeyedRequest](s.q.KeyedRequestOf(ctx, queries.KeyedRequestOfParams{Caller: caller, IdempotencyKey: key}))
}
