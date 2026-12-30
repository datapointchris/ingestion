package connectors_test

import (
	"path/filepath"
	"testing"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/store"
)

// An apply starts a new push connector's first fill released, because a
// person paces each send. A new poll connector's starts at none, so its first
// item to reach a model stage holds the rest of its backlog.
func TestAnApplyStartsANewPushConnectorsFirstFillReleasedAndAPollsAtNone(t *testing.T) {
	ctx := t.Context()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "ingestion.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	set := connectors.Set{Connectors: []connectors.Connector{
		{Name: "browser-tabs", Mode: connectors.ModePush, Source: "browser-tab-sends", DueInterval: "7d"},
		{Name: "feed-reader", Mode: connectors.ModePoll, Source: "rss-feeds", Schedule: "@hourly", Zone: store.Outside},
	}}
	if _, err := connectors.Apply(ctx, st, set, "0123456", nil, "test", nil, nil); err != nil {
		t.Fatal(err)
	}
	for connector, want := range map[string]string{"browser-tabs": store.FirstFillReleased, "feed-reader": store.FirstFillNone} {
		cur, ok, err := st.Cursor(ctx, connector)
		if err != nil || !ok || cur.FirstFill != want {
			t.Errorf("after the apply %s's first fill is %q (cursor %v, %v), want %q", connector, cur.FirstFill, ok, err, want)
		}
	}
}
