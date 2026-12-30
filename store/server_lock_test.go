package store_test

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/store/storetest"
)

// Recreate orders pods only during a rollout, so the replacement of a pod
// deleted by hand starts beside the old one. The lock keeps it waiting.
func TestASecondServeWaitsOnTheServerLockUntilTheFirstLetsItGo(t *testing.T) {
	ctx := t.Context()
	address := storetest.URL(t)
	first, err := store.TakeServerLock(ctx, address, "ingestion serve first", slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	var logged bytes.Buffer
	taken := make(chan error, 1)
	go func() {
		second, err := store.TakeServerLock(ctx, address, "ingestion serve second", slog.New(slog.NewTextHandler(&logged, nil)))
		if err == nil {
			err = second.Release(ctx)
		}
		taken <- err
	}()
	select {
	case err := <-taken:
		t.Fatalf("a second serve took the lock while the first held it: %v", err)
	case <-time.After(time.Second):
	}
	if err := first.Release(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-taken:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the second serve never took the lock that the first let go")
	}
	if !strings.Contains(logged.String(), `holder="ingestion serve first"`) {
		t.Errorf("the waiting serve logged %q, which names no holder", logged.String())
	}
}
