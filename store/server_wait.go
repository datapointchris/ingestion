package store

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	// serverWait is how long a process that opens the store waits for its
	// server. k3s admits a new pod's traffic a moment after the pod starts,
	// so its first connections are refused.
	serverWait = 60 * time.Second
	// serverAttempt bounds each connection that the wait tries, so one that
	// hangs does not spend the whole wait.
	serverAttempt = 5 * time.Second
	serverPause   = time.Second
)

// waitForServer connects to the database at address once a second until one
// connection succeeds, each under serverAttempt, while the server is not up
// yet. A refused password, a role or database the server lacks, and anything
// else that the server answers fail at once. Past serverWait it fails with
// the last error.
func waitForServer(ctx context.Context, address string) error {
	config, err := pgx.ParseConfig(address)
	if err != nil {
		return fmt.Errorf("read the store's address: %w", err)
	}
	deadline := time.Now().Add(serverWait)
	for {
		attempt, cancel := context.WithTimeout(ctx, serverAttempt)
		conn, err := pgx.ConnectConfig(attempt, config)
		cancel()
		if err == nil {
			return conn.Close(ctx)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !serverNotUp(err) || time.Now().Add(serverPause).After(deadline) {
			return fmt.Errorf("reach the store's database at %s:%d: %w", config.Host, config.Port, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(serverPause):
		}
	}
}

// serverNotUp says whether err is a failure that a server still starting, or
// a network policy not yet admitting this pod, answers: no answer in time, a
// refused or unrouted connection, or a server that says it is starting,
// shutting down or full.
func serverNotUp(err error) bool {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch pgErr.Code {
		case "57P01", "57P02", "57P03", "53300":
			return true
		}
		return false
	}
	_, network := errors.AsType[net.Error](err)
	return network || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded)
}
