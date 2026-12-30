package store

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/datapointchris/ingestion/store/queries"
)

// serverLock is the key of the session advisory lock that one serve holds for
// as long as it runs, "ingser" in ASCII. A second serve, such as the
// replacement of a pod deleted by hand, waits on it rather than running the
// scheduler and the outbox beside the first.
const serverLock int64 = 0x696e67736572

const (
	// lockRetry is how often a serve that waits on the lock tries it again.
	lockRetry = 2 * time.Second
	// lockWatch is how often the holder checks the lock's connection, and how
	// long one check may take.
	lockWatch = 10 * time.Second
)

// ServerLock is the store's server lock, held on a connection of its own.
type ServerLock struct {
	conn    *pgx.Conn
	lost    chan error
	stop    context.CancelFunc
	watched chan struct{}
}

// TakeServerLock waits until this process holds the store's server lock, on a
// connection to address that names itself to Postgres as name. While another
// process holds it, it logs that holder and tries again every lockRetry, until
// ctx ends. Release lets it go, and Lost says when its connection ended.
func TakeServerLock(ctx context.Context, address, name string, log *slog.Logger) (*ServerLock, error) {
	if err := waitForServer(ctx, address); err != nil {
		return nil, err
	}
	config, err := pgx.ParseConfig(address)
	if err != nil {
		return nil, fmt.Errorf("read the store's address: %w", err)
	}
	config.RuntimeParams["application_name"] = name
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("connect to hold the store's server lock: %w", err)
	}
	q := queries.New(conn)
	for {
		held, err := q.TryServerLock(ctx, serverLock)
		if err != nil {
			_ = conn.Close(context.WithoutCancel(ctx))
			return nil, fmt.Errorf("take the store's server lock: %w", err)
		}
		if held {
			break
		}
		if holder, err := q.ServerLockHolder(ctx, serverLock); err == nil {
			log.Warn("another serve holds the store's server lock, so this one waits for it to stop",
				"holder", holder.ApplicationName, "holder_pid", holder.Pid, "holder_started", holder.BackendStart)
		}
		select {
		case <-ctx.Done():
			_ = conn.Close(context.WithoutCancel(ctx))
			return nil, ctx.Err()
		case <-time.After(lockRetry):
		}
	}
	watching, stop := context.WithCancel(context.WithoutCancel(ctx))
	lock := &ServerLock{conn: conn, lost: make(chan error, 1), stop: stop, watched: make(chan struct{})}
	go lock.watch(watching)
	return lock, nil
}

// watch pings the lock's connection every lockWatch until ctx ends, and sends
// the first failure on lost. Postgres lets a session's lock go once its
// connection ends, so a failed ping means another serve may hold it now.
func (l *ServerLock) watch(ctx context.Context) {
	defer close(l.watched)
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(lockWatch):
		}
		check, cancel := context.WithTimeout(ctx, lockWatch)
		err := l.conn.Ping(check)
		cancel()
		if err != nil && ctx.Err() == nil {
			l.lost <- err
			return
		}
	}
}

// Lost receives the error that ended the lock's connection.
func (l *ServerLock) Lost() <-chan error { return l.lost }

// Release lets the lock go, by closing its connection.
func (l *ServerLock) Release(ctx context.Context) error {
	l.stop()
	<-l.watched
	return l.conn.Close(ctx)
}
