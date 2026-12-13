package db

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/strahe/synaps3/internal/config"
)

const (
	instanceLockClass         = 1398361651
	instanceLockCheckInterval = 5 * time.Second
	instanceLockCheckTimeout  = 10 * time.Second
	instanceLockCloseTimeout  = 5 * time.Second
	instanceLockWarnInterval  = time.Minute
)

const (
	instanceLockSessionSQL = `SELECT pg_backend_pid(),
	(SELECT backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()),
	set_config('tcp_keepalives_idle', '30', false),
	set_config('tcp_keepalives_interval', '5', false),
	set_config('tcp_keepalives_count', '3', false)`

	instanceLockSQL = `SELECT pg_try_advisory_lock($1::int4, n.oid::int4)
FROM pg_namespace n
WHERE n.nspname = current_schema()`

	instanceLockHolderSQL = `SELECT l.pid, a.backend_start
FROM pg_locks l
LEFT JOIN pg_stat_activity a ON a.pid = l.pid
WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 2
  AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
  AND l.classid = $1::int4::oid
  AND l.objid = (SELECT oid FROM pg_namespace WHERE nspname = current_schema())`
)

var (
	// ErrInstanceLocked reports that another SynapS3 process is using the database.
	ErrInstanceLocked = errors.New("another SynapS3 process is using this database; stop it before running this command")
	// ErrInstanceLockLost is the cause of a LockInstance context that ended
	// because another SynapS3 process started using the database.
	ErrInstanceLockLost = errors.New("another SynapS3 process started using this database")

	errNoSchema        = errors.New("no schema in the search path of database.dsn exists; create the schema or correct database.dsn")
	errPreviousSession = errors.New("a previous database session has not ended yet")
)

// lockSession identifies a PostgreSQL session by its backend process and start time.
type lockSession struct {
	pid   int32
	start *time.Time
}

// in reports whether s is one of sessions, matching by pid alone when s has no start time.
func (s lockSession) in(sessions []lockSession) bool {
	return slices.ContainsFunc(sessions, func(o lockSession) bool {
		return s.pid == o.pid && (s.start == nil || o.start != nil && s.start.Equal(*o.start))
	})
}

type instanceLock struct {
	dsn      string
	interval time.Duration
	cancel   context.CancelCauseFunc
	stop     context.CancelFunc
	done     chan struct{}
	once     sync.Once

	// Used only by the hold goroutine once it has started.
	conn *pgx.Conn
	// sessions are the sessions this process opened that may hold the lock.
	sessions []lockSession
}

// LockInstance makes the caller the only SynapS3 process using the schema
// that cfg selects, until release is called. It holds a connection of its own,
// outside any pool, and returns ErrInstanceLocked when another process holds
// the schema. When that connection fails, the lock is taken again on a new
// one while the caller keeps running; the returned context ends with cause
// ErrInstanceLockLost only if another process took the schema first. Cancelling
// ctx does not release the lock. release is idempotent.
func LockInstance(ctx context.Context, cfg config.DatabaseConfig) (context.Context, func(), error) {
	return lockInstance(ctx, cfg, instanceLockCheckInterval)
}

func lockInstance(ctx context.Context, cfg config.DatabaseConfig, checkInterval time.Duration) (context.Context, func(), error) {
	if err := checkConfig(cfg); err != nil {
		return nil, nil, err
	}
	conn, session, err := tryLock(ctx, cfg.DSN, nil)
	if err != nil {
		return nil, nil, err
	}
	lockCtx, cancel := context.WithCancelCause(ctx)
	holdCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	l := &instanceLock{
		dsn: cfg.DSN, interval: checkInterval, cancel: cancel, stop: stop, done: make(chan struct{}),
		conn: conn, sessions: []lockSession{session},
	}
	go l.hold(holdCtx)
	return lockCtx, l.release, nil
}

func (l *instanceLock) release() {
	l.once.Do(func() {
		l.stop()
		<-l.done
		l.cancel(nil)
	})
}

func (l *instanceLock) hold(ctx context.Context) {
	defer close(l.done)
	defer l.closeSession(true)
	ticker := time.NewTicker(l.interval)
	defer ticker.Stop()
	var warned time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if l.conn != nil {
			err := l.ping(ctx)
			if err == nil {
				continue
			}
			if ctx.Err() != nil {
				return
			}
			l.closeSession(false)
			slog.Warn("lost the database session that keeps other SynapS3 processes out; reconnecting", "error", err)
			warned = time.Now()
		}
		attemptCtx, cancel := context.WithTimeout(ctx, instanceLockCheckTimeout)
		conn, session, err := tryLock(attemptCtx, l.dsn, l.sessions)
		cancel()
		if err != nil && session.pid != 0 {
			l.sessions = append(l.sessions, session)
		}
		switch {
		case err == nil:
			l.conn, l.sessions = conn, []lockSession{session}
			slog.Info("restored the database session that keeps other SynapS3 processes out")
		case ctx.Err() != nil:
			return
		case errors.Is(err, ErrInstanceLocked):
			slog.Error("another SynapS3 process started using this database; stopping")
			l.cancel(ErrInstanceLockLost)
			return
		case time.Since(warned) >= instanceLockWarnInterval:
			slog.Warn("cannot restore the database session that keeps other SynapS3 processes out; retrying", "error", err)
			warned = time.Now()
		}
	}
}

func (l *instanceLock) ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, instanceLockCheckTimeout)
	defer cancel()
	return l.conn.Ping(ctx)
}

func (l *instanceLock) closeSession(unlock bool) {
	if l.conn == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), instanceLockCloseTimeout)
	defer cancel()
	if unlock {
		_, _ = l.conn.Exec(ctx, "SELECT pg_advisory_unlock_all()")
	}
	_ = l.conn.Close(ctx)
	l.conn = nil
}

// tryLock opens a session and takes the instance lock in it. When the lock is
// not granted, it returns ErrInstanceLocked if sessions is empty or a session
// not in sessions holds the lock, and errPreviousSession otherwise. When the
// lock request fails, it also returns the opened session.
func tryLock(ctx context.Context, dsn string, sessions []lockSession) (*pgx.Conn, lockSession, error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, lockSession{}, fmt.Errorf("connecting to database: %w", err)
	}
	session, err := takeLock(ctx, conn, sessions)
	if err != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), instanceLockCloseTimeout)
		defer cancel()
		_ = conn.Close(closeCtx)
		return nil, session, err
	}
	return conn, session, nil
}

func takeLock(ctx context.Context, conn *pgx.Conn, sessions []lockSession) (lockSession, error) {
	var session lockSession
	if err := conn.QueryRow(ctx, instanceLockSessionSQL).Scan(&session.pid, &session.start, nil, nil, nil); err != nil {
		return lockSession{}, fmt.Errorf("connecting to database: %w", err)
	}
	var locked bool
	err := conn.QueryRow(ctx, instanceLockSQL, instanceLockClass).Scan(&locked)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return lockSession{}, errNoSchema
	case err != nil:
		return session, fmt.Errorf("connecting to database: %w", err)
	case locked:
		return session, nil
	case len(sessions) == 0:
		return lockSession{}, ErrInstanceLocked
	}
	var holder lockSession
	err = conn.QueryRow(ctx, instanceLockHolderSQL, instanceLockClass).Scan(&holder.pid, &holder.start)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return lockSession{}, errPreviousSession
	case err != nil:
		return lockSession{}, fmt.Errorf("connecting to database: %w", err)
	case holder.in(sessions):
		return lockSession{}, errPreviousSession
	}
	return lockSession{}, ErrInstanceLocked
}
