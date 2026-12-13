package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/config"
	"github.com/strahe/synaps3/internal/db"
	"github.com/strahe/synaps3/internal/db/migrations"
	"github.com/strahe/synaps3/internal/errtext"
	"github.com/strahe/synaps3/internal/testpg"
	"github.com/strahe/synaps3/internal/testwait"
	"github.com/uptrace/bun"
)

func TestDatabaseCommandsRefuseADatabaseInUse(t *testing.T) {
	t.Run("serve", func(t *testing.T) {
		dsn, database := newCommandSchema(t)
		src := writeDatabaseCommandConfig(t, dsn, "filecoin-private-key")
		holdInstanceLock(t, dsn)

		if err := runServe(t.Context(), src); !errors.Is(err, db.ErrInstanceLocked) {
			t.Fatalf("runServe() error = %v, want %v", err, db.ErrInstanceLocked)
		}
		if tables := schemaTables(t, database); tables != 0 {
			t.Fatalf("serve ran migrations on a database in use: %d tables", tables)
		}
	})

	t.Run("migrate", func(t *testing.T) {
		dsn, database := newCommandSchema(t)
		src := writeDatabaseCommandConfig(t, dsn, "")
		release := holdInstanceLock(t, dsn)

		if err := runMigrate(t.Context(), src); !errors.Is(err, db.ErrInstanceLocked) {
			t.Fatalf("runMigrate() error = %v, want %v", err, db.ErrInstanceLocked)
		}
		if tables := schemaTables(t, database); tables != 0 {
			t.Fatalf("migrate ran migrations on a database in use: %d tables", tables)
		}

		release()
		if err := runMigrate(t.Context(), src); err != nil {
			t.Fatalf("runMigrate() after the other process stopped error = %v", err)
		}
		if tables := schemaTables(t, database); tables == 0 {
			t.Fatal("runMigrate() after the other process stopped applied no migrations")
		}
	})

	t.Run("force-unlock", func(t *testing.T) {
		dsn, database := newCommandSchema(t)
		if err := db.RunMigrations(t.Context(), database); err != nil {
			t.Fatalf("RunMigrations() error = %v", err)
		}
		if err := migrations.NewMigrator(database).Lock(t.Context()); err != nil {
			t.Fatalf("leaving a migration lock: %v", err)
		}
		src := writeDatabaseCommandConfig(t, dsn, "")
		release := holdInstanceLock(t, dsn)

		if err := runForceUnlock(t.Context(), src); !errors.Is(err, db.ErrInstanceLocked) {
			t.Fatalf("runForceUnlock() error = %v, want %v", err, db.ErrInstanceLocked)
		}
		if locks := migrationLocks(t, database); locks != 1 {
			t.Fatalf("migration locks after a refused force-unlock = %d, want 1", locks)
		}

		release()
		if err := runForceUnlock(t.Context(), src); err != nil {
			t.Fatalf("runForceUnlock() after the other process stopped error = %v", err)
		}
		if locks := migrationLocks(t, database); locks != 0 {
			t.Fatalf("migration locks after force-unlock = %d, want 0", locks)
		}
	})

	t.Run("cache takeover", func(t *testing.T) {
		dsn, database := newCommandSchema(t)
		seedCacheTakeoverDatabase(t, database)
		before := readCacheTakeoverState(t, database)
		src := writeDatabaseCommandConfig(t, dsn, "")
		holdInstanceLock(t, dsn)

		if err := runCacheTakeover(t.Context(), src, io.Discard, true, false); !errors.Is(err, db.ErrInstanceLocked) {
			t.Fatalf("runCacheTakeover() error = %v, want %v", err, db.ErrInstanceLocked)
		}
		if after := readCacheTakeoverState(t, database); after != before {
			t.Fatalf("cache takeover changed a database in use: %+v, want %+v", after, before)
		}
	})
}

func TestServeStopsWhenAnotherProcessTakesItsDatabase(t *testing.T) {
	dsn, database := newCommandSchema(t)
	// Without a private key serve runs the admin setup server only.
	src := writeDatabaseCommandConfig(t, dsn, "")
	previousLogger := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previousLogger) })

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	var serveErr error
	go func() {
		defer close(done)
		serveErr = runServe(ctx, src)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	if !takeDatabaseOver(t, database, dsn, done) {
		t.Fatalf("runServe() returned before its database was taken over: %v", serveErr)
	}
	select {
	case <-done:
	case <-time.After(testwait.Timeout):
		t.Fatal("runServe() did not stop after another process took its database")
	}
	if !errors.Is(serveErr, db.ErrInstanceLockLost) {
		t.Fatalf("runServe() error = %v, want %v", serveErr, db.ErrInstanceLockLost)
	}
}

func TestLoadConfigAndDBClosesThePoolWhenAnotherProcessTakesItsDatabase(t *testing.T) {
	dsn, database := newCommandSchema(t)
	src := writeDatabaseCommandConfig(t, dsn, "")
	lockCtx, _, pool, closeDB, err := loadConfigAndDB(t.Context(), src)
	if err != nil {
		t.Fatalf("loadConfigAndDB() error = %v", err)
	}
	defer closeDB()

	takeDatabaseOver(t, database, dsn, nil)
	select {
	case <-lockCtx.Done():
	case <-time.After(testwait.Timeout):
		t.Fatal("the lock context did not end after another process took the database")
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.After(testwait.Timeout)
	for {
		err := pool.PingContext(t.Context())
		if err != nil && err.Error() == "sql: database is closed" {
			return
		}
		select {
		case <-ticker.C:
		case <-deadline:
			t.Fatalf("the pool is still open after another process took the database: ping error = %v", err)
		}
	}
}

func newCommandSchema(t *testing.T) (string, *bun.DB) {
	t.Helper()
	dsn := testpg.SchemaDSN(t)
	database, err := db.New(config.DatabaseConfig{Driver: "postgres", DSN: dsn, MaxOpenConns: 2, MaxIdleConns: 2})
	if err != nil {
		t.Fatalf("db.New() error = %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })
	return dsn, database
}

// writeDatabaseCommandConfig writes a config that passes validation, or that
// starts setup mode when privateKey is empty, and sends chain requests nowhere.
func writeDatabaseCommandConfig(t *testing.T, dsn, privateKey string) config.Source {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserving an admin address: %v", err)
	}
	adminAddr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("releasing the admin address: %v", err)
	}

	cfg := validServeConfig(t)
	cfg.Database.DSN = dsn
	cfg.Filecoin.PrivateKey = privateKey
	cfg.Filecoin.RPCURL = "http://127.0.0.1:1/rpc"
	cfg.Cache.Dir = filepath.Join(t.TempDir(), "cache")
	cfg.Admin.Addr = adminAddr
	cfg.Logging.Level = "error"
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := config.Save(path, cfg); err != nil {
		t.Fatalf("writing config: %v", err)
	}
	t.Setenv("SYNAPS3_DATABASE_DSN", dsn)
	t.Setenv("SYNAPS3_FILECOIN_PRIVATE_KEY", privateKey)
	t.Cleanup(func() { errtext.Configure("") })
	return config.Source{Path: path, Explicit: true, Exists: true}
}

func holdInstanceLock(t *testing.T, dsn string) func() {
	t.Helper()
	_, release, err := db.LockInstance(t.Context(), config.DatabaseConfig{Driver: "postgres", DSN: dsn})
	if err != nil {
		t.Fatalf("LockInstance() error = %v", err)
	}
	t.Cleanup(release)
	return release
}

// takeDatabaseOver terminates the instance lock session on dsn until
// db.LockInstance takes the lock. It returns false if stopped is closed first.
func takeDatabaseOver(t *testing.T, database *bun.DB, dsn string, stopped <-chan struct{}) bool {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.After(testwait.Timeout)
	var terminated int32
	for {
		if pid := instanceLockHolder(t, database); pid != 0 && pid != terminated {
			if _, err := database.ExecContext(t.Context(), `SELECT pg_terminate_backend(?)`, pid); err != nil {
				t.Fatalf("terminating the lock session: %v", err)
			}
			terminated = pid
		}
		if terminated != 0 {
			_, release, err := db.LockInstance(t.Context(), config.DatabaseConfig{Driver: "postgres", DSN: dsn})
			if err == nil {
				t.Cleanup(release)
				return true
			}
			if !errors.Is(err, db.ErrInstanceLocked) {
				t.Fatalf("LockInstance() error = %v", err)
			}
		}
		select {
		case <-ticker.C:
		case <-stopped:
			return false
		case <-deadline:
			t.Fatal("could not take the database over")
		}
	}
}

func instanceLockHolder(t *testing.T, database *bun.DB) int32 {
	t.Helper()
	var pid int32
	if err := database.NewRaw(`SELECT COALESCE((SELECT pid FROM pg_locks
		WHERE locktype = 'advisory' AND granted AND objsubid = 2
		  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
		  AND classid = 1398361651
		  AND objid = (SELECT oid FROM pg_namespace WHERE nspname = current_schema())), 0)`).Scan(t.Context(), &pid); err != nil {
		t.Fatalf("reading the instance lock holder: %v", err)
	}
	return pid
}

func schemaTables(t *testing.T, database *bun.DB) int {
	t.Helper()
	var tables int
	if err := database.NewRaw(`SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema()`).Scan(t.Context(), &tables); err != nil {
		t.Fatalf("counting tables: %v", err)
	}
	return tables
}

func migrationLocks(t *testing.T, database *bun.DB) int {
	t.Helper()
	var locks int
	if err := database.NewRaw(`SELECT count(*) FROM bun_migration_locks`).Scan(t.Context(), &locks); err != nil {
		t.Fatalf("counting migration locks: %v", err)
	}
	return locks
}
