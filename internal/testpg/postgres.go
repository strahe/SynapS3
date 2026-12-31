// Package testpg provides isolated PostgreSQL schemas and migrated template
// databases for tests and the system-test server.
package testpg

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

const cleanupTimeout = 30 * time.Second

var (
	startOnce sync.Once
	baseDSN   string
	startErr  error
	container *postgres.PostgresContainer
	closeOnce sync.Once
	closeErr  error
)

// Main runs a package's tests, cleans up this process's registered databases
// and schemas, then terminates its own container. Call it from TestMain.
func Main(m *testing.M) {
	code := m.Run()
	if err := Close(); err != nil {
		fmt.Fprintf(os.Stderr, "clean up PostgreSQL test resources: %v\n", err)
		code = 1
	}
	os.Exit(code)
}

// DSN returns the external test DSN or starts one PostgreSQL container per process.
func DSN(t *testing.T) string {
	t.Helper()
	dsn, err := BaseDSN()
	if err != nil {
		t.Fatalf("initialize PostgreSQL: %v", err)
	}
	return dsn
}

// BaseDSN returns SYNAPS3_POSTGRES_TEST_DSN when set; otherwise it starts one
// PostgreSQL container per process.
func BaseDSN() (string, error) {
	return BaseDSNContext(context.Background())
}

// BaseDSNContext initializes this process's PostgreSQL service within ctx.
func BaseDSNContext(ctx context.Context) (string, error) {
	startOnce.Do(func() { initialize(ctx) })
	return baseDSN, startErr
}

func initialize(parent context.Context) {
	defer func() {
		if cause := recover(); cause != nil {
			startErr = fmt.Errorf("start PostgreSQL: %v", cause)
		}
	}()
	ctx, cancel := context.WithTimeout(parent, 3*time.Minute)
	defer cancel()
	baseDSN = os.Getenv("SYNAPS3_POSTGRES_TEST_DSN")
	if baseDSN == "" {
		container, startErr = postgres.Run(ctx, "postgres:18",
			postgres.WithDatabase("synaps3_test"),
			postgres.WithUsername("postgres"),
			postgres.WithPassword("postgres"),
			postgres.BasicWaitStrategies(),
			testcontainers.WithCmd("postgres", "-c", "fsync=on"),
		)
		if startErr != nil {
			return
		}
		baseDSN, startErr = container.ConnectionString(ctx, "sslmode=disable")
		if startErr != nil {
			return
		}
	}
	config, err := parseTestConfig(baseDSN)
	if err != nil {
		startErr = err
		return
	}
	db := stdlib.OpenDB(*config)
	defer func() {
		if err := db.Close(); err != nil {
			startErr = errors.Join(startErr, fmt.Errorf("close PostgreSQL startup connection: %w", err))
		}
	}()
	startErr = db.PingContext(ctx)
}

// SchemaDSN creates an empty private schema and sets search_path on every connection.
// Register connection cleanup after calling it so connections close before the schema.
func SchemaDSN(t *testing.T) string {
	t.Helper()
	base := DSN(t)
	ctx, cancel := context.WithTimeout(t.Context(), cleanupTimeout)
	defer cancel()
	dsn, drop, err := CreateSchema(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		if err := drop(ctx); err != nil {
			t.Error(err)
		}
	})
	return dsn
}

// CreateSchema creates an empty private schema in the database named by dsn
// and returns a DSN whose connections use it. Close every connection to the
// returned DSN before calling drop.
func CreateSchema(ctx context.Context, dsn string) (string, func(context.Context) error, error) {
	config, err := parseTestConfig(dsn)
	if err != nil {
		return "", nil, fmt.Errorf("parse PostgreSQL DSN: %w", err)
	}
	admin := stdlib.OpenDB(*config)
	admin.SetMaxOpenConns(1)
	schema, err := newResourceName('s')
	if err != nil {
		return "", nil, errors.Join(fmt.Errorf("generate PostgreSQL schema name: %w", err), admin.Close())
	}
	name := pgx.Identifier{schema}.Sanitize()
	drop := registerResource(schema, func(ctx context.Context) error {
		if _, err := admin.ExecContext(ctx, "DROP SCHEMA IF EXISTS "+name+" CASCADE"); err != nil {
			return fmt.Errorf("drop PostgreSQL test schema: %w", err)
		}
		if err := admin.Close(); err != nil {
			return fmt.Errorf("close PostgreSQL schema connection: %w", err)
		}
		return nil
	})
	if _, err := admin.ExecContext(ctx, "CREATE SCHEMA "+name); err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		return "", nil, errors.Join(fmt.Errorf("create PostgreSQL test schema: %w", err), drop(cleanupCtx))
	}
	return withSchema(dsn, schema), drop, nil
}

func withSchema(dsn, schema string) string {
	scheme, rest, _ := strings.Cut(dsn, "://")
	if scheme != "postgres" && scheme != "postgresql" {
		return dsn + " search_path=" + schema
	}

	if i := strings.IndexAny(rest, "@/"); i >= 0 && rest[i] == '@' {
		rest = rest[i+1:]
	}
	_, query, found := strings.Cut(rest, "?")
	if !found {
		dsn += "?"
	} else if query != "" && !strings.HasSuffix(query, "&") {
		dsn += "&"
	}
	return dsn + "search_path=" + schema
}

// Close cleans up this process's registered databases and schemas, then
// terminates only the container it created. Call after m.Run.
func Close() error {
	closeOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		closeErr = closeResources(ctx)
		if container != nil {
			containerCtx, containerCancel := context.WithTimeout(context.Background(), cleanupTimeout)
			defer containerCancel()
			closeErr = errors.Join(closeErr, container.Terminate(containerCtx))
		}
	})
	return closeErr
}
