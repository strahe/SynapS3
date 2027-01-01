package app

import (
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/strahe/synaps3/internal/admin"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/config"
	"github.com/strahe/synaps3/internal/db/migrations"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/observability"
	"github.com/strahe/synaps3/internal/synapse"
	wallettask "github.com/strahe/synaps3/internal/task/wallet"
	"github.com/strahe/synaps3/internal/testpg"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/uptrace/bun"
)

func TestMain(m *testing.M) { testpg.Main(m) }

// databaseRuntimeOptions builds a runtime whose construction stops at the
// database and cache checks.
func databaseRuntimeOptions(t *testing.T, database *bun.DB, cacheDir string) RuntimeOptions {
	t.Helper()
	cfg, err := config.DefaultConfig()
	if err != nil {
		t.Fatal(err)
	}
	cfg.Filecoin.Network = "calibration"
	cfg.Filecoin.PrivateKey = testutil.WalletPrivateKey
	cfg.Database.DSN = "postgres://runtime-test@localhost/runtime-test"
	cfg.Admin.Auth.PasswordHash = "$2a$10$7EqJtq98hPqEX7fNZaFWoOhi6r4aIvJrDWHtqK4V0GaQYe7TzTx6W"
	cfg.Admin.Auth.SessionSecret = "runtime-test-session-secret-with-enough-entropy"
	cfg.Cache.Dir = cacheDir
	services := FilecoinServices{
		ChainID:     uint64(testutil.DefaultContextIdentity.ChainID),
		Storage:     &testutil.MockStorageClient{},
		Wallet:      identityWallet{identity: testutil.DefaultWalletExecutionIdentity()},
		WalletQuery: identityWalletQuery{identity: testutil.DefaultWalletExecutionIdentity()},
		Receipts: struct {
			wallettask.WalletReceiptChecker
		}{},
		Readiness:     struct{ ReadinessProbe }{},
		Observability: struct{ observability.RefreshChecker }{},
		Terminator:    &testutil.MockServiceTerminator{},
		Epochs:        &testutil.MockChainEpochReader{},
		CommitNonces:  struct{ synapse.CommitNonceReader }{},
		RemovalChain:  struct{ synapse.RemovalChainReader }{},
		ObjectCrypt:   testutil.ObjectCrypt(),
	}
	return RuntimeOptions{
		Config: cfg, Database: database, Settings: &admin.SettingsService{}, Filecoin: services,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func TestRuntimeRefusesMarkedBaselineWithoutDeploymentIdentity(t *testing.T) {
	database := testutil.NewTestDB(t)
	var markers []string
	if err := database.NewRaw("SELECT name FROM bun_migrations ORDER BY id").Scan(t.Context(), &markers); err != nil {
		t.Fatal(err)
	}
	if len(markers) == 0 || markers[0] != migrations.InitialSchemaName {
		t.Fatalf("baseline markers = %v", markers)
	}
	if _, err := database.ExecContext(t.Context(), "DROP TABLE deployment_identity"); err != nil {
		t.Fatal(err)
	}
	if err := migrations.ValidateTarget(t.Context(), database); err != nil {
		t.Fatalf("validating recorded migration prefix: %v", err)
	}
	opts := databaseRuntimeOptions(t, database, filepath.Join(t.TempDir(), "cache"))
	runtime, err := NewRuntime(t.Context(), opts)
	var pgError *pgconn.PgError
	if runtime != nil || err == nil || !strings.Contains(err.Error(), "validating deployment identity") ||
		!errors.As(err, &pgError) || pgError.Code != "42P01" {
		t.Fatalf("runtime = %v, error = %v, want deployment schema refusal", runtime, err)
	}
	if _, err := os.Stat(opts.Config.Cache.Dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cache after refused startup: %v", err)
	}
	var after []string
	if err := database.NewRaw("SELECT name FROM bun_migrations ORDER BY id").Scan(t.Context(), &after); err != nil || !slices.Equal(markers, after) {
		t.Fatalf("migration markers after refusal = %v, %v", after, err)
	}
}

func TestRuntimeRefusesUnboundCacheDirectory(t *testing.T) {
	const otherCacheID = "22222222-2222-4222-8222-222222222222"
	populated := map[string]string{
		"bucket/.contents/1":   "content",
		".synaps3-x.tmp":       "partial",
		".multipart/u/1":       "part",
		"bucket/.quarantine/7": "quarantined",
	}
	onlyIdentityFile := map[string]string{".synaps3-cache-id": otherCacheID + "\n"}
	type databaseState int
	const (
		emptyDatabase databaseState = iota
		pendingDatabase
		boundDatabase
	)
	tests := []struct {
		name     string
		database databaseState
		files    map[string]string
		wantErr  error
	}{
		{name: "empty database, populated directory", database: emptyDatabase, files: populated, wantErr: repository.ErrCacheNotEmpty},
		{name: "empty database, directory with only another database's identity file", database: emptyDatabase, files: onlyIdentityFile, wantErr: repository.ErrCacheClaimed},
		{name: "pending database, directory with only another database's identity file", database: pendingDatabase, files: onlyIdentityFile, wantErr: repository.ErrCacheClaimed},
		{
			name:     "bound database, directory of another database",
			database: boundDatabase,
			files:    map[string]string{".synaps3-cache-id": otherCacheID + "\n", "bucket/.contents/1": "content", ".multipart/u/1": "part"},
			wantErr:  repository.ErrCacheMismatch,
		},
		{name: "bound database, populated unmarked directory", database: boundDatabase, files: populated, wantErr: repository.ErrCacheMissing},
		{name: "bound database, damaged identity", database: boundDatabase, files: map[string]string{".synaps3-cache-id": "damaged"}, wantErr: cache.ErrInvalidIdentity},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			database := testutil.NewTestDB(t)
			identities := repository.NewRepositories(database).DeploymentIdentity
			identity := testutil.DefaultContextIdentity
			switch tt.database {
			case pendingDatabase:
				if _, err := identities.BindOrVerify(t.Context(), repository.BindDeploymentIdentityInput{
					Payer: identity.Payer.Hex(), ChainID: int64(identity.ChainID),
				}); err != nil {
					t.Fatal(err)
				}
			case boundDatabase:
				if _, err := bindCacheDirectory(t.Context(), identities,
					filepath.Join(t.TempDir(), "original"), identity.Payer.Hex(), int64(identity.ChainID), slog.Default()); err != nil {
					t.Fatal(err)
				}
			}
			cacheDir := filepath.Join(t.TempDir(), "cache")
			if err := os.Mkdir(cacheDir, 0o700); err != nil {
				t.Fatal(err)
			}
			writeTestCacheFiles(t, cacheDir, tt.files)
			beforeFiles := cacheDirSizes(t, cacheDir)
			beforeRows := deploymentIdentityRows(t, database)

			runtime, err := NewRuntime(t.Context(), databaseRuntimeOptions(t, database, cacheDir))
			if runtime != nil || !errors.Is(err, tt.wantErr) {
				t.Fatalf("NewRuntime = %v, %v; want %v", runtime, err, tt.wantErr)
			}
			if after := cacheDirSizes(t, cacheDir); !maps.Equal(beforeFiles, after) {
				t.Fatalf("cache directory after refusal = %v, want %v", after, beforeFiles)
			}
			if want, ok := tt.files[".synaps3-cache-id"]; ok {
				if after, err := os.ReadFile(filepath.Join(cacheDir, ".synaps3-cache-id")); err != nil || string(after) != want {
					t.Fatalf("identity file after refusal = %q, %v; want %q", after, err, want)
				}
			}
			if after := deploymentIdentityRows(t, database); !slices.EqualFunc(beforeRows, after, sameDeploymentIdentity) {
				t.Fatalf("deployment identity after refusal = %+v, want %+v", after, beforeRows)
			}
		})
	}
}

func writeTestCacheFiles(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for rel, data := range files {
		path := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// cacheDirSizes maps every path below root to its size, or -1 for a directory.
func cacheDirSizes(t *testing.T, root string) map[string]int64 {
	t.Helper()
	sizes := map[string]int64{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if entry.IsDir() {
			sizes[rel] = -1
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		sizes[rel] = info.Size()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return sizes
}

func deploymentIdentityRows(t *testing.T, database *bun.DB) []model.DeploymentIdentity {
	t.Helper()
	var rows []model.DeploymentIdentity
	if err := database.NewSelect().Model(&rows).Scan(t.Context()); err != nil {
		t.Fatal(err)
	}
	return rows
}

func sameDeploymentIdentity(a, b model.DeploymentIdentity) bool {
	if a.CacheID != b.CacheID || (a.CacheBoundAt == nil) != (b.CacheBoundAt == nil) {
		return false
	}
	return a.CacheBoundAt == nil || a.CacheBoundAt.Equal(*b.CacheBoundAt)
}
