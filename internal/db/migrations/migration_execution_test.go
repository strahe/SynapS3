package migrations

import (
	"bytes"
	"context"
	"errors"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/uptrace/bun"
	"github.com/uptrace/bun/migrate"
)

func TestMigrationUpFailureRollsBackAndDoesNotMark(t *testing.T) {
	db := newPostgresMigrationDB(t)
	ctx := t.Context()
	registry, err := discoverMigrations(fstest.MapFS{
		"2026999999_failure.tx.up.sql": {Data: []byte(`CREATE TABLE transaction_failure_probe (id INTEGER PRIMARY KEY);
--bun:split
SELECT 1 / 0;`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	migrator := newMigrator(db, registry)
	if err := migrator.Init(ctx); err != nil {
		t.Fatalf("initialize migrator: %v", err)
	}
	if _, err := migrator.Migrate(ctx); err == nil {
		t.Fatal("migration succeeded, want injected failure")
	}
	if exists, err := tableExists(ctx, db, "transaction_failure_probe"); err != nil || exists {
		t.Fatalf("failed up migration left DDL behind: exists=%t err=%v", exists, err)
	}
	assertAppliedMigrationCount(t, ctx, migrator, 0)
}

func TestDiscoveredSQLMigrationsFollowBaseline(t *testing.T) {
	db := newPostgresMigrationDB(t)
	ctx := t.Context()
	registry, err := discoverMigrations(fstest.MapFS{
		"2026090301_discovery_seed.tx.up.sql":  {Data: []byte(`INSERT INTO discovery_probe (id) VALUES (1);`)},
		"2026090201_discovery_probe.tx.up.sql": {Data: []byte(`CREATE TABLE discovery_probe (id INTEGER PRIMARY KEY, task_id BIGINT REFERENCES tasks(id));`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	registry.Add(Migrations.Sorted()[0])
	if err := validateTarget(ctx, db, registry); err != nil {
		t.Fatal(err)
	}
	migrator := newMigrator(db, registry)
	if err := migrator.Init(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := migrator.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var names []string
	if err := db.NewRaw("SELECT name FROM bun_migrations ORDER BY id").Scan(ctx, &names); err != nil ||
		!slices.Equal(names, []string{InitialSchemaName, "2026090201", "2026090301"}) {
		t.Fatalf("applied migrations=%v err=%v", names, err)
	}
	var ids []int
	if err := db.NewRaw("SELECT id FROM discovery_probe").Scan(ctx, &ids); err != nil || !slices.Equal(ids, []int{1}) {
		t.Fatalf("discovered migration rows=%v err=%v", ids, err)
	}
}

func TestMigrationsPreserveDataOnRepeatAndMarkerRecovery(t *testing.T) {
	withMigratedDB(t, func(t *testing.T, db *bun.DB) {
		ctx := t.Context()
		id := insertSchemaTestTask(t, db, "marker-survivor")
		signed := []byte{0x02, 0x00, 0xff}
		if _, err := db.ExecContext(ctx, `INSERT INTO wallet_operations
			(type, client_request_id, amount, status, tx_hash, signed_transaction, broadcast_attempted_at, submitted_at, created_at, updated_at)
			VALUES ('fund', 'signed-survivor', '1', 'submitted', 'tx-survivor', ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)`, signed); err != nil {
			t.Fatal(err)
		}
		before := appliedSchemaState(t, db)
		migrator := NewMigrator(db)
		for _, repairMarker := range []bool{false, true} {
			if repairMarker {
				registered := Migrations.Sorted()
				if _, err := db.ExecContext(ctx, "DELETE FROM bun_migrations WHERE name = ?", registered[len(registered)-1].Name); err != nil {
					t.Fatalf("remove last migration marker: %v", err)
				}
			}
			if err := ValidateTarget(ctx, db); err != nil {
				t.Fatalf("validate target before repeat migration: %v", err)
			}
			group, err := migrator.Migrate(ctx)
			if err != nil {
				t.Fatalf("repeat migration: %v", err)
			}
			wantApplied := 0
			if repairMarker {
				wantApplied = 1
			}
			if len(group.Migrations) != wantApplied {
				t.Fatalf("repeat applied %d migrations, want %d", len(group.Migrations), wantApplied)
			}
			assertAppliedMigrationCount(t, ctx, migrator, len(Migrations.Sorted()))
			var key string
			if err := db.NewRaw("SELECT subject_key FROM tasks WHERE id = ?", id).Scan(ctx, &key); err != nil {
				t.Fatalf("read task after repeat migration: %v", err)
			}
			if key != "marker-survivor" {
				t.Fatalf("repeat migration changed task key to %q", key)
			}
			var persisted []byte
			if err := db.NewRaw(`SELECT signed_transaction FROM wallet_operations WHERE client_request_id = 'signed-survivor'`).Scan(ctx, &persisted); err != nil || !bytes.Equal(persisted, signed) {
				t.Fatalf("repeat migration changed signed transaction: %v", err)
			}
			if after := appliedSchemaState(t, db); !slices.Equal(before, after) {
				t.Fatalf("repeat migration changed the application schema (repairMarker=%t)", repairMarker)
			}
		}
	})
}

// migrateBefore applies the migrations that precede name.
func migrateBefore(t *testing.T, db *bun.DB, name string) {
	t.Helper()
	earlier := migrate.NewMigrations()
	for _, migration := range Migrations.Sorted() {
		if migration.Name < name {
			earlier.Add(migration)
		}
	}
	before := newMigrator(db, earlier)
	if err := before.Init(t.Context()); err != nil {
		t.Fatalf("initialize migrator: %v", err)
	}
	if _, err := before.Migrate(t.Context()); err != nil {
		t.Fatalf("apply earlier migrations: %v", err)
	}
}

func TestEmptyObjectsUpgradeFromV012(t *testing.T) {
	db := newPostgresMigrationDB(t)
	ctx := t.Context()
	migrateBefore(t, db, "2026121301")
	if err := ValidateTarget(ctx, db); err != nil {
		t.Fatalf("validate v0.1.2 database: %v", err)
	}

	bucketID := insertSchemaTestBucket(t, db, "empty-object-migration")
	var contentID int64
	if err := db.QueryRowContext(ctx, `INSERT INTO storage_contents
		(bucket_id, content_size, checksum, requested_copies, created_at, updated_at)
		VALUES (?, 127, repeat('a', 64), 1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
		RETURNING id`, bucketID).Scan(&contentID); err != nil {
		t.Fatalf("insert existing content: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO objects (id, bucket_id, key, created_at, updated_at)
		VALUES (1, ?, 'existing.txt', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)`, bucketID); err != nil {
		t.Fatalf("insert object: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO object_versions
		(version_id, object_id, bucket_id, key, content_id, size, e_tag, content_type, is_delete_marker, created_at, updated_at)
		VALUES
		('v-data', 1, ?, 'existing.txt', ?, 127, 'etag', 'text/plain', FALSE, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
		('v-marker', 1, ?, 'existing.txt', NULL, 0, '', '', TRUE, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)`,
		bucketID, contentID, bucketID); err != nil {
		t.Fatalf("insert existing versions: %v", err)
	}

	if _, err := NewMigrator(db).Migrate(ctx); err != nil {
		t.Fatalf("upgrade from v0.1.2: %v", err)
	}

	for _, column := range appliedTableColumns(t, db, "object_versions") {
		if column.Name == "inline_data" {
			t.Fatal("object_versions contains an inline_data column")
		}
	}
	var versions []struct {
		VersionID string `bun:"version_id"`
		ContentID *int64 `bun:"content_id"`
		Size      int64  `bun:"size"`
	}
	if err := db.NewRaw(`SELECT version_id, content_id, size
		FROM object_versions ORDER BY version_id`).Scan(ctx, &versions); err != nil {
		t.Fatalf("read versions after migration: %v", err)
	}
	if len(versions) != 2 {
		t.Fatalf("versions after migration = %d, want 2", len(versions))
	}
	data, marker := versions[0], versions[1]
	if data.VersionID != "v-data" || data.ContentID == nil || *data.ContentID != contentID || data.Size != 127 {
		t.Fatalf("data version after migration = %+v", data)
	}
	if marker.VersionID != "v-marker" || marker.ContentID != nil || marker.Size != 0 {
		t.Fatalf("delete marker after migration = %+v", marker)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO object_versions
		(version_id, object_id, bucket_id, key, size, e_tag, created_at, updated_at)
		VALUES ('v-empty', 1, ?, 'existing.txt', 0, 'empty', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)`, bucketID); err != nil {
		t.Fatalf("insert empty version after upgrade: %v", err)
	}
}

func TestBucketEncryptionMigrationKeepsExistingVersions(t *testing.T) {
	const name = "2026121302"
	db := newPostgresMigrationDB(t)
	ctx := t.Context()
	migrateBefore(t, db, name)

	bucketID := insertSchemaTestBucket(t, db, "bucket-encryption-migration")
	contentID := insertSchemaTestContent(t, db, bucketID, "existing-content")
	if _, err := db.ExecContext(ctx, `INSERT INTO objects (id, bucket_id, key, created_at, updated_at)
		VALUES (1, ?, 'existing.txt', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)`, bucketID); err != nil {
		t.Fatalf("insert object: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO object_versions
		(version_id, object_id, bucket_id, key, content_id, size, e_tag, created_at, updated_at)
		VALUES ('v-existing', 1, ?, 'existing.txt', ?, 1, 'etag', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)`, bucketID, contentID); err != nil {
		t.Fatalf("insert existing version: %v", err)
	}

	type migrated struct {
		ObjectSize  int64 `bun:"object_size"`
		ContentKeys int   `bun:"content_keys"`
	}
	want := migrated{ObjectSize: 1, ContentKeys: 1}
	read := func(run string) {
		t.Helper()
		var got migrated
		if err := db.NewRaw(`SELECT object_size,
				(SELECT COUNT(*) FROM pg_constraint
					WHERE conrelid = 'object_versions'::regclass AND confrelid = 'storage_contents'::regclass) AS content_keys
			FROM storage_contents WHERE id = ?`, contentID).Scan(ctx, &got); err != nil {
			t.Fatalf("read content after %s: %v", run, err)
		}
		if got != want {
			t.Fatalf("content after %s = %+v, want %+v", run, got, want)
		}
	}

	if _, err := NewMigrator(db).Migrate(ctx); err != nil {
		t.Fatalf("apply bucket encryption migration: %v", err)
	}
	read("apply")
	if _, err := db.ExecContext(ctx, "DELETE FROM bun_migrations WHERE name = ?", name); err != nil {
		t.Fatalf("remove migration marker: %v", err)
	}
	if _, err := NewMigrator(db).Migrate(ctx); err != nil {
		t.Fatalf("rerun bucket encryption migration: %v", err)
	}
	read("rerun")
}

func TestCacheBindingMigrationLeavesExistingIdentityPending(t *testing.T) {
	const name = "2026121301"
	db := newPostgresMigrationDB(t)
	ctx := t.Context()
	migrateBefore(t, db, name)
	createdAt := time.Date(2026, time.March, 4, 5, 6, 7, 0, time.UTC)
	if _, err := db.ExecContext(ctx, `INSERT INTO deployment_identity (id, payer, chain_id, created_at)
		VALUES (1, '0x00000000000000000000000000000000000000a1', 314159, ?)`, createdAt); err != nil {
		t.Fatalf("insert existing identity: %v", err)
	}

	if _, err := NewMigrator(db).Migrate(ctx); err != nil {
		t.Fatalf("apply cache binding migration: %v", err)
	}

	var identity struct {
		Payer        string     `bun:"payer"`
		ChainID      int64      `bun:"chain_id"`
		CacheID      string     `bun:"cache_id"`
		CacheBoundAt *time.Time `bun:"cache_bound_at"`
		CreatedAt    time.Time  `bun:"created_at"`
	}
	if err := db.NewRaw(`SELECT payer, chain_id, cache_id, cache_bound_at, created_at FROM deployment_identity`).Scan(ctx, &identity); err != nil {
		t.Fatalf("read identity after migration: %v", err)
	}
	if !regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`).MatchString(identity.CacheID) ||
		identity.CacheBoundAt != nil || identity.Payer != "0x00000000000000000000000000000000000000a1" ||
		identity.ChainID != 314159 || !identity.CreatedAt.Equal(createdAt) {
		t.Fatalf("identity after migration = %+v", identity)
	}

	if _, err := db.ExecContext(ctx, "DELETE FROM bun_migrations WHERE name = ?", name); err != nil {
		t.Fatalf("remove migration marker: %v", err)
	}
	if _, err := NewMigrator(db).Migrate(ctx); err != nil {
		t.Fatalf("rerun cache binding migration: %v", err)
	}
	var rerun string
	if err := db.NewRaw(`SELECT cache_id FROM deployment_identity`).Scan(ctx, &rerun); err != nil || rerun != identity.CacheID {
		t.Fatalf("cache_id after rerun = %q, %v; want %q", rerun, err, identity.CacheID)
	}
}

// A partial baseline with an empty marker is refused unchanged, both before
// startup migrates and by the baseline itself, so migration execution cannot alter it.
func TestPartialBaselineWithEmptyMarkerIsRefusedUnchanged(t *testing.T) {
	db := newPostgresMigrationDB(t)
	ctx := t.Context()
	migrator := NewMigrator(db)
	if err := migrator.Init(ctx); err != nil {
		t.Fatalf("initialize migrator: %v", err)
	}
	if _, err := db.ExecContext(ctx, "CREATE TABLE s3_accounts (access_key TEXT PRIMARY KEY)"); err != nil {
		t.Fatalf("create partial baseline: %v", err)
	}
	if err := ValidateTarget(ctx, db); !errors.Is(err, ErrIncompatibleDatabase) {
		t.Fatalf("ValidateTarget = %v, want ErrIncompatibleDatabase", err)
	}
	if _, err := migrator.Migrate(ctx); !errors.Is(err, ErrIncompatibleDatabase) {
		t.Fatalf("Migrate = %v, want ErrIncompatibleDatabase", err)
	}
	assertAppliedMigrationCount(t, ctx, migrator, 0)
	if tables := applicationSchemaTables(t, db); !slices.Equal(tables, []string{"s3_accounts"}) {
		t.Fatalf("partial baseline tables after refusal = %v", tables)
	}
	if columns := appliedTableColumns(t, db, "s3_accounts"); len(columns) != 1 || columns[0].Name != "access_key" {
		t.Fatalf("partial baseline columns after refusal = %v", columns)
	}
}

func TestCompleteBaselineWithoutMetadataIsRefusedUnchanged(t *testing.T) {
	withMigratedDB(t, func(t *testing.T, db *bun.DB) {
		ctx := t.Context()
		id := insertSchemaTestTask(t, db, "unowned-baseline")
		before := appliedSchemaState(t, db)
		if _, err := db.ExecContext(ctx, "DROP TABLE bun_migrations"); err != nil {
			t.Fatal(err)
		}
		if err := ValidateTarget(ctx, db); !errors.Is(err, ErrIncompatibleDatabase) {
			t.Fatalf("ValidateTarget=%v, want incompatible database", err)
		}
		if exists, err := tableExists(ctx, db, "bun_migrations"); err != nil || exists {
			t.Fatalf("metadata after refusal: exists=%t err=%v", exists, err)
		}
		var key string
		if err := db.NewRaw("SELECT subject_key FROM tasks WHERE id = ?", id).Scan(ctx, &key); err != nil || key != "unowned-baseline" {
			t.Fatalf("task after refusal=%q err=%v", key, err)
		}
		if after := appliedSchemaState(t, db); !slices.Equal(before, after) {
			t.Fatal("target validation changed the application schema")
		}
	})
}

func TestBaselineRollbackIsRefusedUnchanged(t *testing.T) {
	withMigratedDB(t, func(t *testing.T, db *bun.DB) {
		ctx := t.Context()
		id := insertSchemaTestTask(t, db, "rollback-survivor")
		before := appliedSchemaState(t, db)
		migrator := NewMigrator(db)
		if _, err := migrator.Rollback(ctx); err == nil || !strings.Contains(err.Error(), "cannot be rolled back") {
			t.Fatalf("baseline rollback error = %v", err)
		}
		assertAppliedMigrationCount(t, ctx, migrator, len(Migrations.Sorted()))
		var key string
		if err := db.NewRaw("SELECT subject_key FROM tasks WHERE id = ?", id).Scan(ctx, &key); err != nil || key != "rollback-survivor" {
			t.Fatalf("task after rollback=%q err=%v", key, err)
		}
		if after := appliedSchemaState(t, db); !slices.Equal(before, after) {
			t.Fatal("refused rollback changed the application schema")
		}
	})
}

func assertAppliedMigrationCount(t *testing.T, ctx context.Context, migrator *migrate.Migrator, want int) {
	t.Helper()
	applied, err := migrator.AppliedMigrations(ctx)
	if err != nil {
		t.Fatalf("read applied migrations: %v", err)
	}
	if len(applied) != want {
		t.Fatalf("applied migration count = %d, want %d", len(applied), want)
	}
}
