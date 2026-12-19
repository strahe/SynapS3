package cache

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/testwait"
)

func newTestCache(t *testing.T) *Filesystem {
	t.Helper()
	dir := t.TempDir()
	fs, err := NewFilesystem(dir, 0)
	if err != nil {
		t.Fatalf("NewFilesystem: %v", err)
	}
	return fs
}

func TestNewFilesystemCreatesRootWithPrivatePermissions(t *testing.T) {
	root := filepath.Join(t.TempDir(), "synaps3-cache")

	fs, err := NewFilesystem(root, 0)
	if err != nil {
		t.Fatalf("NewFilesystem: %v", err)
	}
	if fs.RootDir() != root {
		t.Fatalf("RootDir() = %q, want %q", fs.RootDir(), root)
	}

	info, err := os.Stat(root)
	if err != nil {
		t.Fatalf("Stat(%q): %v", root, err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", root)
	}
	if runtime.GOOS != "windows" {
		if got := info.Mode().Perm(); got != 0o700 {
			t.Fatalf("cache root mode = %o, want 700", got)
		}
	}
}

func TestNewFilesystemTightensExistingRootPermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX permission bits are not meaningful on Windows")
	}

	root := filepath.Join(t.TempDir(), "synaps3-cache")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	if _, err := NewFilesystem(root, 0); err != nil {
		t.Fatalf("NewFilesystem: %v", err)
	}

	info, err := os.Stat(root)
	if err != nil {
		t.Fatalf("Stat(%q): %v", root, err)
	}
	if got := info.Mode().Perm(); got != 0o700 {
		t.Fatalf("existing cache root mode = %o, want 700", got)
	}
}

func TestPutGetRoundtrip(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()
	data := []byte("hello world")

	info, err := fs.Put(ctx, "bkt", "key1", bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	if info.Size != int64(len(data)) {
		t.Errorf("Size = %d, want %d", info.Size, len(data))
	}

	wantMD5 := md5.Sum(data)
	if info.ETag != hex.EncodeToString(wantMD5[:]) {
		t.Errorf("ETag = %s, want %s", info.ETag, hex.EncodeToString(wantMD5[:]))
	}

	wantSHA := sha256.Sum256(data)
	if info.Checksum != hex.EncodeToString(wantSHA[:]) {
		t.Errorf("Checksum = %s, want %s", info.Checksum, hex.EncodeToString(wantSHA[:]))
	}

	rc, getInfo, err := fs.Get(ctx, "bkt", "key1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer func() { _ = rc.Close() }()

	got, _ := io.ReadAll(rc)
	if !bytes.Equal(got, data) {
		t.Errorf("Get data = %q, want %q", got, data)
	}
	if getInfo.Size != int64(len(data)) {
		t.Errorf("Get Size = %d, want %d", getInfo.Size, len(data))
	}
}

func TestPutOverwrite(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()

	data1 := []byte("version1")
	data2 := []byte("version2-longer")

	_, err := fs.Put(ctx, "bkt", "key", bytes.NewReader(data1), int64(len(data1)))
	if err != nil {
		t.Fatalf("Put v1: %v", err)
	}
	if fs.UsedBytes() != int64(len(data1)) {
		t.Errorf("UsedBytes after v1 = %d, want %d", fs.UsedBytes(), len(data1))
	}

	_, err = fs.Put(ctx, "bkt", "key", bytes.NewReader(data2), int64(len(data2)))
	if err != nil {
		t.Fatalf("Put v2: %v", err)
	}
	// UsedBytes should reflect the new file, not sum of old + new.
	if fs.UsedBytes() != int64(len(data2)) {
		t.Errorf("UsedBytes after v2 = %d, want %d", fs.UsedBytes(), len(data2))
	}

	rc, _, _ := fs.Get(ctx, "bkt", "key")
	defer func() { _ = rc.Close() }()
	got, _ := io.ReadAll(rc)
	if !bytes.Equal(got, data2) {
		t.Errorf("Get after overwrite = %q, want %q", got, data2)
	}
}

func TestDeleteAndExists(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()
	data := []byte("to-delete")

	_, _ = fs.Put(ctx, "bkt", "key", bytes.NewReader(data), int64(len(data)))

	if !fs.Exists(ctx, "bkt", "key") {
		t.Error("Exists = false after Put, want true")
	}

	if err := fs.Delete(ctx, "bkt", "key"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	if fs.Exists(ctx, "bkt", "key") {
		t.Error("Exists = true after Delete, want false")
	}

	if fs.UsedBytes() != 0 {
		t.Errorf("UsedBytes after Delete = %d, want 0", fs.UsedBytes())
	}
}

func TestDeleteIdempotent(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()

	// Deleting a non-existent key should not error.
	if err := fs.Delete(ctx, "bkt", "nonexistent"); err != nil {
		t.Errorf("Delete non-existent: %v", err)
	}
}

func TestGetNonExistent(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()

	_, _, err := fs.Get(ctx, "bkt", "nope")
	if !os.IsNotExist(err) {
		t.Errorf("Get non-existent: err = %v, want os.ErrNotExist", err)
	}
}

func TestUsedBytesTracking(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()

	if fs.UsedBytes() != 0 {
		t.Fatalf("initial UsedBytes = %d, want 0", fs.UsedBytes())
	}

	d1 := []byte("aaaa")    // 4 bytes
	d2 := []byte("bbbbbbb") // 7 bytes

	_, _ = fs.Put(ctx, "b", "k1", bytes.NewReader(d1), int64(len(d1)))
	if fs.UsedBytes() != 4 {
		t.Errorf("after k1: UsedBytes = %d, want 4", fs.UsedBytes())
	}

	_, _ = fs.Put(ctx, "b", "k2", bytes.NewReader(d2), int64(len(d2)))
	if fs.UsedBytes() != 11 {
		t.Errorf("after k2: UsedBytes = %d, want 11", fs.UsedBytes())
	}

	_ = fs.Delete(ctx, "b", "k1")
	if fs.UsedBytes() != 7 {
		t.Errorf("after delete k1: UsedBytes = %d, want 7", fs.UsedBytes())
	}

	_ = fs.Delete(ctx, "b", "k2")
	if fs.UsedBytes() != 0 {
		t.Errorf("after delete k2: UsedBytes = %d, want 0", fs.UsedBytes())
	}
}

func TestBucketDir(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()

	if err := fs.CreateBucketDir(ctx, "mybucket"); err != nil {
		t.Fatalf("CreateBucketDir: %v", err)
	}

	p := filepath.Join(fs.root, "mybucket")
	info, err := os.Stat(p)
	if err != nil {
		t.Errorf("bucket dir not created: %v", err)
	}
	if runtime.GOOS != "windows" && info != nil {
		if got := info.Mode().Perm(); got != 0o700 {
			t.Fatalf("bucket dir mode = %o, want 700", got)
		}
	}

	if err := fs.DeleteBucketDir(ctx, "mybucket"); err != nil {
		t.Fatalf("DeleteBucketDir: %v", err)
	}

	if _, err := os.Stat(p); !os.IsNotExist(err) {
		t.Errorf("bucket dir still exists after delete")
	}
}

func TestDeleteBucketDirAccounting(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()

	_, _ = fs.Put(ctx, "bkt", "a", strings.NewReader("aaa"), 3)
	_, _ = fs.Put(ctx, "bkt", "b", strings.NewReader("bbbbb"), 5)
	_, _ = fs.Put(ctx, "other", "c", strings.NewReader("cc"), 2)

	if fs.UsedBytes() != 10 {
		t.Fatalf("UsedBytes = %d, want 10", fs.UsedBytes())
	}

	if err := fs.DeleteBucketDir(ctx, "bkt"); err != nil {
		t.Fatalf("DeleteBucketDir: %v", err)
	}

	// Should have subtracted the 8 bytes from "bkt" files.
	if fs.UsedBytes() != 2 {
		t.Errorf("UsedBytes after DeleteBucketDir = %d, want 2", fs.UsedBytes())
	}
}

func TestPathTraversal(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()

	cases := []struct {
		bucket, key string
	}{
		{"../escape", "key"},
		{"bkt", "../../etc/passwd"},
		{"bucket-a", "../bucket-b/secret"},
		{"bucket-a/../bucket-b", "secret"},
		{"bucket-a/..", "root-secret"},
		{"..", ".."},
		{"bkt/../..", "key"},
	}

	for _, tc := range cases {
		t.Run(tc.bucket+"/"+tc.key, func(t *testing.T) {
			_, err := fs.Put(ctx, tc.bucket, tc.key, strings.NewReader("bad"), 3)
			if err != ErrInvalidPath {
				t.Errorf("Put: err = %v, want ErrInvalidPath", err)
			}

			_, _, err = fs.Get(ctx, tc.bucket, tc.key)
			if err != ErrInvalidPath {
				t.Errorf("Get: err = %v, want ErrInvalidPath", err)
			}

			err = fs.Delete(ctx, tc.bucket, tc.key)
			if err != ErrInvalidPath {
				t.Errorf("Delete: err = %v, want ErrInvalidPath", err)
			}

			if fs.Exists(ctx, tc.bucket, tc.key) {
				t.Error("Exists = true for traversal path")
			}
		})
	}

	// Bucket dir operations
	err := fs.CreateBucketDir(ctx, "../escape")
	if err != ErrInvalidPath {
		t.Errorf("CreateBucketDir: err = %v, want ErrInvalidPath", err)
	}

	err = fs.DeleteBucketDir(ctx, "../escape")
	if err != ErrInvalidPath {
		t.Errorf("DeleteBucketDir: err = %v, want ErrInvalidPath", err)
	}

	// Empty bucket must not resolve to cache root (prevents os.RemoveAll(root)).
	err = fs.DeleteBucketDir(ctx, "")
	if err != ErrInvalidPath {
		t.Errorf("DeleteBucketDir empty bucket: err = %v, want ErrInvalidPath", err)
	}
	err = fs.DeleteBucketDir(ctx, ".")
	if err != ErrInvalidPath {
		t.Errorf("DeleteBucketDir dot bucket: err = %v, want ErrInvalidPath", err)
	}

	_, err = putPart(fs, ctx, "../upload-escape", 1, strings.NewReader("bad"), 3)
	if err != ErrInvalidPath {
		t.Errorf("PutPart traversal upload: err = %v, want ErrInvalidPath", err)
	}

	err = fs.DeleteUpload(ctx, "../upload-escape")
	if err != ErrInvalidPath {
		t.Errorf("DeleteUpload traversal upload: err = %v, want ErrInvalidPath", err)
	}
}

func TestStartupWalk(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// Create a first cache, put some files.
	fs1, err := NewFilesystem(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = fs1.Put(ctx, "b", "k1", strings.NewReader("aaaa"), 4)
	_, _ = fs1.Put(ctx, "b", "k2", strings.NewReader("bbb"), 3)

	// Simulate a stale temp file.
	tmpFile := filepath.Join(dir, "b", ".synaps3-stale.tmp")
	_ = os.WriteFile(tmpFile, []byte("stale"), 0o644)

	// Create a new cache from the same dir — should recover usedBytes and remove temp.
	fs2, err := NewFilesystem(dir, 0)
	if err != nil {
		t.Fatal(err)
	}

	if fs2.UsedBytes() != 7 { // 4 + 3 (temp file should not be counted)
		t.Errorf("recovered UsedBytes = %d, want 7", fs2.UsedBytes())
	}

	if _, err := os.Stat(tmpFile); !os.IsNotExist(err) {
		t.Error("stale temp file was not removed on startup")
	}
}

func TestStartupWalkReadsLargeDirectoriesCompletely(t *testing.T) {
	root := t.TempDir()
	var want int64
	var kept, stale []string
	write := func(rel string, size int) {
		t.Helper()
		path := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, bytes.Repeat([]byte("x"), size), 0o600); err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(filepath.Base(rel), ".synaps3-") && strings.HasSuffix(rel, ".tmp") {
			stale = append(stale, path)
			return
		}
		kept = append(kept, path)
		want += int64(size)
	}
	for i := range 2*startupWalkBatch + 7 {
		write(filepath.Join("bucket", ".contents", fmt.Sprintf("%d", i)), i%13+1)
		if i%50 == 0 {
			write(filepath.Join("bucket", ".contents", fmt.Sprintf(".synaps3-%d.tmp", i)), 5)
		}
	}
	write(filepath.Join("bucket", ".quarantine", "3"), 11)
	write(filepath.Join("bucket", ".quarantine", ".synaps3-q.tmp"), 5)
	write(filepath.Join("bucket", "a", "b", "key"), 17)
	write(filepath.Join("other", "key.tmp"), 19)
	write(filepath.Join("other", ".synaps3-notes"), 23)
	write(filepath.Join(".multipart", "upload", "1"), 29)
	write(filepath.Join(".multipart", "upload", ".synaps3-p.tmp"), 5)

	fs, err := NewFilesystem(root, 0)
	if err != nil {
		t.Fatalf("NewFilesystem: %v", err)
	}
	if got := fs.UsedBytes(); got != want {
		t.Fatalf("UsedBytes = %d, want %d", got, want)
	}
	for _, path := range stale {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("stale temp file %s remains: %v", path, err)
		}
	}
	for _, path := range kept {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("file %s was not kept: %v", path, err)
		}
	}
}

func TestCapacityEnforcement(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// Create a cache with 10-byte limit.
	fs, err := NewFilesystem(dir, 10)
	if err != nil {
		t.Fatal(err)
	}

	// First write: 8 bytes — should succeed.
	_, err = fs.Put(ctx, "b", "k1", strings.NewReader("12345678"), 8)
	if err != nil {
		t.Fatalf("Put within capacity: %v", err)
	}

	// Second write: 5 bytes — would exceed 10-byte limit.
	_, err = fs.Put(ctx, "b", "k2", strings.NewReader("12345"), 5)
	if err != ErrCacheFull {
		t.Errorf("Put exceeding capacity: err = %v, want ErrCacheFull", err)
	}

	// The old file stays on disk until the overwrite replaces it, so the
	// overwrite needs room beside it; afterwards only the new bytes count.
	_, err = fs.Put(ctx, "b", "k1", strings.NewReader("ab"), 2)
	if err != nil {
		t.Fatalf("Put overwrite within capacity: %v", err)
	}

	if fs.UsedBytes() != 2 {
		t.Errorf("UsedBytes = %d, want 2", fs.UsedBytes())
	}

	// Now 8 bytes free — 5-byte write should succeed.
	_, err = fs.Put(ctx, "b", "k2", strings.NewReader("12345"), 5)
	if err != nil {
		t.Fatalf("Put after freeing space: %v", err)
	}
}

func TestPutPartCapacityEnforcement(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	fs, err := NewFilesystem(dir, 10)
	if err != nil {
		t.Fatalf("NewFilesystem: %v", err)
	}

	if _, err := putPart(fs, ctx, "up-cap", 1, strings.NewReader("12345678"), 8); err != nil {
		t.Fatalf("PutPart within capacity: %v", err)
	}
	if fs.UsedBytes() != 8 {
		t.Fatalf("UsedBytes after first part = %d, want 8", fs.UsedBytes())
	}

	if _, err := putPart(fs, ctx, "up-cap", 2, strings.NewReader("12345"), 5); err != ErrCacheFull {
		t.Fatalf("PutPart over capacity err = %v, want ErrCacheFull", err)
	}
	if fs.UsedBytes() != 8 {
		t.Fatalf("UsedBytes after failed part = %d, want 8", fs.UsedBytes())
	}
	failedPart, err := fs.partPath("up-cap", 2)
	if err != nil {
		t.Fatalf("partPath: %v", err)
	}
	if _, err := os.Stat(failedPart); !os.IsNotExist(err) {
		t.Fatalf("failed part exists: %v", err)
	}

	if _, err := putPart(fs, ctx, "up-cap", 1, strings.NewReader("ab"), 2); err != nil {
		t.Fatalf("PutPart overwrite within capacity: %v", err)
	}
	if fs.UsedBytes() != 2 {
		t.Fatalf("UsedBytes after smaller overwrite = %d, want 2", fs.UsedBytes())
	}

	if _, err := putPart(fs, ctx, "up-cap", 2, strings.NewReader("12345"), 5); err != nil {
		t.Fatalf("PutPart after freeing space: %v", err)
	}
	if fs.UsedBytes() != 7 {
		t.Fatalf("UsedBytes after second part = %d, want 7", fs.UsedBytes())
	}
}

func TestAssemblePartsCapacityEnforcement(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	fs, err := NewFilesystem(dir, 15)
	if err != nil {
		t.Fatalf("NewFilesystem: %v", err)
	}

	if _, err := putPart(fs, ctx, "up-assemble-cap", 1, strings.NewReader("12345"), 5); err != nil {
		t.Fatalf("PutPart 1: %v", err)
	}
	if _, err := putPart(fs, ctx, "up-assemble-cap", 2, strings.NewReader("67890"), 5); err != nil {
		t.Fatalf("PutPart 2: %v", err)
	}
	if fs.UsedBytes() != 10 {
		t.Fatalf("UsedBytes after parts = %d, want 10", fs.UsedBytes())
	}

	// The parts stay until the upload is deleted, so assembly needs room for a
	// second copy of their bytes and is refused before it writes any.
	if _, _, err := fs.AssemblePartsStaged(ctx, "bkt", "key", "up-assemble-cap", []int{1, 2}, nil); err != ErrCacheFull {
		t.Fatalf("AssemblePartsStaged over capacity err = %v, want ErrCacheFull", err)
	}
	if fs.UsedBytes() != 10 {
		t.Fatalf("UsedBytes after failed assemble = %d, want 10", fs.UsedBytes())
	}
	target, err := fs.safePath("bkt", "key")
	if err != nil {
		t.Fatalf("safePath: %v", err)
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatalf("assembled target exists: %v", err)
	}
}

func TestCapacityExactBoundary(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// Cache with 10-byte limit.
	fs, err := NewFilesystem(dir, 10)
	if err != nil {
		t.Fatal(err)
	}

	// Write exactly 10 bytes — should succeed (exact fit).
	_, err = fs.Put(ctx, "b", "k1", strings.NewReader("1234567890"), 10)
	if err != nil {
		t.Fatalf("Put at exact capacity: %v", err)
	}
	if fs.UsedBytes() != 10 {
		t.Errorf("UsedBytes = %d, want 10", fs.UsedBytes())
	}

	// Write 1 more byte — should fail.
	_, err = fs.Put(ctx, "b", "k2", strings.NewReader("x"), 1)
	if err != ErrCacheFull {
		t.Errorf("Put over capacity: err = %v, want ErrCacheFull", err)
	}
}

// unreadBody fails the test when a write reads a body it should have refused.
type unreadBody struct{ t *testing.T }

func (b unreadBody) Read([]byte) (int, error) {
	b.t.Error("refused write read its body")
	return 0, io.EOF
}

func TestPutStagedHoldsCapacityUntilCommitOrRollback(t *testing.T) {
	ctx := context.Background()
	fs, err := NewFilesystem(t.TempDir(), 10)
	if err != nil {
		t.Fatalf("NewFilesystem: %v", err)
	}

	// Declares 6 bytes but supplies 4.
	first, err := fs.PutStaged(ctx, "bkt", "first", strings.NewReader("1234"), 6)
	if err != nil {
		t.Fatalf("PutStaged first: %v", err)
	}
	if got := fs.CapacitySnapshot(); got != (CapacitySnapshot{ReservedBytes: 6, MaxBytes: 10}) {
		t.Fatalf("staged capacity = %+v", got)
	}
	for _, size := range []int64{5, 8, 7} {
		if _, err := fs.PutStaged(ctx, "bkt", "second", unreadBody{t}, size); err != ErrCacheFull {
			t.Fatalf("PutStaged beside held capacity err = %v, want ErrCacheFull", err)
		}
	}
	if got := fs.ConsumeRefusedWriteBytes(); got != 8 {
		t.Fatalf("ConsumeRefusedWriteBytes = %d, want 8", got)
	}
	if fs.ConsumeRefusedWriteBytes() != 0 {
		t.Fatal("ConsumeRefusedWriteBytes reported the same refusal twice")
	}

	// Commit charges the bytes written and releases the rest of the hold.
	if err := first.Commit(); err != nil {
		t.Fatalf("Commit first: %v", err)
	}
	if fs.UsedBytes() != 4 {
		t.Fatalf("UsedBytes after commit = %d, want 4", fs.UsedBytes())
	}
	if got := fs.CapacitySnapshot(); got != (CapacitySnapshot{UsedBytes: 4, MaxBytes: 10}) {
		t.Fatalf("committed capacity = %+v", got)
	}

	second, err := fs.PutStaged(ctx, "bkt", "second", strings.NewReader("123456"), 6)
	if err != nil {
		t.Fatalf("PutStaged second: %v", err)
	}
	if err := second.Rollback(); err != nil {
		t.Fatalf("Rollback second: %v", err)
	}
	if _, err := fs.Put(ctx, "bkt", "third", strings.NewReader("abcdef"), 6); err != nil {
		t.Fatalf("Put after rollback released its hold: %v", err)
	}
	if fs.UsedBytes() != 10 {
		t.Fatalf("UsedBytes = %d, want 10", fs.UsedBytes())
	}
}

func TestWriteRejectsBodyLongerThanDeclaredSize(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name  string
		write func(fs *Filesystem, body string, size int64) error
	}{
		{name: "Put", write: func(fs *Filesystem, body string, size int64) error {
			_, err := fs.Put(ctx, "bkt", "key", strings.NewReader(body), size)
			return err
		}},
		{name: "PutPart", write: func(fs *Filesystem, body string, size int64) error {
			_, err := putPart(fs, ctx, "upload", 1, strings.NewReader(body), size)
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs, err := NewFilesystem(t.TempDir(), 10)
			if err != nil {
				t.Fatalf("NewFilesystem: %v", err)
			}

			if err := tt.write(fs, "12345", 4); !errors.Is(err, ErrSizeExceeded) {
				t.Fatalf("longer body err = %v, want ErrSizeExceeded", err)
			}
			if fs.UsedBytes() != 0 {
				t.Fatalf("rejected write left %d bytes in the cache", fs.UsedBytes())
			}
			if err := tt.write(fs, "1234567890", 10); err != nil {
				t.Fatalf("write after rejected write released its hold: %v", err)
			}
		})
	}
}

func TestPutRefusesDeclaredSizeThatOverflowsAccounting(t *testing.T) {
	ctx := context.Background()
	fs, err := NewFilesystem(t.TempDir(), 10)
	if err != nil {
		t.Fatalf("NewFilesystem: %v", err)
	}
	if _, err := fs.Put(ctx, "bkt", "seed", strings.NewReader("a"), 1); err != nil {
		t.Fatalf("Put: %v", err)
	}

	if _, err := fs.PutStaged(ctx, "bkt", "huge", unreadBody{t}, math.MaxInt64); err != ErrCacheFull {
		t.Fatalf("PutStaged of MaxInt64 bytes err = %v, want ErrCacheFull", err)
	}
	// Nothing was held, so a write that fits is still admitted.
	if _, err := fs.Put(ctx, "bkt", "fits", strings.NewReader("123456789"), 9); err != nil {
		t.Fatalf("Put after refused huge write: %v", err)
	}
}

func TestConcurrentWritesStayWithinCapacity(t *testing.T) {
	ctx := context.Background()
	fs, err := NewFilesystem(t.TempDir(), 10)
	if err != nil {
		t.Fatalf("NewFilesystem: %v", err)
	}

	const writers = 10
	errs := make([]error, writers)
	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			_, errs[i] = fs.Put(ctx, "bkt", fmt.Sprintf("key-%d", i), strings.NewReader("abc"), 3)
		})
	}
	wg.Wait()

	var stored int64
	for i, err := range errs {
		switch {
		case err == nil:
			stored += 3
		case err != ErrCacheFull:
			t.Fatalf("writer %d err = %v, want nil or ErrCacheFull", i, err)
		}
	}
	if stored > 10 {
		t.Fatalf("stored %d bytes in a 10-byte cache", stored)
	}
	if fs.UsedBytes() != stored {
		t.Fatalf("UsedBytes = %d, want %d", fs.UsedBytes(), stored)
	}
}

func TestConcurrentPuts(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()
	const goroutines = 10

	var wg sync.WaitGroup
	errs := make([]error, goroutines)

	for i := range goroutines {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			data := bytes.Repeat([]byte{byte(idx)}, 100)
			_, errs[idx] = fs.Put(ctx, "bkt", "same-key", bytes.NewReader(data), int64(len(data)))
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("goroutine %d: Put error: %v", i, err)
		}
	}

	// After concurrent writes, the file should contain exactly one version.
	rc, info, err := fs.Get(ctx, "bkt", "same-key")
	if err != nil {
		t.Fatalf("Get after concurrent puts: %v", err)
	}
	_ = rc.Close()

	if info.Size != 100 {
		t.Errorf("Size = %d, want 100", info.Size)
	}

	// Per-key lock guarantees accurate accounting after concurrent writes.
	if fs.UsedBytes() != 100 {
		t.Errorf("UsedBytes after concurrent puts = %d, want 100", fs.UsedBytes())
	}
}

func TestNestedKeys(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()

	data := []byte("nested-value")
	_, err := fs.Put(ctx, "bkt", "a/b/c/deep.txt", bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("Put nested key: %v", err)
	}

	rc, _, err := fs.Get(ctx, "bkt", "a/b/c/deep.txt")
	if err != nil {
		t.Fatalf("Get nested key: %v", err)
	}
	defer func() { _ = rc.Close() }()

	got, _ := io.ReadAll(rc)
	if !bytes.Equal(got, data) {
		t.Errorf("nested key data = %q, want %q", got, data)
	}
}

// --- Multipart tests ---

func TestPutPartAndAssemble(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()

	part1Data := []byte("hello ")
	part2Data := []byte("world")

	info1, err := putPart(fs, ctx, "upload-1", 1, bytes.NewReader(part1Data), int64(len(part1Data)))
	if err != nil {
		t.Fatalf("PutPart 1: %v", err)
	}
	if info1.Size != int64(len(part1Data)) {
		t.Errorf("PutPart 1 size = %d, want %d", info1.Size, len(part1Data))
	}
	wantMD5 := md5.Sum(part1Data)
	if info1.ETag != hex.EncodeToString(wantMD5[:]) {
		t.Errorf("PutPart 1 ETag wrong")
	}

	info2, err := putPart(fs, ctx, "upload-1", 2, bytes.NewReader(part2Data), int64(len(part2Data)))
	if err != nil {
		t.Fatalf("PutPart 2: %v", err)
	}
	if info2.Size != int64(len(part2Data)) {
		t.Errorf("PutPart 2 size = %d, want %d", info2.Size, len(part2Data))
	}

	// UsedBytes should track parts
	if fs.UsedBytes() != int64(len(part1Data)+len(part2Data)) {
		t.Errorf("UsedBytes after parts = %d, want %d", fs.UsedBytes(), len(part1Data)+len(part2Data))
	}

	// Assemble
	staged, partETags, err := fs.AssemblePartsStaged(ctx, "bkt", "assembled-key", "upload-1", []int{1, 2}, nil)
	if err != nil {
		t.Fatalf("AssemblePartsStaged: %v", err)
	}
	if err := staged.Commit(); err != nil {
		t.Fatalf("commit assembled: %v", err)
	}
	assembled := staged.Info

	expectedData := append([]byte{}, part1Data...)
	expectedData = append(expectedData, part2Data...)

	if assembled.Size != int64(len(expectedData)) {
		t.Errorf("assembled size = %d, want %d", assembled.Size, len(expectedData))
	}

	wantSHA := sha256.Sum256(expectedData)
	if assembled.Checksum != hex.EncodeToString(wantSHA[:]) {
		t.Errorf("assembled checksum mismatch")
	}

	// Verify part ETags are returned
	if len(partETags) != 2 {
		t.Fatalf("expected 2 part ETags, got %d", len(partETags))
	}
	if partETags[0] != info1.ETag {
		t.Errorf("partETags[0] = %s, want %s", partETags[0], info1.ETag)
	}
	if partETags[1] != info2.ETag {
		t.Errorf("partETags[1] = %s, want %s", partETags[1], info2.ETag)
	}

	// Verify assembled file is readable
	rc, _, err := fs.Get(ctx, "bkt", "assembled-key")
	if err != nil {
		t.Fatalf("Get assembled: %v", err)
	}
	defer func() { _ = rc.Close() }()
	got, _ := io.ReadAll(rc)
	if !bytes.Equal(got, expectedData) {
		t.Errorf("assembled data mismatch")
	}
}

func TestPutPartOverwrite(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()

	data1 := []byte("version1")
	data2 := []byte("v2")

	_, _ = putPart(fs, ctx, "up-ow", 1, bytes.NewReader(data1), int64(len(data1)))
	if fs.UsedBytes() != int64(len(data1)) {
		t.Errorf("UsedBytes = %d, want %d", fs.UsedBytes(), len(data1))
	}

	// Overwrite same part
	info, err := putPart(fs, ctx, "up-ow", 1, bytes.NewReader(data2), int64(len(data2)))
	if err != nil {
		t.Fatalf("PutPart overwrite: %v", err)
	}
	if info.Size != int64(len(data2)) {
		t.Errorf("overwrite size = %d, want %d", info.Size, len(data2))
	}
	// UsedBytes should reflect the new size
	if fs.UsedBytes() != int64(len(data2)) {
		t.Errorf("UsedBytes after overwrite = %d, want %d", fs.UsedBytes(), len(data2))
	}
}

// stalledBody delivers its first chunk, reports that, and waits for release
// before ending, like a slow client in the middle of a part upload.
type stalledBody struct {
	first    []byte
	started  chan struct{}
	released chan struct{}
}

func (b *stalledBody) Read(p []byte) (int, error) {
	if len(b.first) > 0 {
		n := copy(p, b.first)
		b.first = b.first[n:]
		close(b.started)
		return n, nil
	}
	<-b.released
	return 0, io.EOF
}

func TestDeleteDoesNotWaitForPartBodyOnSharedShard(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()
	partShard := fs.shardFor(".multipart/up-slow", "1")
	key := ""
	for i := 0; key == ""; i++ {
		if candidate := fmt.Sprintf("content-%d", i); fs.shardFor("bkt", candidate) == partShard {
			key = candidate
		}
	}
	if _, err := fs.Put(ctx, "bkt", key, strings.NewReader("cached"), 6); err != nil {
		t.Fatalf("Put: %v", err)
	}

	body := &stalledBody{first: []byte("part"), started: make(chan struct{}), released: make(chan struct{})}
	putErr := make(chan error, 1)
	go func() {
		_, err := putPart(fs, ctx, "up-slow", 1, body, 4)
		putErr <- err
	}()
	<-body.started

	deleted := make(chan error, 1)
	go func() { deleted <- fs.Delete(ctx, "bkt", key) }()
	select {
	case err := <-deleted:
		if err != nil {
			t.Fatalf("Delete: %v", err)
		}
	case <-time.After(testwait.Timeout):
		close(body.released)
		t.Fatal("Delete waited for a part upload body on the same shard")
	}

	close(body.released)
	if err := <-putErr; err != nil {
		t.Fatalf("PutPart: %v", err)
	}
	if fs.UsedBytes() != 4 {
		t.Fatalf("UsedBytes = %d, want only the part", fs.UsedBytes())
	}
}

func TestDeleteUpload(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()

	_, _ = putPart(fs, ctx, "up-del", 1, strings.NewReader("aaa"), 3)
	_, _ = putPart(fs, ctx, "up-del", 2, strings.NewReader("bbbbb"), 5)

	if fs.UsedBytes() != 8 {
		t.Fatalf("UsedBytes = %d, want 8", fs.UsedBytes())
	}

	if err := fs.DeleteUpload(ctx, "up-del"); err != nil {
		t.Fatalf("DeleteUpload: %v", err)
	}

	if fs.UsedBytes() != 0 {
		t.Errorf("UsedBytes after DeleteUpload = %d, want 0", fs.UsedBytes())
	}
}

func TestDeleteUploadIdempotent(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()

	// Deleting non-existent upload should not error
	if err := fs.DeleteUpload(ctx, "nonexistent"); err != nil {
		t.Errorf("DeleteUpload nonexistent: %v", err)
	}
}

func TestAssemblePartsUsedBytes(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()

	p1 := []byte("part1")
	p2 := []byte("part2")
	_, _ = putPart(fs, ctx, "up-ub", 1, bytes.NewReader(p1), int64(len(p1)))
	_, _ = putPart(fs, ctx, "up-ub", 2, bytes.NewReader(p2), int64(len(p2)))
	partsSize := int64(len(p1) + len(p2))

	staged, _, err := fs.AssemblePartsStaged(ctx, "bkt", "key", "up-ub", []int{1, 2}, nil)
	if err != nil {
		t.Fatalf("AssemblePartsStaged: %v", err)
	}
	if err := staged.Commit(); err != nil {
		t.Fatalf("commit assembled: %v", err)
	}

	// UsedBytes = parts + assembled object
	expected := partsSize + int64(len(p1)+len(p2))
	if fs.UsedBytes() != expected {
		t.Errorf("UsedBytes = %d, want %d", fs.UsedBytes(), expected)
	}

	// After deleting the upload, only the assembled object remains
	_ = fs.DeleteUpload(ctx, "up-ub")
	if fs.UsedBytes() != int64(len(p1)+len(p2)) {
		t.Errorf("UsedBytes after cleanup = %d, want %d", fs.UsedBytes(), len(p1)+len(p2))
	}
}

func TestPutStagedRollbackIsRepeatable(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()
	data := []byte("staged-data")

	staged, err := fs.PutStaged(ctx, "bkt", "staged-key", bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("PutStaged: %v", err)
	}

	if fs.Exists(ctx, "bkt", "staged-key") {
		t.Fatal("Exists before Commit = true, want false")
	}
	if fs.UsedBytes() != 0 {
		t.Fatalf("UsedBytes before Commit = %d, want 0", fs.UsedBytes())
	}

	if err := staged.Rollback(); err != nil {
		t.Fatalf("Rollback first call: %v", err)
	}
	if err := staged.Rollback(); err != nil {
		t.Fatalf("Rollback second call: %v", err)
	}
}

func TestPutStagedCommitMakesObjectReadable(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()
	data := []byte("staged-data")

	staged, err := fs.PutStaged(ctx, "bkt", "commit-key", bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("PutStaged: %v", err)
	}

	if err := staged.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := staged.Rollback(); err != nil {
		t.Fatalf("Rollback after Commit: %v", err)
	}

	if !fs.Exists(ctx, "bkt", "commit-key") {
		t.Fatal("Exists after Commit = false, want true")
	}
	if fs.UsedBytes() != int64(len(data)) {
		t.Fatalf("UsedBytes after Commit = %d, want %d", fs.UsedBytes(), len(data))
	}

	rc, info, err := fs.Get(ctx, "bkt", "commit-key")
	if err != nil {
		t.Fatalf("Get after Commit: %v", err)
	}
	defer func() { _ = rc.Close() }()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("Read after Commit: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("Get data = %q, want %q", got, data)
	}
	if info.Size != int64(len(data)) {
		t.Fatalf("Get Size = %d, want %d", info.Size, len(data))
	}
}

func TestStagedObjectOpenReadsOnlyWhileStaged(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()
	stage := map[string]func() (*StagedObject, error){
		"put": func() (*StagedObject, error) {
			return fs.PutStaged(ctx, "bkt", "staged-key", strings.NewReader("part"), 4)
		},
		"assembled": func() (*StagedObject, error) {
			part, err := fs.PutPartStaged(ctx, "upload", 1, strings.NewReader("part"), 4)
			if err != nil {
				return nil, err
			}
			if err := part.Commit(); err != nil {
				return nil, err
			}
			staged, _, err := fs.AssemblePartsStaged(ctx, "bkt", "staged-key", "upload", []int{1}, nil)
			return staged, err
		},
	}
	settle := map[string]func(*StagedObject) error{
		"commit":   (*StagedObject).Commit,
		"rollback": (*StagedObject).Rollback,
	}
	for stageName, newStaged := range stage {
		for settleName, settleStaged := range settle {
			t.Run(stageName+" then "+settleName, func(t *testing.T) {
				staged, err := newStaged()
				if err != nil {
					t.Fatalf("staging: %v", err)
				}
				t.Cleanup(func() { _ = staged.Rollback() })

				body, err := staged.Open()
				if err != nil {
					t.Fatalf("Open while staged: %v", err)
				}
				got, err := io.ReadAll(body)
				_ = body.Close()
				if err != nil || string(got) != "part" {
					t.Fatalf("staged bytes = %q, err=%v; want part", got, err)
				}

				if err := settleStaged(staged); err != nil {
					t.Fatalf("%s: %v", settleName, err)
				}
				if body, err := staged.Open(); err == nil {
					_ = body.Close()
					t.Fatalf("Open after %s succeeded", settleName)
				}
			})
		}
	}
}

func TestPutStagedCommitAndRollbackCanOverlap(t *testing.T) {
	fs := newTestCache(t)
	ctx := context.Background()
	data := []byte("staged-data")

	staged, err := fs.PutStaged(ctx, "bkt", "overlap-key", bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("PutStaged: %v", err)
	}

	commitDone := make(chan error, 1)
	go func() {
		commitDone <- staged.Commit()
	}()

	// Keep Commit and Rollback unordered for the race detector.
	timeout := time.After(testwait.Timeout)
	for !fs.Exists(ctx, "bkt", "overlap-key") {
		select {
		case <-timeout:
			t.Fatal("timed out waiting for Commit to publish object")
		default:
			runtime.Gosched()
		}
	}

	rollbackDone := make(chan error, 1)
	go func() {
		rollbackDone <- staged.Rollback()
	}()

	if err := <-commitDone; err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := <-rollbackDone; err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	rc, _, err := fs.Get(ctx, "bkt", "overlap-key")
	if err != nil {
		t.Fatalf("Get after overlapping Rollback: %v", err)
	}
	defer func() { _ = rc.Close() }()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("Read after overlapping Rollback: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("Get data = %q, want %q", got, data)
	}
}

func failDirectorySync(t *testing.T) error {
	t.Helper()
	original := syncDir
	syncErr := errors.New("directory sync is not supported")
	syncDir = func(string) error { return syncErr }
	t.Cleanup(func() { syncDir = original })
	return syncErr
}

func TestNewFilesystemRequiresDirectorySync(t *testing.T) {
	syncErr := failDirectorySync(t)
	if _, err := NewFilesystem(t.TempDir(), 0); !errors.Is(err, syncErr) {
		t.Fatalf("NewFilesystem err = %v, want %v", err, syncErr)
	}
}

func TestStagedCommitFailsWhenDirectorySyncFails(t *testing.T) {
	ctx := context.Background()
	writes := []struct {
		name  string
		stage func(*testing.T, *Filesystem) *StagedObject
	}{
		{"put", func(t *testing.T, fs *Filesystem) *StagedObject {
			staged, err := fs.PutStaged(ctx, "bkt", "staging", strings.NewReader("cached"), 6)
			if err != nil {
				t.Fatalf("PutStaged: %v", err)
			}
			return staged
		}},
		{"assemble", func(t *testing.T, fs *Filesystem) *StagedObject {
			for i, part := range []string{"cac", "hed"} {
				if _, err := putPart(fs, ctx, "up-sync", i+1, strings.NewReader(part), 3); err != nil {
					t.Fatalf("PutPart: %v", err)
				}
			}
			staged, _, err := fs.AssemblePartsStaged(ctx, "bkt", "staging", "up-sync", []int{1, 2}, nil)
			if err != nil {
				t.Fatalf("AssemblePartsStaged: %v", err)
			}
			return staged
		}},
	}
	for _, write := range writes {
		for _, existed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/destination_existed_%t", write.name, existed), func(t *testing.T) {
				fs := newTestCache(t)
				if existed {
					if _, err := fs.Put(ctx, "bkt", "content", strings.NewReader("cached"), 6); err != nil {
						t.Fatalf("Put: %v", err)
					}
				}
				staged := write.stage(t, fs)
				usedBefore := fs.UsedBytes()
				syncErr := failDirectorySync(t)

				if err := staged.CommitAs("bkt", "content"); !errors.Is(err, syncErr) {
					t.Fatalf("CommitAs err = %v, want %v", err, syncErr)
				}
				if err := staged.Rollback(); err != nil {
					t.Fatalf("Rollback: %v", err)
				}
				if got := fs.CapacitySnapshot(); got.UsedBytes != usedBefore || got.ReservedBytes != 0 {
					t.Fatalf("capacity = %+v, want used %d and nothing reserved", got, usedBefore)
				}
				if fs.Exists(ctx, "bkt", "content") != existed {
					t.Fatalf("destination exists = %t, want %t", !existed, existed)
				}
			})
		}
	}
}

func TestPartStagedCommitRestoresExistingPartAfterSyncFailure(t *testing.T) {
	ctx := t.Context()
	fs, err := NewFilesystem(t.TempDir(), 1024)
	if err != nil {
		t.Fatal(err)
	}
	old, err := putPart(fs, ctx, "up-sync", 1, strings.NewReader("old"), 3)
	if err != nil {
		t.Fatal(err)
	}
	staged, err := fs.PutPartStaged(ctx, "up-sync", 1, strings.NewReader("new-data"), 8)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = staged.Rollback() }()
	original := syncDir
	syncErr := errors.New("directory sync failed")
	calls := 0
	syncDir = func(dir string) error {
		calls++
		if calls == 1 {
			return syncErr
		}
		return original(dir)
	}
	t.Cleanup(func() { syncDir = original })
	err = staged.Commit()
	syncDir = original
	if !errors.Is(err, syncErr) {
		t.Fatalf("Commit = %v, want %v", err, syncErr)
	}
	if err := staged.Rollback(); err != nil {
		t.Fatal(err)
	}
	assertPart := func(want string) {
		t.Helper()
		got, err := os.ReadFile(old.Path)
		if err != nil || string(got) != want {
			t.Fatalf("part = %q, %v; want %q", got, err, want)
		}
		if snapshot := fs.CapacitySnapshot(); snapshot.UsedBytes != int64(len(want)) || snapshot.ReservedBytes != 0 {
			t.Fatalf("capacity = %+v; want used %d and nothing reserved", snapshot, len(want))
		}
		entries, err := os.ReadDir(filepath.Dir(old.Path))
		if err != nil || len(entries) != 1 || entries[0].Name() != "1" {
			t.Fatalf("upload entries = %v, %v; want only part 1", entries, err)
		}
	}
	assertPart("old")
	assembled, etags, err := fs.AssemblePartsStaged(ctx, "bkt", "assembled", "up-sync", []int{1}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = assembled.Rollback() }()
	if len(etags) != 1 || etags[0] != old.ETag || assembled.Info.Size != old.Size || assembled.Info.Checksum != old.Checksum {
		t.Fatalf("assembled = %+v, etags = %v; want existing part %+v", assembled.Info, etags, old)
	}
	if err := assembled.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := putPart(fs, ctx, "up-sync", 1, strings.NewReader("new-data"), 8); err != nil {
		t.Fatal(err)
	}
	assertPart("new-data")
	if err := fs.DeleteUpload(ctx, "up-sync"); err != nil {
		t.Fatal(err)
	}
	if snapshot := fs.CapacitySnapshot(); snapshot.UsedBytes != 0 || snapshot.ReservedBytes != 0 {
		t.Fatalf("capacity after DeleteUpload = %+v, want zero", snapshot)
	}
}

func TestPartStagedCommitAccountsForFailedRestore(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("requires directory write permissions to be enforced")
	}
	ctx := t.Context()
	fs, err := NewFilesystem(t.TempDir(), 1024)
	if err != nil {
		t.Fatal(err)
	}
	old, err := putPart(fs, ctx, "up-restore", 1, strings.NewReader("old"), 3)
	if err != nil {
		t.Fatal(err)
	}
	staged, err := fs.PutPartStaged(ctx, "up-restore", 1, strings.NewReader("new-data"), 8)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = staged.Rollback() }()
	dir := filepath.Dir(old.Path)
	original := syncDir
	t.Cleanup(func() {
		syncDir = original
		if err := os.Chmod(dir, 0o700); err != nil && !os.IsNotExist(err) {
			t.Error(err)
		}
	})
	syncErr := errors.New("directory sync failed")
	var chmodErr error
	syncDir = func(string) error {
		chmodErr = os.Chmod(dir, 0o500)
		return errors.Join(syncErr, chmodErr)
	}
	err = staged.Commit()
	syncDir = original
	if chmodErr != nil {
		t.Fatal(chmodErr)
	}
	if !errors.Is(err, syncErr) || !errors.Is(err, os.ErrPermission) {
		t.Fatalf("Commit = %v; want sync and restore permission errors", err)
	}
	if err := staged.Rollback(); err != nil {
		t.Fatal(err)
	}
	if snapshot := fs.CapacitySnapshot(); snapshot.UsedBytes != 11 || snapshot.ReservedBytes != 0 {
		t.Fatalf("capacity = %+v; want both parts charged and nothing reserved", snapshot)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 2 {
		t.Fatalf("upload entries = %v, %v; want retained old and new parts", entries, err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := fs.DeleteUpload(ctx, "up-restore"); err != nil {
		t.Fatal(err)
	}
	if snapshot := fs.CapacitySnapshot(); snapshot.UsedBytes != 0 || snapshot.ReservedBytes != 0 {
		t.Fatalf("capacity after DeleteUpload = %+v, want zero", snapshot)
	}
}

// recordDirectorySyncs replaces syncDir with a recorder that syncs for real.
// The returned function reports the directories synced since its last call.
func recordDirectorySyncs(t *testing.T) func() []string {
	t.Helper()
	original := syncDir
	var mu sync.Mutex
	var synced []string
	syncDir = func(dir string) error {
		mu.Lock()
		synced = append(synced, dir)
		mu.Unlock()
		return original(dir)
	}
	t.Cleanup(func() { syncDir = original })
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		taken := synced
		synced = nil
		return taken
	}
}

func failDirectorySyncOf(t *testing.T, dir string) error {
	t.Helper()
	original := syncDir
	syncErr := errors.New("directory sync failed")
	syncDir = func(d string) error {
		if d == dir {
			return syncErr
		}
		return original(d)
	}
	t.Cleanup(func() { syncDir = original })
	return syncErr
}

func putContent(t *testing.T, fs *Filesystem, bucket string, id int) {
	t.Helper()
	staged, err := fs.PutStaged(t.Context(), bucket, fmt.Sprintf(".contents/.staging-%d", id), strings.NewReader("data"), 4)
	if err != nil {
		t.Fatalf("PutStaged: %v", err)
	}
	defer func() { _ = staged.Rollback() }()
	if err := staged.CommitAs(bucket, fmt.Sprintf(".contents/%d", id)); err != nil {
		t.Fatalf("CommitAs: %v", err)
	}
}

func TestWritesSyncNewDirectoriesIntoTheirParents(t *testing.T) {
	ctx := t.Context()
	fs := newTestCache(t)
	root := fs.RootDir()
	multipart := filepath.Join(root, ".multipart")
	synced := recordDirectorySyncs(t)
	upload := func(uploadID string, partNumber int) func(*testing.T) {
		return func(t *testing.T) {
			if _, err := putPart(fs, ctx, uploadID, partNumber, strings.NewReader("data"), 4); err != nil {
				t.Fatalf("PutPart: %v", err)
			}
		}
	}
	createBucket := func(t *testing.T) {
		if err := fs.CreateBucketDir(ctx, "created"); err != nil {
			t.Fatalf("CreateBucketDir: %v", err)
		}
	}
	complete := func(t *testing.T) {
		staged, _, err := fs.AssemblePartsStaged(ctx, "assembled", ".contents/.staging-3", "up-1", []int{1, 2}, nil)
		if err != nil {
			t.Fatalf("AssemblePartsStaged: %v", err)
		}
		defer func() { _ = staged.Rollback() }()
		if err := staged.CommitAs("assembled", ".contents/3"); err != nil {
			t.Fatalf("CommitAs: %v", err)
		}
	}

	for _, step := range []struct {
		name  string
		write func(*testing.T)
		want  []string
	}{
		{
			name:  "first put into a new bucket",
			write: func(t *testing.T) { putContent(t, fs, "bkt", 1) },
			want:  []string{root, filepath.Join(root, "bkt"), filepath.Join(root, "bkt", ".contents")},
		},
		{
			name:  "second put into the bucket",
			write: func(t *testing.T) { putContent(t, fs, "bkt", 2) },
			want:  []string{filepath.Join(root, "bkt", ".contents")},
		},
		{
			name:  "first part of the first upload",
			write: upload("up-1", 1),
			want:  []string{root, multipart, filepath.Join(multipart, "up-1")},
		},
		{
			name:  "second part of the upload",
			write: upload("up-1", 2),
			want:  []string{filepath.Join(multipart, "up-1")},
		},
		{
			name:  "first part of another upload",
			write: upload("up-2", 1),
			want:  []string{multipart, filepath.Join(multipart, "up-2")},
		},
		{
			name:  "completed upload into a new bucket",
			write: complete,
			want:  []string{root, filepath.Join(root, "assembled"), filepath.Join(root, "assembled", ".contents")},
		},
		{
			name:  "new bucket directory",
			write: createBucket,
			want:  []string{root},
		},
		{
			name:  "existing bucket directory",
			write: createBucket,
		},
		{
			name:  "first put into a created bucket",
			write: func(t *testing.T) { putContent(t, fs, "created", 4) },
			want:  []string{filepath.Join(root, "created"), filepath.Join(root, "created", ".contents")},
		},
	} {
		step.write(t)
		if got := synced(); !slices.Equal(got, step.want) {
			t.Fatalf("%s synced %q, want %q", step.name, got, step.want)
		}
	}
}

func TestWriteFailsWhenNewDirectoryCannotBeSynced(t *testing.T) {
	ctx := t.Context()
	for _, tt := range []struct {
		name    string
		start   func(*testing.T, *Filesystem) (write func() error, failingParent string)
		created string
	}{
		{name: "put into a new bucket", created: "bkt", start: func(_ *testing.T, fs *Filesystem) (func() error, string) {
			return func() error {
				_, err := fs.Put(ctx, "bkt", ".contents/1", strings.NewReader("data"), 4)
				return err
			}, fs.RootDir()
		}},
		{name: "put into a created bucket", created: filepath.Join("bkt", ".contents"), start: func(t *testing.T, fs *Filesystem) (func() error, string) {
			if err := fs.CreateBucketDir(ctx, "bkt"); err != nil {
				t.Fatalf("CreateBucketDir: %v", err)
			}
			return func() error {
				_, err := fs.Put(ctx, "bkt", ".contents/1", strings.NewReader("data"), 4)
				return err
			}, filepath.Join(fs.RootDir(), "bkt")
		}},
		{name: "commit into a new bucket", created: "bkt", start: func(t *testing.T, fs *Filesystem) (func() error, string) {
			staged, err := fs.PutStaged(ctx, "staging", ".contents/.staging-1", strings.NewReader("data"), 4)
			if err != nil {
				t.Fatalf("PutStaged: %v", err)
			}
			return func() error {
				defer func() { _ = staged.Rollback() }()
				return staged.CommitAs("bkt", ".contents/1")
			}, fs.RootDir()
		}},
		{name: "first part", created: ".multipart", start: func(_ *testing.T, fs *Filesystem) (func() error, string) {
			return func() error {
				_, err := putPart(fs, ctx, "up", 1, strings.NewReader("data"), 4)
				return err
			}, fs.RootDir()
		}},
		{name: "completed upload into a new bucket", created: "bkt", start: func(t *testing.T, fs *Filesystem) (func() error, string) {
			if _, err := putPart(fs, ctx, "up", 1, strings.NewReader("data"), 4); err != nil {
				t.Fatalf("PutPart: %v", err)
			}
			return func() error {
				_, _, err := fs.AssemblePartsStaged(ctx, "bkt", ".contents/.staging-1", "up", []int{1}, nil)
				return err
			}, fs.RootDir()
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fs, err := NewFilesystem(t.TempDir(), 1024)
			if err != nil {
				t.Fatalf("NewFilesystem: %v", err)
			}
			write, failingParent := tt.start(t, fs)
			usedBefore := fs.UsedBytes()
			syncErr := failDirectorySyncOf(t, failingParent)

			if err := write(); !errors.Is(err, syncErr) {
				t.Fatalf("write err = %v, want %v", err, syncErr)
			}
			if _, err := os.Stat(filepath.Join(fs.RootDir(), tt.created)); !os.IsNotExist(err) {
				t.Fatalf("unsynced directory %s remains: %v", tt.created, err)
			}
			if got := fs.CapacitySnapshot(); got.UsedBytes != usedBefore || got.ReservedBytes != 0 {
				t.Fatalf("capacity = %+v, want used %d and nothing reserved", got, usedBefore)
			}
		})
	}
}

func putPart(f *Filesystem, ctx context.Context, uploadID string, partNumber int, body io.Reader, size int64) (*ObjectInfo, error) {
	staged, err := f.PutPartStaged(ctx, uploadID, partNumber, body, size)
	if err != nil {
		return nil, err
	}
	defer func() { _ = staged.Rollback() }()
	if err := staged.Commit(); err != nil {
		return nil, err
	}
	return staged.Info, nil
}

func TestAssemblePartsStagedStoresTheGivenForm(t *testing.T) {
	ctx := t.Context()
	fs, err := NewFilesystem(t.TempDir(), 64)
	if err != nil {
		t.Fatalf("NewFilesystem: %v", err)
	}
	first, err := putPart(fs, ctx, "up-form", 1, strings.NewReader("hello "), 6)
	if err != nil {
		t.Fatalf("PutPart 1: %v", err)
	}
	second, err := putPart(fs, ctx, "up-form", 2, strings.NewReader("world"), 5)
	if err != nil {
		t.Fatalf("PutPart 2: %v", err)
	}

	var objectSize int64
	upper := func(maxStored int64) StoredForm {
		return func(object io.Reader, size int64) (io.ReadCloser, int64, error) {
			objectSize = size
			data, err := io.ReadAll(object)
			if err != nil {
				return nil, 0, err
			}
			return io.NopCloser(strings.NewReader("stored:" + strings.ToUpper(string(data)))), maxStored, nil
		}
	}
	// The cache holds the parts' 11 bytes, so 54 more do not fit in 64.
	if _, _, err := fs.AssemblePartsStaged(ctx, "bkt", "key", "up-form", []int{1, 2}, upper(54)); err != ErrCacheFull {
		t.Fatalf("AssemblePartsStaged over capacity err = %v, want ErrCacheFull", err)
	}
	if _, _, err := fs.AssemblePartsStaged(ctx, "bkt", "key", "up-form", []int{1, 2}, upper(17)); !errors.Is(err, ErrSizeExceeded) {
		t.Fatalf("AssemblePartsStaged with a form longer than its bound err = %v, want ErrSizeExceeded", err)
	}

	staged, partETags, err := fs.AssemblePartsStaged(ctx, "bkt", "key", "up-form", []int{1, 2}, upper(32))
	if err != nil {
		t.Fatalf("AssemblePartsStaged: %v", err)
	}
	const want = "stored:HELLO WORLD"
	wantSHA := sha256.Sum256([]byte(want))
	if objectSize != 11 || staged.Info.Size != int64(len(want)) || staged.Info.Checksum != hex.EncodeToString(wantSHA[:]) {
		t.Fatalf("object size = %d, staged = %+v", objectSize, staged.Info)
	}
	if !slices.Equal(partETags, []string{first.ETag, second.ETag}) {
		t.Fatalf("part ETags = %v, want those of the parts", partETags)
	}
	if err := staged.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	rc, _, err := fs.Get(ctx, "bkt", "key")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer func() { _ = rc.Close() }()
	if got, err := io.ReadAll(rc); err != nil || string(got) != want {
		t.Fatalf("staged bytes = %q, %v; want %q", got, err, want)
	}
	if used := fs.UsedBytes(); used != 11+int64(len(want)) {
		t.Fatalf("UsedBytes = %d, want the parts and the stored form", used)
	}
}
