package cache

import (
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
)

const (
	testCacheID        = "0f1e2d3c-4b5a-4968-8778-695a4b3c2d1e"
	replacementCacheID = "9a8b7c6d-5e4f-4a3b-9c2d-1e0f9a8b7c6d"
)

type dirEntrySnapshot struct {
	mode fs.FileMode
	size int64
}

func snapshotDir(t *testing.T, root string) map[string]dirEntrySnapshot {
	t.Helper()
	snapshot := map[string]dirEntrySnapshot{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) && path == root {
			return filepath.SkipAll
		}
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		size := info.Size()
		if info.IsDir() {
			size = 0
		}
		snapshot[rel] = dirEntrySnapshot{mode: info.Mode(), size: size}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func writeCacheFiles(t *testing.T, root string, files map[string]string) {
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

func TestInspectDirFindsContentWithoutChangingIt(t *testing.T) {
	tests := []struct {
		name  string
		dirs  []string
		files map[string]string
		want  DirState
	}{
		{name: "missing root"},
		{name: "empty root", dirs: []string{"."}},
		{
			name: "empty directories and temp files",
			dirs: []string{"bucket/.contents", "bucket/.quarantine", ".multipart/upload", "lost+found"},
			files: map[string]string{
				".synaps3-x.tmp":                  "partial",
				"bucket/.contents/.synaps3-y.tmp": "partial",
			},
		},
		{name: "identity only", files: map[string]string{identityFileName: testCacheID + "\n"}, want: DirState{ID: testCacheID}},
		{
			name:  "content file",
			files: map[string]string{identityFileName: testCacheID + "\n", "bucket/.contents/1": "data"},
			want:  DirState{ID: testCacheID, HasContent: true},
		},
		{name: "multipart part", files: map[string]string{".multipart/upload/1": "part"}, want: DirState{HasContent: true}},
		{name: "quarantined file", files: map[string]string{"bucket/.quarantine/7": "bad"}, want: DirState{HasContent: true}},
		{name: "identity file below the root", files: map[string]string{"bucket/" + identityFileName: testCacheID + "\n"}, want: DirState{HasContent: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "cache")
			for _, dir := range tt.dirs {
				if err := os.MkdirAll(filepath.Join(root, dir), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			writeCacheFiles(t, root, tt.files)
			before := snapshotDir(t, root)

			got, err := InspectDir(root)
			if err != nil || got != tt.want {
				t.Fatalf("InspectDir = %+v, %v; want %+v", got, err, tt.want)
			}
			if after := snapshotDir(t, root); !maps.Equal(before, after) {
				t.Fatalf("directory changed by InspectDir:\nbefore %v\nafter  %v", before, after)
			}
		})
	}
}

func TestInspectDirRejectsDamagedIdentity(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, path string)
	}{
		{name: "not an identifier", setup: func(t *testing.T, path string) { writeFile(t, path, "cache\n") }},
		{name: "empty", setup: func(t *testing.T, path string) { writeFile(t, path, "") }},
		{name: "upper case", setup: func(t *testing.T, path string) { writeFile(t, path, "0F1E2D3C-4B5A-4968-8778-695A4B3C2D1E\n") }},
		{name: "trailing data", setup: func(t *testing.T, path string) { writeFile(t, path, testCacheID+"\n"+testCacheID+"\n") }},
		{name: "directory", setup: func(t *testing.T, path string) {
			if err := os.Mkdir(path, 0o700); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "symlink", setup: func(t *testing.T, path string) {
			target := filepath.Join(t.TempDir(), "id")
			writeFile(t, target, testCacheID+"\n")
			if err := os.Symlink(target, path); err != nil {
				t.Skipf("symlink: %v", err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			tt.setup(t, filepath.Join(root, identityFileName))
			if _, err := InspectDir(root); !errors.Is(err, ErrInvalidIdentity) {
				t.Fatalf("InspectDir error = %v, want ErrInvalidIdentity", err)
			}
		})
	}
}

func writeFile(t *testing.T, path, data string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestWriteIdentityCreatesRootAndPreservesExistingFile(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "cache")
	synced := recordDirectorySyncs(t)

	if err := WriteIdentity(root, testCacheID); err != nil {
		t.Fatal(err)
	}
	if got, want := synced(), []string{parent, root, root}; !slices.Equal(got, want) {
		t.Fatalf("directories synced during creation and publication = %v, want %v", got, want)
	}
	if state, err := InspectDir(root); err != nil || state != (DirState{ID: testCacheID}) {
		t.Fatalf("InspectDir after write = %+v, %v", state, err)
	}
	info, err := os.Stat(filepath.Join(root, identityFileName))
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Fatalf("identity file mode = %o, want 600", info.Mode().Perm())
	}

	if err := WriteIdentity(root, replacementCacheID); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("writing over an existing identity = %v, want existing file", err)
	}
	if state, err := InspectDir(root); err != nil || state != (DirState{ID: testCacheID}) {
		t.Fatalf("InspectDir after refused replacement = %+v, %v", state, err)
	}
	if entries := snapshotDir(t, root); !slices.Equal(slices.Sorted(maps.Keys(entries)), []string{".", identityFileName}) {
		t.Fatalf("cache root after writes = %v", entries)
	}
}

func TestPrepareIdentitySyncFailurePreservesOldIdentity(t *testing.T) {
	root := t.TempDir()
	if err := WriteIdentity(root, testCacheID); err != nil {
		t.Fatal(err)
	}
	before := snapshotDir(t, root)
	syncErr := failDirectorySyncOf(t, root)
	if _, err := PrepareIdentity(root, replacementCacheID); !errors.Is(err, syncErr) {
		t.Fatalf("PrepareIdentity error = %v, want %v", err, syncErr)
	}
	if state, err := InspectDir(root); err != nil || state != (DirState{ID: testCacheID}) {
		t.Fatalf("InspectDir after failed preparation = %+v, %v", state, err)
	}
	if after := snapshotDir(t, root); !maps.Equal(before, after) {
		t.Fatalf("failed preparation left files behind: %v", after)
	}
}

func TestPublishIdentityPreservesMarkerCreatedAfterPreparation(t *testing.T) {
	root := t.TempDir()
	prepared, err := PrepareIdentity(root, replacementCacheID)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Discard()
	if err := prepared.CheckReplacement(); err != nil {
		t.Fatal(err)
	}
	if err := WriteIdentity(root, testCacheID); err != nil {
		t.Fatal(err)
	}
	if err := prepared.Publish(); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("Publish error = %v, want existing identity", err)
	}
	if state, err := InspectDir(root); err != nil || state.ID != testCacheID {
		t.Fatalf("existing identity changed: %+v, %v", state, err)
	}
}

func TestPublishIdentitySyncFailureLeavesNewIdentityForRetry(t *testing.T) {
	root := t.TempDir()
	prepared, err := PrepareIdentity(root, replacementCacheID)
	if err != nil {
		t.Fatal(err)
	}
	if state, err := InspectDir(root); err != nil || state != (DirState{}) {
		t.Fatalf("InspectDir before publication = %+v, %v", state, err)
	}
	original := syncDir
	syncErr := failDirectorySyncOf(t, root)
	if err := prepared.Publish(); !errors.Is(err, syncErr) {
		t.Fatalf("Publish error = %v, want %v", err, syncErr)
	}
	prepared.Discard()
	syncDir = original
	if state, err := InspectDir(root); err != nil || state != (DirState{ID: replacementCacheID}) {
		t.Fatalf("InspectDir after failed sync = %+v, %v", state, err)
	}
	synced := recordDirectorySyncs(t)
	if err := SyncIdentityDir(root); err != nil {
		t.Fatal(err)
	}
	if got := synced(); !slices.Equal(got, []string{root}) {
		t.Fatalf("directories synced on retry = %v, want %s", got, root)
	}
}

func TestIdentityRetryIgnoresAbandonedPreparation(t *testing.T) {
	root := t.TempDir()
	if _, err := PrepareIdentity(root, testCacheID); err != nil {
		t.Fatal(err)
	}
	if state, err := InspectDir(root); err != nil || state != (DirState{}) {
		t.Fatalf("InspectDir after abandoned preparation = %+v, %v", state, err)
	}
	if err := WriteIdentity(root, testCacheID); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFilesystem(root, 0); err != nil {
		t.Fatal(err)
	}
	if entries := snapshotDir(t, root); !slices.Equal(slices.Sorted(maps.Keys(entries)), []string{".", identityFileName}) {
		t.Fatalf("cache root after retry = %v", entries)
	}
}

var rootCreators = []struct {
	name   string
	create func(root string) error
}{
	{name: "identity", create: func(root string) error {
		prepared, err := PrepareIdentity(root, testCacheID)
		if err != nil {
			return err
		}
		prepared.Discard()
		return nil
	}},
	{name: "filesystem", create: func(root string) error {
		_, err := NewFilesystem(root, 0)
		return err
	}},
}

func TestCreatingRootSyncsEveryNewLevelIntoItsParent(t *testing.T) {
	for _, creator := range rootCreators {
		t.Run(creator.name, func(t *testing.T) {
			base := t.TempDir()
			upper := filepath.Join(base, "data")
			middle := filepath.Join(upper, "synaps3")
			root := filepath.Join(middle, "cache")
			synced := recordDirectorySyncs(t)

			if err := creator.create(root); err != nil {
				t.Fatal(err)
			}
			if got, want := synced(), []string{base, upper, middle, root}; !slices.Equal(got, want) {
				t.Fatalf("directories synced = %q, want %q", got, want)
			}
		})
	}
}

func TestCreatingRootFailsWhenANewLevelCannotBeSynced(t *testing.T) {
	for _, creator := range rootCreators {
		t.Run(creator.name, func(t *testing.T) {
			base := t.TempDir()
			upper := filepath.Join(base, "data")
			root := filepath.Join(upper, "synaps3", "cache")
			syncErr := failDirectorySyncOf(t, base)

			if err := creator.create(root); !errors.Is(err, syncErr) {
				t.Fatalf("creating the root err = %v, want %v", err, syncErr)
			}
			if _, err := os.Stat(upper); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("unsynced directory %s remains: %v", upper, err)
			}
		})
	}
}

func TestIdentityFileIsNotCacheContent(t *testing.T) {
	root := t.TempDir()
	if err := WriteIdentity(root, testCacheID); err != nil {
		t.Fatal(err)
	}
	filesystem, err := NewFilesystem(root, 0)
	if err != nil {
		t.Fatal(err)
	}
	if used := filesystem.UsedBytes(); used != 0 {
		t.Fatalf("UsedBytes = %d, want 0", used)
	}
	if state, err := InspectDir(root); err != nil || state != (DirState{ID: testCacheID}) {
		t.Fatalf("InspectDir after NewFilesystem = %+v, %v", state, err)
	}
	for _, quarantined := range []bool{false, true} {
		if err := filesystem.WalkContentFiles(t.Context(), quarantined, func(bucket string, id int64) error {
			t.Fatalf("WalkContentFiles(quarantined=%t) visited %s/%d", quarantined, bucket, id)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if ids, err := filesystem.ListUploadIDs(t.Context()); err != nil || len(ids) != 0 {
		t.Fatalf("ListUploadIDs = %v, %v", ids, err)
	}
}
