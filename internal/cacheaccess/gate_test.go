package cacheaccess

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/testwait"
)

func TestGateTryPermitsSkipBusyKeysAndRetireReferences(t *testing.T) {
	gate := NewGate()
	release, ok := gate.TryHoldDeletion("busy")
	if !ok {
		t.Fatal("exclusive permit unavailable")
	}
	if releaseRead, ok := gate.TryHoldRead("busy"); ok {
		releaseRead()
		t.Fatal("read bypassed exclusive permit")
	}
	release()
	assertGateRetired(t, gate, "busy")
	releaseUpload, err := gate.HoldUpload(t.Context(), "upload")
	if err != nil {
		t.Fatal(err)
	}
	if competing, ok := gate.TryHoldUpload("upload"); ok {
		competing()
		t.Fatal("upload gate was not exclusive")
	}
	releaseUpload()
	assertGateRetired(t, gate, "multipart:upload")

	synctest.Test(t, func(t *testing.T) {
		gate := NewGate()
		reader, err := gate.HoldRead(t.Context(), "busy")
		if err != nil {
			t.Fatal(err)
		}
		if releaseDeletion, ok := gate.TryHoldDeletion("busy"); ok {
			releaseDeletion()
			t.Fatal("deletion bypassed an open reader")
		}
		started := time.Now()
		nextReader, err := gate.HoldRead(t.Context(), "busy")
		if err != nil {
			t.Fatalf("HoldRead after refused deletion: %v", err)
		}
		opened, err := gate.Open(t.Context(), "busy", func() (io.ReadCloser, *cache.ObjectInfo, error) {
			return io.NopCloser(bytes.NewReader(nil)), &cache.ObjectInfo{}, nil
		})
		if err != nil {
			t.Fatalf("Open after refused deletion: %v", err)
		}
		committed := false
		if err := gate.Commit(t.Context(), "busy", func() error {
			committed = true
			return nil
		}); err != nil || !committed {
			t.Fatalf("Commit after refused deletion: committed=%v err=%v", committed, err)
		}
		if elapsed := time.Since(started); elapsed != 0 {
			t.Fatalf("access after refused deletion waited %s", elapsed)
		}
		reader()
		nextReader()
		if releaseDeletion, ok := gate.TryHoldDeletion("busy"); ok {
			releaseDeletion()
			t.Fatal("deletion bypassed an open body")
		}
		if err := opened.Body.Close(); err != nil {
			t.Fatal(err)
		}
		releaseDeletion, ok := gate.TryHoldDeletion("busy")
		if !ok {
			t.Fatal("deletion refused after every permit was released")
		}
		releaseDeletion()
		assertGateRetired(t, gate, "busy")
	})
}

func TestGatePreservesSeekingOnlyForSeekableBodies(t *testing.T) {
	path := filepath.Join(t.TempDir(), "object")
	if err := os.WriteFile(path, []byte("abcdef"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, seekable := range []bool{true, false} {
		t.Run(fmt.Sprint(seekable), func(t *testing.T) {
			gate := NewGate()
			opened, err := gate.Open(t.Context(), "key", func() (io.ReadCloser, *cache.ObjectInfo, error) {
				if seekable {
					file, err := os.Open(path)
					return file, &cache.ObjectInfo{Size: 6}, err
				}
				return io.NopCloser(bytes.NewBufferString("abcdef")), &cache.ObjectInfo{Size: 6}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			seeker, ok := opened.Body.(io.Seeker)
			if ok != seekable {
				t.Fatalf("seekable=%t, want %t", ok, seekable)
			}
			if ok {
				if _, err := seeker.Seek(4, io.SeekStart); err != nil {
					t.Fatal(err)
				}
				data, err := io.ReadAll(opened.Body)
				if err != nil || string(data) != "ef" {
					t.Fatalf("seek read=%q, %v", data, err)
				}
			}
			if err := opened.Body.Close(); err != nil {
				t.Fatal(err)
			}
			assertGateRetired(t, gate, "key")
		})
	}
}

func TestGateWaitsForOpenedBodyBeforeDeletion(t *testing.T) {
	gate := NewGate()
	opened, err := gate.Open(
		t.Context(),
		"version-1",
		func() (io.ReadCloser, *cache.ObjectInfo, error) {
			return io.NopCloser(bytes.NewReader(nil)), &cache.ObjectInfo{}, nil
		},
	)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if release, ok := gate.TryHoldDeletion("version-1"); ok {
		release()
		t.Fatal("deletion entered while the cache body was open")
	}
	if err := opened.Body.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	release, ok := gate.TryHoldDeletion("version-1")
	if !ok {
		t.Fatal("deletion refused after the cache body was closed")
	}
	release()
	assertGateRetired(t, gate, "version-1")
}

func TestGateHoldReadProtectsMultipleOpensAsOneOperation(t *testing.T) {
	gate := NewGate()
	release, err := gate.HoldRead(t.Context(), "content-1")
	if err != nil {
		t.Fatalf("HoldRead: %v", err)
	}
	defer release()
	for range 2 {
		opened, err := gate.Open(t.Context(), "content-1", func() (io.ReadCloser, *cache.ObjectInfo, error) {
			return io.NopCloser(bytes.NewReader(nil)), &cache.ObjectInfo{}, nil
		})
		if err != nil {
			t.Fatalf("Open under shared read guard: %v", err)
		}
		if err := opened.Body.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if releaseDeletion, ok := gate.TryHoldDeletion("content-1"); ok {
			releaseDeletion()
			t.Fatal("deletion passed the shared read guard")
		}
	}
	release()
	release()
	releaseDeletion, ok := gate.TryHoldDeletion("content-1")
	if !ok {
		t.Fatal("deletion refused after the shared read guard was released")
	}
	releaseDeletion()
	assertGateRetired(t, gate, "content-1")
}

func TestGateBlocksAccessWhileDeletionRuns(t *testing.T) {
	for _, operation := range []string{"open", "commit", "read"} {
		t.Run(operation, func(t *testing.T) {
			gate := NewGate()
			releaseDeletion, ok := gate.TryHoldDeletion("version-2")
			if !ok {
				t.Fatal("deletion permit unavailable")
			}
			t.Cleanup(releaseDeletion)

			var accessCalled atomic.Bool
			access := func(ctx context.Context) error {
				switch operation {
				case "open":
					opened, err := gate.Open(ctx, "version-2", func() (io.ReadCloser, *cache.ObjectInfo, error) {
						accessCalled.Store(true)
						return io.NopCloser(bytes.NewReader(nil)), &cache.ObjectInfo{}, nil
					})
					if err != nil {
						return err
					}
					return opened.Body.Close()
				case "commit":
					return gate.Commit(ctx, "version-2", func() error {
						accessCalled.Store(true)
						return nil
					})
				default:
					release, err := gate.HoldRead(ctx, "version-2")
					if err != nil {
						return err
					}
					accessCalled.Store(true)
					release()
					return nil
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			accessDone := make(chan error, 1)
			go func() { accessDone <- access(ctx) }()
			select {
			case err := <-accessDone:
				t.Fatalf("cache access passed the deletion gate: %v", err)
			case <-time.After(50 * time.Millisecond):
			}
			cancel()
			if err := waitForGateResult(t, accessDone, "canceled access"); !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled access error = %v, want context.Canceled", err)
			}
			if accessCalled.Load() {
				t.Fatal("canceled cache access entered its callback")
			}
			releaseDeletion()
			if err := access(t.Context()); err != nil || !accessCalled.Load() {
				t.Fatalf("cache access after deletion: called=%v err=%v", accessCalled.Load(), err)
			}
			assertGateRetired(t, gate, "version-2")
		})
	}
}

func TestGateSerializesCommitWithDeletion(t *testing.T) {
	gate := NewGate()
	commitStarted := make(chan struct{})
	releaseCommit := make(chan struct{})
	commitDone := make(chan struct{})
	go func() {
		if err := gate.Commit(t.Context(), "version-3", func() error {
			close(commitStarted)
			<-releaseCommit
			return nil
		}); err != nil {
			t.Errorf("Commit: %v", err)
		}
		close(commitDone)
	}()
	waitForGateSignal(t, commitStarted, "commit start")
	if release, ok := gate.TryHoldDeletion("version-3"); ok {
		release()
		close(releaseCommit)
		t.Fatal("deletion entered while cache commit was active")
	}
	close(releaseCommit)
	waitForGateSignal(t, commitDone, "commit completion")
	release, ok := gate.TryHoldDeletion("version-3")
	if !ok {
		t.Fatal("deletion refused after the cache commit returned")
	}
	release()
	assertGateRetired(t, gate, "version-3")
}

func TestGateRetiresIdleEntries(t *testing.T) {
	gate := NewGate()
	opened, err := gate.Open(
		t.Context(),
		"version-idle",
		func() (io.ReadCloser, *cache.ObjectInfo, error) {
			return io.NopCloser(bytes.NewReader(nil)), &cache.ObjectInfo{}, nil
		},
	)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := opened.Body.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := opened.Body.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	assertGateRetired(t, gate, "version-idle")
}

func assertGateRetired(t *testing.T, gate *Gate, key string) {
	t.Helper()
	shard := gate.shard(key)
	shard.mu.Lock()
	entryCount := len(shard.entries)
	shard.mu.Unlock()
	if entryCount != 0 {
		t.Fatalf("idle gate entries = %d, want 0", entryCount)
	}
}

func waitForGateSignal(t *testing.T, signal <-chan struct{}, name string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(testwait.Timeout):
		t.Fatalf("timed out waiting for %s", name)
	}
}

func waitForGateResult(t *testing.T, result <-chan error, name string) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-time.After(testwait.Timeout):
		t.Fatalf("timed out waiting for %s", name)
		return nil
	}
}
