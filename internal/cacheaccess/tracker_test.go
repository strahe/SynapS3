package cacheaccess

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/strahe/synaps3/internal/cacheeviction"
	"github.com/strahe/synaps3/internal/model"
)

type recordingAccessStore struct {
	mu          sync.Mutex
	fail        bool
	blocked     chan struct{}
	accessCalls map[int64][]time.Time
	commitCalls map[int64][]time.Time
	stored      map[int64]time.Time
}

func newRecordingAccessStore() *recordingAccessStore {
	return &recordingAccessStore{
		accessCalls: make(map[int64][]time.Time),
		commitCalls: make(map[int64][]time.Time),
		stored:      make(map[int64]time.Time),
	}
}

func (s *recordingAccessStore) RecordContentCacheAccess(
	ctx context.Context,
	contentID int64,
	accessedAt time.Time,
) error {
	return s.record(ctx, s.accessCalls, contentID, accessedAt)
}

func (s *recordingAccessStore) RecordContentCacheCommit(
	ctx context.Context,
	contentID int64,
	accessedAt time.Time,
) error {
	return s.record(ctx, s.commitCalls, contentID, accessedAt)
}

func (s *recordingAccessStore) record(
	ctx context.Context,
	calls map[int64][]time.Time,
	contentID int64,
	accessedAt time.Time,
) error {
	s.mu.Lock()
	blocked := s.blocked
	s.mu.Unlock()
	if blocked != nil {
		select {
		case <-blocked:
		case <-ctx.Done():
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	calls[contentID] = append(calls[contentID], accessedAt)
	if s.fail {
		return errors.New("database unavailable")
	}
	if accessedAt.After(s.stored[contentID]) {
		s.stored[contentID] = accessedAt
	}
	return nil
}

func (s *recordingAccessStore) setFail(fail bool) {
	s.mu.Lock()
	s.fail = fail
	s.mu.Unlock()
}

func (s *recordingAccessStore) blockWrites() func() {
	blocked := make(chan struct{})
	s.mu.Lock()
	s.blocked = blocked
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		s.blocked = nil
		s.mu.Unlock()
		close(blocked)
	}
}

func (s *recordingAccessStore) callCounts(contentID int64) (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.accessCalls[contentID]), len(s.commitCalls[contentID])
}

func (s *recordingAccessStore) storedAccess(contentID int64) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stored[contentID]
}

func TestTrackerCoalescesAccessWritesAndKeepsLatestTimestamp(t *testing.T) {
	store := newRecordingAccessStore()
	tracker := NewTracker(time.Minute, store)
	now := time.Date(2026, time.July, 28, 1, 0, 0, 0, time.UTC)
	tracker.now = func() time.Time { return now }

	if err := tracker.RecordAccess(context.Background(), 1, nil); err != nil {
		t.Fatalf("first RecordAccess: %v", err)
	}
	now = now.Add(10 * time.Second)
	if err := tracker.RecordAccess(context.Background(), 1, nil); err != nil {
		t.Fatalf("second RecordAccess: %v", err)
	}
	accessCalls, commitCalls := store.callCounts(1)
	if accessCalls != 1 || commitCalls != 0 {
		t.Fatalf("store calls = access %d commit %d, want 1 and 0", accessCalls, commitCalls)
	}
	if got := tracker.Latest(1); !got.Equal(now) {
		t.Fatalf("Latest = %s, want %s", got, now)
	}

	now = now.Add(time.Minute)
	if err := tracker.RecordAccess(context.Background(), 1, nil); err != nil {
		t.Fatalf("third RecordAccess: %v", err)
	}
	accessCalls, _ = store.callCounts(1)
	if accessCalls != 2 {
		t.Fatalf("access writes = %d, want 2", accessCalls)
	}
}

func TestTrackerCommitFailureRetriesAsCommitDuringSweep(t *testing.T) {
	store := newRecordingAccessStore()
	store.setFail(true)
	tracker := NewTracker(time.Minute, store)
	gate := NewGate()
	now := time.Date(2026, time.July, 28, 2, 0, 0, 0, time.UTC)
	tracker.now = func() time.Time { return now }

	if err := tracker.RecordCommit(context.Background(), 2, nil); err == nil {
		t.Fatal("RecordCommit error = nil, want persistence failure")
	}
	store.setFail(false)
	now = now.Add(time.Minute)
	failed, err := tracker.sweep(context.Background(), gate)
	if err != nil || failed != 0 {
		t.Fatalf("sweep: failed=%d err=%v", failed, err)
	}
	accessCalls, commitCalls := store.callCounts(2)
	if accessCalls != 0 || commitCalls != 2 {
		t.Fatalf("store calls = access %d commit %d, want 0 and 2", accessCalls, commitCalls)
	}
}

func TestTrackerSweepDoesNotPersistForgottenCommitAfterDeletion(t *testing.T) {
	store := newRecordingAccessStore()
	store.setFail(true)
	tracker := NewTracker(0, store)
	gate := NewGate()
	if err := tracker.RecordCommit(context.Background(), 3, nil); err == nil {
		t.Fatal("RecordCommit error = nil, want persistence failure")
	}
	store.setFail(false)

	deleteStarted := make(chan struct{})
	releaseDelete := make(chan struct{})
	deleteDone := make(chan struct{})
	go func() {
		if err := gate.GuardDeletion(t.Context(), model.ContentCacheKey(3), func() {
			close(deleteStarted)
			<-releaseDelete
			tracker.Forget(3)
		}); err != nil {
			t.Errorf("GuardDeletion: %v", err)
		}
		close(deleteDone)
	}()
	waitForGateSignal(t, deleteStarted, "deletion start")

	if failed, err := tracker.sweep(t.Context(), gate); err != nil || failed != 0 {
		t.Fatalf("sweep of busy content: failed=%d err=%v", failed, err)
	}

	close(releaseDelete)
	waitForGateSignal(t, deleteDone, "deletion completion")
	if failed, err := tracker.sweep(t.Context(), gate); err != nil || failed != 0 {
		t.Fatalf("sweep after deletion: failed=%d err=%v", failed, err)
	}
	accessCalls, commitCalls := store.callCounts(3)
	if accessCalls != 0 || commitCalls != 1 {
		t.Fatalf("store calls = access %d commit %d, want only the initial failed commit", accessCalls, commitCalls)
	}
}

func TestTrackerSweepSkipsQueuedDeletionAndRetainsPendingCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newRecordingAccessStore()
		store.setFail(true)
		tracker := NewTracker(0, store)
		gate := NewGate()
		if err := tracker.RecordCommit(t.Context(), 3, nil); err == nil {
			t.Fatal("expected initial commit persistence failure")
		}
		store.setFail(false)
		release, err := gate.HoldRead(t.Context(), model.ContentCacheKey(3))
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		deleteDone := make(chan error, 1)
		go func() {
			deleteDone <- gate.GuardDeletion(t.Context(), model.ContentCacheKey(3), func() {})
		}()
		synctest.Wait()
		if failed, err := tracker.sweep(t.Context(), gate); err != nil || failed != 0 {
			t.Fatalf("sweep of queued deletion: failed=%d err=%v", failed, err)
		}
		if _, commits := store.callCounts(3); commits != 1 {
			t.Fatalf("busy content was persisted: commits=%d", commits)
		}
		release()
		if err := <-deleteDone; err != nil {
			t.Fatal(err)
		}
		if failed, err := tracker.sweep(t.Context(), gate); err != nil || failed != 0 {
			t.Fatalf("sweep after deletion: failed=%d err=%v", failed, err)
		}
		if _, commits := store.callCounts(3); commits != 2 {
			t.Fatalf("skipped commit was not retried: commits=%d", commits)
		}
	})
}

func TestTrackerPausesLRUUntilOverflowAccessPersists(t *testing.T) {
	store := newRecordingAccessStore()
	store.setFail(true)
	tracker := NewTracker(time.Minute, store)
	tracker.maxEntriesPerShard = 1
	tracker.idleRetention = time.Hour
	gate := NewGate()
	now := time.Date(2026, time.July, 28, 3, 0, 0, 0, time.UTC)
	tracker.now = func() time.Time { return now }
	contentIDs := sameTrackerShardContentIDs(tracker, 2)

	if err := tracker.RecordAccess(context.Background(), contentIDs[0], nil); err == nil {
		t.Fatal("tracked RecordAccess error = nil, want persistence failure")
	}
	if !tracker.SafeForLRU() {
		t.Fatal("SafeForLRU = false after a tracked access failed to persist")
	}

	now = now.Add(time.Second)
	overflowAccess := now
	if err := tracker.RecordAccess(context.Background(), contentIDs[1], nil); err == nil {
		t.Fatal("overflow RecordAccess error = nil, want persistence failure")
	}
	if tracker.SafeForLRU() {
		t.Fatal("SafeForLRU = true while an access beyond shard capacity is unsaved")
	}
	if got := tracker.Latest(contentIDs[1]); !got.Equal(overflowAccess) {
		t.Fatalf("Latest of overflow content = %s, want %s", got, overflowAccess)
	}

	now = now.Add(time.Minute)
	if failed, err := tracker.sweep(context.Background(), gate); err == nil || failed == 0 {
		t.Fatalf("sweep with a failing store: failed=%d err=%v, want failures", failed, err)
	}
	if tracker.SafeForLRU() {
		t.Fatal("SafeForLRU = true after a failed retry")
	}
	if got := tracker.Latest(contentIDs[1]); !got.Equal(overflowAccess) {
		t.Fatalf("Latest of overflow content after a failed retry = %s, want %s", got, overflowAccess)
	}

	store.setFail(false)
	now = now.Add(time.Minute)
	if failed, err := tracker.sweep(context.Background(), gate); err != nil || failed != 0 {
		t.Fatalf("sweep after recovery: failed=%d err=%v", failed, err)
	}
	if !tracker.SafeForLRU() {
		t.Fatal("SafeForLRU = false after the overflow access was saved")
	}
	if got := store.storedAccess(contentIDs[1]); !got.Equal(overflowAccess) {
		t.Fatalf("saved access of overflow content = %s, want %s", got, overflowAccess)
	}
	if got := tracker.Latest(contentIDs[1]); !got.Equal(overflowAccess) {
		t.Fatalf("Latest of overflow content after recovery = %s, want %s", got, overflowAccess)
	}
}

func TestTrackerForgetOfOverflowAccessResumesLRU(t *testing.T) {
	store := newRecordingAccessStore()
	store.setFail(true)
	tracker := NewTracker(time.Minute, store)
	tracker.maxEntriesPerShard = 1
	contentIDs := sameTrackerShardContentIDs(tracker, 2)
	_ = tracker.RecordAccess(context.Background(), contentIDs[0], nil)
	_ = tracker.RecordAccess(context.Background(), contentIDs[1], nil)
	if tracker.SafeForLRU() {
		t.Fatal("SafeForLRU = true while an access beyond shard capacity is unsaved")
	}

	tracker.Forget(contentIDs[0])
	if tracker.SafeForLRU() {
		t.Fatal("SafeForLRU = true after forgetting a content within shard capacity")
	}
	tracker.Forget(contentIDs[1])
	if !tracker.SafeForLRU() {
		t.Fatal("SafeForLRU = false after forgetting the overflow content")
	}
}

func TestTrackerOverflowWriteIgnoresRequestCancellation(t *testing.T) {
	store := newRecordingAccessStore()
	store.setFail(true)
	tracker := NewTracker(time.Minute, store)
	tracker.maxEntriesPerShard = 1
	contentIDs := sameTrackerShardContentIDs(tracker, 2)
	if err := tracker.RecordAccess(context.Background(), contentIDs[0], nil); err == nil {
		t.Fatal("tracked RecordAccess error = nil, want persistence failure")
	}
	store.setFail(false)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := tracker.RecordAccess(ctx, contentIDs[1], nil); err != nil {
		t.Fatalf("overflow RecordAccess with a cancelled request: %v", err)
	}
	if got := store.storedAccess(contentIDs[1]); got.IsZero() {
		t.Fatal("overflow access was not saved")
	}
	if !tracker.SafeForLRU() {
		t.Fatal("SafeForLRU = false after a cancelled request's access was saved")
	}
}

func TestTrackerOverflowWriteStopsWaitingForStalledStore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newRecordingAccessStore()
		store.setFail(true)
		tracker := NewTracker(time.Minute, store)
		tracker.maxEntriesPerShard = 1
		contentIDs := sameTrackerShardContentIDs(tracker, 2)
		if err := tracker.RecordAccess(t.Context(), contentIDs[0], nil); err == nil {
			t.Fatal("tracked RecordAccess error = nil, want persistence failure")
		}
		store.blockWrites()

		started := time.Now()
		err := tracker.RecordAccess(t.Context(), contentIDs[1], nil)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("overflow RecordAccess on a stalled store = %v, want deadline exceeded", err)
		}
		if waited := time.Since(started); waited != overflowWriteTimeout {
			t.Fatalf("overflow write waited %s, want %s", waited, overflowWriteTimeout)
		}
		if got, want := tracker.Latest(contentIDs[1]), cacheeviction.NormalizeAccessTime(started); !got.Equal(want) {
			t.Fatalf("Latest of overflow content = %s, want %s", got, want)
		}
		if tracker.SafeForLRU() {
			t.Fatal("SafeForLRU = true after the overflow write timed out")
		}
	})
}

func TestTrackerCountsRepeatedOverflowFailuresOfOneContentOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newRecordingAccessStore()
		store.setFail(true)
		tracker := NewTracker(0, store)
		tracker.maxEntriesPerShard = 1
		gate := NewGate()
		contentIDs := sameTrackerShardContentIDs(tracker, 2)
		if err := tracker.RecordAccess(t.Context(), contentIDs[0], nil); err == nil {
			t.Fatal("tracked RecordAccess error = nil, want persistence failure")
		}
		release := store.blockWrites()

		var readers sync.WaitGroup
		for range 2 {
			readers.Go(func() {
				err := tracker.RecordAccess(t.Context(), contentIDs[1], nil)
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("overflow RecordAccess on a stalled store = %v, want deadline exceeded", err)
				}
			})
		}
		readers.Wait()
		if got := tracker.overflowEntries.Load(); got != 1 {
			t.Fatalf("overflow counter after two failed writes for one content = %d, want 1", got)
		}

		release()
		store.setFail(false)
		if failed, err := tracker.sweep(t.Context(), gate); err != nil || failed != 0 {
			t.Fatalf("sweep after recovery: failed=%d err=%v", failed, err)
		}
		if !tracker.SafeForLRU() {
			t.Fatal("SafeForLRU = false after the overflow access was saved")
		}
	})
}

func TestTrackerForgetDuringOverflowRetryResumesLRU(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newRecordingAccessStore()
		store.setFail(true)
		tracker := NewTracker(0, store)
		tracker.maxEntriesPerShard = 1
		gate := NewGate()
		contentIDs := sameTrackerShardContentIDs(tracker, 2)
		_ = tracker.RecordAccess(t.Context(), contentIDs[0], nil)
		_ = tracker.RecordAccess(t.Context(), contentIDs[1], nil)
		tracker.Forget(contentIDs[0])
		if tracker.SafeForLRU() {
			t.Fatal("SafeForLRU = true while an access beyond shard capacity is unsaved")
		}

		store.setFail(false)
		release := store.blockWrites()
		swept := make(chan error, 1)
		go func() {
			_, err := tracker.sweep(t.Context(), gate)
			swept <- err
		}()
		synctest.Wait()
		tracker.Forget(contentIDs[1])
		release()
		if err := <-swept; err != nil {
			t.Fatalf("sweep: %v", err)
		}

		if got := tracker.overflowEntries.Load(); got != 0 {
			t.Fatalf("overflow counter = %d, want 0", got)
		}
		if !tracker.SafeForLRU() {
			t.Fatal("SafeForLRU = false after the overflow content was forgotten during its retry")
		}
	})
}

func TestTrackerOverflowCountSettlesUnderConcurrentAccessAndForget(t *testing.T) {
	store := newRecordingAccessStore()
	store.setFail(true)
	tracker := NewTracker(0, store)
	tracker.maxEntriesPerShard = 1
	gate := NewGate()
	contentIDs := sameTrackerShardContentIDs(tracker, 32)

	const recordersPerContent = 2
	start := make(chan struct{})
	secondRound := make(chan struct{})
	stopSweeping := make(chan struct{})
	var firstRound, recorders, sweeper sync.WaitGroup
	firstRound.Add(recordersPerContent * len(contentIDs))
	for index, contentID := range contentIDs {
		for range recordersPerContent {
			recorders.Go(func() {
				<-start
				_ = tracker.RecordAccess(context.Background(), contentID, nil)
				firstRound.Done()
				<-secondRound
				if index%2 == 0 {
					tracker.Forget(contentID)
					return
				}
				_ = tracker.RecordAccess(context.Background(), contentID, nil)
			})
		}
	}
	sweeper.Go(func() {
		<-start
		for {
			select {
			case <-stopSweeping:
				return
			default:
				_, _ = tracker.sweep(context.Background(), gate)
			}
		}
	})

	close(start)
	firstRound.Wait()
	if tracker.SafeForLRU() {
		t.Fatal("SafeForLRU = true while accesses beyond shard capacity are unsaved")
	}
	store.setFail(false)
	close(secondRound)
	recorders.Wait()
	close(stopSweeping)
	sweeper.Wait()

	if flagged, counted := overflowEntryCount(tracker), tracker.overflowEntries.Load(); flagged != counted {
		t.Fatalf("overflow entries = %d, counter = %d", flagged, counted)
	}
	if failed, err := tracker.sweep(context.Background(), gate); err != nil || failed != 0 {
		t.Fatalf("final sweep: failed=%d err=%v", failed, err)
	}
	if flagged, counted := overflowEntryCount(tracker), tracker.overflowEntries.Load(); flagged != 0 || counted != 0 {
		t.Fatalf("after final sweep: overflow entries = %d, counter = %d, want 0 and 0", flagged, counted)
	}
	if !tracker.SafeForLRU() {
		t.Fatal("SafeForLRU = false after every access was saved or forgotten")
	}
}

func TestTrackerEvictsCleanEntryAtShardCapacity(t *testing.T) {
	store := newRecordingAccessStore()
	tracker := NewTracker(time.Minute, store)
	tracker.maxEntriesPerShard = 1
	now := time.Date(2026, time.July, 28, 4, 0, 0, 0, time.UTC)
	tracker.now = func() time.Time { return now }
	contentIDs := sameTrackerShardContentIDs(tracker, 2)

	if err := tracker.RecordAccess(context.Background(), contentIDs[0], nil); err != nil {
		t.Fatalf("first RecordAccess: %v", err)
	}
	now = now.Add(time.Second)
	if err := tracker.RecordAccess(context.Background(), contentIDs[1], nil); err != nil {
		t.Fatalf("second RecordAccess: %v", err)
	}

	if got := tracker.Latest(contentIDs[0]); !got.IsZero() {
		t.Fatalf("evicted clean entry access = %s, want zero", got)
	}
	if got := tracker.Latest(contentIDs[1]); !got.Equal(now) {
		t.Fatalf("retained entry access = %s, want %s", got, now)
	}
	if !tracker.SafeForLRU() {
		t.Fatal("clean capacity eviction must not pause LRU")
	}
}

func TestTrackerForgetRemovesVersionState(t *testing.T) {
	store := newRecordingAccessStore()
	tracker := NewTracker(time.Minute, store)
	if err := tracker.RecordAccess(context.Background(), 4, nil); err != nil {
		t.Fatalf("RecordAccess: %v", err)
	}
	tracker.Forget(4)
	if got := tracker.Latest(4); !got.IsZero() {
		t.Fatalf("Latest after Forget = %s, want zero", got)
	}
}

func TestTrackerAdvancesPastEqualDurableTimestamp(t *testing.T) {
	store := newRecordingAccessStore()
	tracker := NewTracker(time.Minute, store)
	durable := time.Date(2026, time.July, 28, 5, 0, 0, 123456000, time.UTC)
	tracker.now = func() time.Time { return durable }
	if err := tracker.RecordAccess(context.Background(), 5, &durable); err != nil {
		t.Fatalf("RecordAccess: %v", err)
	}
	want := durable.Add(time.Microsecond)
	if got := tracker.Latest(5); !got.Equal(want) {
		t.Fatalf("Latest = %s, want %s", got, want)
	}
}

func overflowEntryCount(tracker *Tracker) int64 {
	var count int64
	for index := range tracker.shards {
		shard := &tracker.shards[index]
		shard.mu.Lock()
		for _, entry := range shard.entries {
			if entry.overflow {
				count++
			}
		}
		shard.mu.Unlock()
	}
	return count
}

func sameTrackerShardContentIDs(tracker *Tracker, count int) []int64 {
	const first int64 = 1000
	target := tracker.shard(first)
	contentIDs := []int64{first}
	for candidate := first + 1; len(contentIDs) < count; candidate++ {
		if tracker.shard(candidate) == target {
			contentIDs = append(contentIDs, candidate)
		}
	}
	return contentIDs
}
