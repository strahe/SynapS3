package admin

import (
	"context"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/db/repository"
)

func TestObjectSnapshotLoadsOncePerTTLAndOnRefresh(t *testing.T) {
	now := time.Unix(1_000, 0)
	var loads int64
	snapshot := newObjectSnapshot(func(context.Context) (repository.ObjectOverviewSnapshot, error) {
		loads++
		return repository.ObjectOverviewSnapshot{Attention: repository.ObjectAttentionCount{NeedsAttention: loads}}, nil
	}, func() time.Time { return now })
	get := func() int64 {
		t.Helper()
		value, err := snapshot.Get(t.Context())
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		return value.Attention.NeedsAttention
	}

	if first, second := get(), get(); first != 1 || second != 1 {
		t.Fatalf("loads within the TTL = %d then %d, want one load", first, second)
	}
	now = now.Add(objectSnapshotTTL)
	if got := get(); got != 2 {
		t.Fatalf("load after the TTL = %d, want 2", got)
	}
	if _, err := snapshot.Refresh(t.Context()); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if got := get(); got != 3 {
		t.Fatalf("value after Refresh = %d, want the refreshed load 3", got)
	}
}
