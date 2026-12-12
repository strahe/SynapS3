package admin

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/strahe/synaps3/internal/db/repository"
	"golang.org/x/sync/singleflight"
)

const (
	objectSnapshotTTL         = 30 * time.Second
	objectSnapshotLoadTimeout = 20 * time.Second
)

// objectSnapshot holds the latest aggregate of every current object, so the
// metrics loop and the overview API share one full scan.
type objectSnapshot struct {
	load func(context.Context) (repository.ObjectOverviewSnapshot, error)
	now  func() time.Time

	mu       sync.Mutex
	value    repository.ObjectOverviewSnapshot
	loadedAt time.Time
	group    singleflight.Group
}

func newObjectSnapshot(load func(context.Context) (repository.ObjectOverviewSnapshot, error), now func() time.Time) *objectSnapshot {
	return &objectSnapshot{load: load, now: now}
}

// Get returns the aggregate loaded within the last objectSnapshotTTL, loading
// it when there is none.
func (c *objectSnapshot) Get(ctx context.Context) (repository.ObjectOverviewSnapshot, error) {
	c.mu.Lock()
	value, fresh := c.value, !c.loadedAt.IsZero() && c.now().Sub(c.loadedAt) < objectSnapshotTTL
	c.mu.Unlock()
	if fresh {
		return value, nil
	}
	return c.Refresh(ctx)
}

// Refresh loads the aggregate again. Concurrent callers share one load.
func (c *objectSnapshot) Refresh(ctx context.Context) (repository.ObjectOverviewSnapshot, error) {
	ch := c.group.DoChan("objects", func() (any, error) {
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), objectSnapshotLoadTimeout)
		defer cancel()
		value, err := c.load(loadCtx)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		c.value, c.loadedAt = value, c.now()
		c.mu.Unlock()
		return value, nil
	})
	select {
	case result := <-ch:
		if result.Err != nil {
			return repository.ObjectOverviewSnapshot{}, result.Err
		}
		value, ok := result.Val.(repository.ObjectOverviewSnapshot)
		if !ok {
			return repository.ObjectOverviewSnapshot{}, errors.New("object snapshot returned unexpected value")
		}
		return value, nil
	case <-ctx.Done():
		return repository.ObjectOverviewSnapshot{}, ctx.Err()
	}
}
