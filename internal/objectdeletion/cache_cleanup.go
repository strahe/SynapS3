package objectdeletion

import (
	"context"

	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/cacheaccess"
	"github.com/strahe/synaps3/internal/model"
)

type cacheReleaseRepository interface {
	ReleaseContentCacheIfUnreferenced(ctx context.Context, contentID int64, release func() error) (bool, error)
}

type CacheReleaseOutcome string

const (
	CacheReleaseRetained CacheReleaseOutcome = "retained"
	CacheReleaseReleased CacheReleaseOutcome = "released"
	CacheReleaseInUse    CacheReleaseOutcome = "in_use"
)

// ReleaseContentCache removes the cached bytes of one content payload after the
// last object version referencing it has been permanently deleted.
//
// Cache residency is content-addressed, so several versions can share a single
// file. Deleting one of them must leave the file alone; only the disappearance
// of the final reference releases it. The reference decision is rechecked while
// the content row and deletion gate are both held.
//
// The deletion gate is held on the content key for the same reason: two
// versions of identical bytes contend for one file, not one file each. When
// the key is in use it returns CacheReleaseInUse at once and leaves the file
// and the repository untouched.
//
// beforeDelete runs inside the authorized release transaction and must not
// perform repository writes or wait for locks.
func ReleaseContentCache(
	ctx context.Context,
	c cache.Cache,
	gate *cacheaccess.Gate,
	tracker *cacheaccess.Tracker,
	repository cacheReleaseRepository,
	bucketName string,
	contentID int64,
	beforeDelete func(),
) (CacheReleaseOutcome, error) {
	if gate == nil {
		panic("cache release requires a cache access gate")
	}
	if tracker == nil {
		panic("cache release requires a cache access tracker")
	}
	cacheKey := model.ContentCacheKey(contentID)
	release, held := gate.TryHoldDeletion(cacheKey)
	if !held {
		return CacheReleaseInUse, nil
	}
	defer release()
	released, err := repository.ReleaseContentCacheIfUnreferenced(ctx, contentID, func() error {
		if beforeDelete != nil {
			beforeDelete()
		}
		return c.Delete(ctx, bucketName, cacheKey)
	})
	if err != nil {
		return CacheReleaseRetained, err
	}
	if !released {
		return CacheReleaseRetained, nil
	}
	tracker.Forget(contentID)
	return CacheReleaseReleased, nil
}

type orphanDiscardRepository interface {
	DiscardOrphanedContent(ctx context.Context, contentID int64, release func() error) (bool, error)
}

// DiscardOrphanedContent deletes content no object version has ever named,
// together with any file cached under its key. It holds the deletion gate on
// the content key, so it cannot interleave with a write that is committing
// those bytes and naming the content; when the key is in use it leaves the
// content alone. It reports whether the content was deleted.
func DiscardOrphanedContent(
	ctx context.Context,
	c cache.Cache,
	gate *cacheaccess.Gate,
	tracker *cacheaccess.Tracker,
	repository orphanDiscardRepository,
	bucketName string,
	contentID int64,
) (bool, error) {
	if gate == nil {
		panic("orphaned content discard requires a cache access gate")
	}
	if tracker == nil {
		panic("orphaned content discard requires a cache access tracker")
	}
	cacheKey := model.ContentCacheKey(contentID)
	release, held := gate.TryHoldDeletion(cacheKey)
	if !held {
		return false, nil
	}
	defer release()
	discarded, err := repository.DiscardOrphanedContent(ctx, contentID, func() error {
		return c.Delete(ctx, bucketName, cacheKey)
	})
	if err == nil && discarded {
		tracker.Forget(contentID)
	}
	return discarded, err
}
