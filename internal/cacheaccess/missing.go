package cacheaccess

import (
	"context"
	"errors"
	"os"

	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/model"
)

var ErrCacheBusy = errors.New("cache entry in use")

// HoldMissing returns a release function only for a confirmed missing file.
// The exclusive permit fences cache writes until the task settles.
func (g *Gate) HoldMissing(ctx context.Context, files cache.Cache, bucket string, contentID int64) (func(), error) {
	if g == nil || files == nil {
		return nil, errors.New("cache reader is unavailable")
	}
	key := model.ContentCacheKey(contentID)
	check := func() (bool, error) {
		body, _, err := files.Get(ctx, bucket, key)
		if os.IsNotExist(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if body == nil {
			return false, errors.New("cache returned an empty read handle")
		}
		return false, body.Close()
	}
	if missing, err := check(); !missing {
		return nil, err
	}
	release, held := g.TryHoldDeletion(key)
	if !held {
		return nil, ErrCacheBusy
	}
	if err := files.VerifyIdentity(); err != nil {
		release()
		return nil, err
	}
	if missing, err := check(); !missing {
		release()
		return nil, err
	}
	if err := files.VerifyIdentity(); err != nil {
		release()
		return nil, err
	}
	return release, nil
}
