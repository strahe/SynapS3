package repository

// cacheBindingFacts describe the database and the cache directory at startup.
// NewDatabase holds while no business records exist, with or without an
// identity row. Bound and CacheID describe the identity row when HasIdentity.
// RecordsCachedContent holds while the database records cached content,
// including a part of a multipart upload in progress.
type cacheBindingFacts struct {
	HasIdentity          bool
	NewDatabase          bool
	Bound                bool
	CacheID              string
	RecordsCachedContent bool
	DirMarker            string
	DirHasContent        bool
}

type cacheBindingAction int

const (
	cacheBindingCreatePending cacheBindingAction = iota + 1
	cacheBindingConfirm
	cacheBindingLeavePending
	cacheBindingProceed
)

// decideCacheBinding decides whether the cache directory may be used with the
// database.
func decideCacheBinding(f cacheBindingFacts) (cacheBindingAction, error) {
	if !f.HasIdentity {
		switch {
		case !f.NewDatabase:
			return 0, ErrDeploymentIdentityMissing
		case f.DirHasContent:
			return 0, ErrCacheNotEmpty
		case f.DirMarker != "":
			return 0, ErrCacheClaimed
		default:
			return cacheBindingCreatePending, nil
		}
	}
	ownMarker := f.DirMarker != "" && f.DirMarker == f.CacheID
	if f.Bound {
		switch {
		case f.DirMarker == "":
			return 0, ErrCacheMissing
		case !ownMarker:
			return 0, ErrCacheMismatch
		case !f.DirHasContent && f.RecordsCachedContent:
			return 0, ErrCacheMissing
		default:
			return cacheBindingProceed, nil
		}
	}
	switch {
	case !f.DirHasContent && f.RecordsCachedContent:
		return 0, ErrCacheMissing
	case ownMarker:
		return cacheBindingConfirm, nil
	case f.DirHasContent && f.NewDatabase:
		return 0, ErrCacheNotEmpty
	case f.DirHasContent && f.DirMarker != "":
		return 0, ErrCacheMismatch
	case f.DirMarker != "":
		return 0, ErrCacheClaimed
	default:
		return cacheBindingLeavePending, nil
	}
}
