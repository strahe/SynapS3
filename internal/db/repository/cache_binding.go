package repository

// cacheBindingFacts describe the database and the cache directory at startup.
// NewDatabase holds while no business records exist, with or without an
// identity row. Bound and CacheID describe the identity row when HasIdentity.
type cacheBindingFacts struct {
	HasIdentity   bool
	NewDatabase   bool
	Bound         bool
	CacheID       string
	DirMarker     string
	DirHasContent bool
}

func validateCacheBinding(f cacheBindingFacts) error {
	if !f.HasIdentity {
		switch {
		case !f.NewDatabase:
			return ErrDeploymentIdentityMissing
		case f.DirHasContent:
			return ErrCacheNotEmpty
		case f.DirMarker != "":
			return ErrCacheClaimed
		default:
			return nil
		}
	}
	if f.DirMarker == f.CacheID {
		return nil
	}
	if f.Bound {
		switch {
		case f.DirMarker != "":
			return ErrCacheMismatch
		case f.DirHasContent:
			return ErrCacheMissing
		default:
			return nil
		}
	}
	switch {
	case f.DirHasContent && f.NewDatabase:
		return ErrCacheNotEmpty
	case f.DirHasContent && f.DirMarker != "":
		return ErrCacheMismatch
	case f.DirMarker != "":
		return ErrCacheClaimed
	default:
		return nil
	}
}
