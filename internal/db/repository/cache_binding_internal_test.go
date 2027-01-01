package repository

import (
	"errors"
	"testing"
)

func TestValidateCacheBinding(t *testing.T) {
	const own, other = "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"
	pending := func(f cacheBindingFacts) cacheBindingFacts {
		f.HasIdentity, f.CacheID = true, own
		return f
	}
	bound := func(f cacheBindingFacts) cacheBindingFacts {
		f = pending(f)
		f.Bound = true
		return f
	}
	tests := []struct {
		name    string
		facts   cacheBindingFacts
		wantErr error
	}{
		{name: "new database, missing or empty directory", facts: cacheBindingFacts{NewDatabase: true}},
		{name: "new database, empty directory with another marker", facts: cacheBindingFacts{NewDatabase: true, DirMarker: other}, wantErr: ErrCacheClaimed},
		{name: "new database, directory with content", facts: cacheBindingFacts{NewDatabase: true, DirHasContent: true}, wantErr: ErrCacheNotEmpty},
		{name: "new database, marked directory with content", facts: cacheBindingFacts{NewDatabase: true, DirHasContent: true, DirMarker: other}, wantErr: ErrCacheNotEmpty},
		{name: "records without identity", facts: cacheBindingFacts{}, wantErr: ErrDeploymentIdentityMissing},
		{name: "records without identity, empty directory with another marker", facts: cacheBindingFacts{DirMarker: other}, wantErr: ErrDeploymentIdentityMissing},
		{name: "records without identity, directory with content", facts: cacheBindingFacts{DirHasContent: true, DirMarker: other}, wantErr: ErrDeploymentIdentityMissing},

		{name: "pending, own marker", facts: pending(cacheBindingFacts{DirMarker: own, DirHasContent: true})},
		{name: "pending, own marker, empty directory", facts: pending(cacheBindingFacts{NewDatabase: true, DirMarker: own})},
		{name: "pending, own marker, empty directory, records without cached content", facts: pending(cacheBindingFacts{DirMarker: own})},
		{name: "pending, still new, directory with content", facts: pending(cacheBindingFacts{NewDatabase: true, DirHasContent: true}), wantErr: ErrCacheNotEmpty},
		{name: "pending, still new, directory with content and another marker", facts: pending(cacheBindingFacts{NewDatabase: true, DirHasContent: true, DirMarker: other}), wantErr: ErrCacheNotEmpty},
		{name: "pending, unmarked directory with content", facts: pending(cacheBindingFacts{DirHasContent: true})},
		{name: "pending, directory with content and another marker", facts: pending(cacheBindingFacts{DirHasContent: true, DirMarker: other}), wantErr: ErrCacheMismatch},
		{name: "pending, empty directory", facts: pending(cacheBindingFacts{})},
		{name: "pending, still new, empty directory", facts: pending(cacheBindingFacts{NewDatabase: true})},
		{name: "pending, empty directory with another marker", facts: pending(cacheBindingFacts{DirMarker: other}), wantErr: ErrCacheClaimed},
		{name: "pending, still new, empty directory with another marker", facts: pending(cacheBindingFacts{NewDatabase: true, DirMarker: other}), wantErr: ErrCacheClaimed},

		{name: "bound, own marker", facts: bound(cacheBindingFacts{DirMarker: own, DirHasContent: true})},
		{name: "bound, own marker, empty directory", facts: bound(cacheBindingFacts{DirMarker: own})},
		{name: "bound, no marker", facts: bound(cacheBindingFacts{DirHasContent: true}), wantErr: ErrCacheMissing},
		{name: "bound, no marker, empty directory", facts: bound(cacheBindingFacts{})},
		{name: "bound, another marker", facts: bound(cacheBindingFacts{DirMarker: other, DirHasContent: true}), wantErr: ErrCacheMismatch},
		{name: "bound, another marker, empty directory", facts: bound(cacheBindingFacts{DirMarker: other}), wantErr: ErrCacheMismatch},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateCacheBinding(tt.facts)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("validateCacheBinding(%+v) = %v, want %v", tt.facts, err, tt.wantErr)
			}
		})
	}
}
