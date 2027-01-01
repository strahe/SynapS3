package cache

import (
	"context"
	"errors"
	"io"
)

// ErrCacheFull is returned when the cache cannot hold a write's size on top of
// committed and in-progress writes.
var ErrCacheFull = errors.New("cache: storage capacity exceeded")

// ErrSizeExceeded is returned when a write supplies more bytes than the size it
// reserved.
var ErrSizeExceeded = errors.New("cache: write exceeds its declared size")

// ErrInvalidPath is returned when a bucket or key would escape the cache root.
var ErrInvalidPath = errors.New("cache: invalid path (traversal attempt)")

// ObjectInfo holds metadata about a cached object.
type ObjectInfo struct {
	Path     string
	Size     int64
	ETag     string
	Checksum string // SHA-256 hex digest
}

// StagedObject represents a cached file that has been written to a temp location
// but not yet committed to the final cache path.
type StagedObject struct {
	Info     *ObjectInfo
	commit   func() error
	commitAs func(bucket, key string) error
	rollback func() error
	open     func() (io.ReadCloser, error)
}

// Open reads the staged bytes. It fails once the object is committed or rolled
// back.
func (s *StagedObject) Open() (io.ReadCloser, error) { return s.open() }

// Commit renames the staged file to the final cache path (atomic).
func (s *StagedObject) Commit() error { return s.commit() }

// CommitAs commits to a different final path than the one the object was staged
// under. Cache residency is content-addressed, so writers stage the bytes first
// and only learn the destination once the checksum has produced a content row.
func (s *StagedObject) CommitAs(bucket, key string) error { return s.commitAs(bucket, key) }

// Rollback removes the staged temp file without affecting the final cache path.
// Safe to call multiple times and after Commit (no-op if already committed).
func (s *StagedObject) Rollback() error { return s.rollback() }

// StoredForm turns an object into the bytes the cache stores for it. size is
// the length of object, and maxStored the most bytes stored yields.
type StoredForm func(object io.Reader, size int64) (stored io.ReadCloser, maxStored int64, err error)

// CapacitySnapshot uses the same committed and reserved bytes as write admission.
type CapacitySnapshot struct {
	UsedBytes     int64
	ReservedBytes int64
	MaxBytes      int64
}

func (s CapacitySnapshot) OccupiedBytes() int64 { return s.UsedBytes + s.ReservedBytes }

// Cache defines the interface for local object caching.
// Implementations must be safe for concurrent use.
type Cache interface {
	// VerifyIdentity checks that the original cache is still accessible before
	// treating missing files as permanent loss.
	VerifyIdentity() error

	// Put writes data to the cache under the given bucket/key and returns
	// the resulting metadata (path, size, etag, checksum).
	// The data is fsync'd before returning to guarantee durability.
	// size is the most bytes r may supply; the write holds that much capacity
	// before reading r and returns ErrCacheFull without reading when the cache
	// cannot hold it, or ErrSizeExceeded when r supplies more.
	// Returns ErrInvalidPath if bucket/key would escape the cache root.
	Put(ctx context.Context, bucket, key string, r io.Reader, size int64) (*ObjectInfo, error)

	// PutStaged writes data to a temp file (fsync'd) without replacing the
	// existing cache entry. Returns a StagedObject whose Commit method
	// atomically renames the temp file to the final path. If Commit is not
	// called, Rollback removes the temp file. The capacity held for size, as
	// in Put, lasts until Commit or Rollback.
	// Callers commit before the transaction that records the object version.
	PutStaged(ctx context.Context, bucket, key string, r io.Reader, size int64) (*StagedObject, error)

	// Get opens a cached object for reading. Returns os.ErrNotExist if the
	// object is not in the cache.
	// Returns ErrInvalidPath if bucket/key would escape the cache root.
	Get(ctx context.Context, bucket, key string) (io.ReadCloser, *ObjectInfo, error)

	// Delete removes an object from the cache.
	// Returns ErrInvalidPath if bucket/key would escape the cache root.
	Delete(ctx context.Context, bucket, key string) error

	// Exists reports whether an object is present in the cache.
	Exists(ctx context.Context, bucket, key string) bool

	// UsedBytes returns the total bytes consumed by committed cache files,
	// including quarantined files and multipart parts.
	UsedBytes() int64

	CapacitySnapshot() CapacitySnapshot

	// ConsumeRefusedWriteBytes returns the largest capacity reservation refused
	// since the previous call and clears the record. The capacity task owns it.
	ConsumeRefusedWriteBytes() int64

	// CreateBucketDir ensures the directory for a bucket exists.
	// Returns ErrInvalidPath if bucket would escape the cache root.
	CreateBucketDir(ctx context.Context, bucket string) error

	// DeleteBucketDir removes the cache directory for a bucket.
	// Returns ErrInvalidPath if bucket would escape the cache root.
	DeleteBucketDir(ctx context.Context, bucket string) error

	// PutPartStaged reserves and writes a part beside its final upload path.
	// Commit publishes the part; Rollback releases an unpublished reservation.
	PutPartStaged(ctx context.Context, uploadID string, partNumber int, r io.Reader, size int64) (*StagedObject, error)

	// AssemblePartsStaged concatenates the specified parts in order into a
	// staged file next to bucket/key, plus the ordered list of individual part
	// MD5 hex digests. With a form, the staged file holds the stored form of
	// the concatenated parts. The caller names the final destination through
	// Commit or CommitAs once the staged checksum has resolved a content row.
	// The part files are NOT deleted; call DeleteUpload. Capacity for the
	// staged size is held before assembly starts.
	AssemblePartsStaged(ctx context.Context, bucket, key, uploadID string, partNumbers []int, form StoredForm) (*StagedObject, []string, error)

	// DeleteUpload removes all part files for the given upload ID.
	DeleteUpload(ctx context.Context, uploadID string) error
}
