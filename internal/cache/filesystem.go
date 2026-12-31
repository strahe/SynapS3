package cache

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"hash/fnv"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const privateDirMode os.FileMode = 0o700

// sizeLimitWriter fails a write that would go past the size its caller reserved.
type sizeLimitWriter struct {
	w         io.Writer
	remaining int64
}

func (l *sizeLimitWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > l.remaining {
		return 0, ErrSizeExceeded
	}
	n, err := l.w.Write(p)
	l.remaining -= int64(n)
	return n, err
}

// Filesystem implements the Cache interface using the local filesystem.
type Filesystem struct {
	root      string
	cacheID   string
	maxBytes  int64 // 0 means unlimited
	usedBytes atomic.Int64
	// keyShards serialize per-key file replacement and accounting. Delete takes
	// one inside database transactions, so a holder only renames, removes, or
	// syncs a single file and never waits on request data; the only lock it may
	// take is capacityMu, which is held only for counter updates.
	keyShards [256]sync.Mutex

	// dirMu is held for writing while ensureDir creates a directory and syncs
	// it into its parent, and for reading while it checks one exists, so a
	// directory found under the read lock is durable. No key shard is held
	// while it is taken.
	dirMu sync.RWMutex

	// capacityMu admits writes against usedBytes plus reservedBytes, so
	// committed and in-progress bytes together never exceed maxBytes.
	capacityMu    sync.Mutex
	reservedBytes int64
	refusedBytes  int64
}

// capacityReservation is the capacity one write holds until it commits or
// is abandoned.
type capacityReservation struct {
	f    *Filesystem
	held int64
}

// reserve holds size bytes for a write that has not started, or returns
// ErrCacheFull when the cache cannot hold them.
func (f *Filesystem) reserve(size int64) (*capacityReservation, error) {
	if size < 0 {
		return nil, fmt.Errorf("cache: negative write size %d", size)
	}
	res := &capacityReservation{f: f}
	if f.maxBytes <= 0 {
		return res, nil
	}
	f.capacityMu.Lock()
	defer f.capacityMu.Unlock()
	// Compared as remaining room so a huge size cannot overflow the sum.
	if size > f.maxBytes-f.usedBytes.Load()-f.reservedBytes {
		f.refusedBytes = max(f.refusedBytes, size)
		return nil, ErrCacheFull
	}
	f.reservedBytes += size
	res.held = size
	return res, nil
}

// settle records a committed write that changed usage by delta and releases
// the capacity it held in the same step.
func (r *capacityReservation) settle(delta int64) {
	r.f.capacityMu.Lock()
	r.f.usedBytes.Add(delta)
	r.f.reservedBytes -= r.held
	r.f.capacityMu.Unlock()
	r.held = 0
}

// release returns the capacity held by a write that will not commit.
func (r *capacityReservation) release() {
	if r.held == 0 {
		return
	}
	r.f.capacityMu.Lock()
	r.f.reservedBytes -= r.held
	r.f.capacityMu.Unlock()
	r.held = 0
}

var _ Cache = (*Filesystem)(nil)

// shardFor returns the shard mutex for a given bucket/key pair.
func (f *Filesystem) shardFor(bucket, key string) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(bucket + "/" + key))
	return &f.keyShards[h.Sum32()%256]
}

// NewFilesystem creates a filesystem-backed cache rooted at dir.
// maxBytes sets the capacity limit (0 = unlimited).
// On startup it walks existing files to initialise usedBytes and removes stale temp files.
func NewFilesystem(dir string, maxBytes int64) (*Filesystem, error) {
	absRoot, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("resolving cache root %s: %w", dir, err)
	}
	return openFilesystem(absRoot, "", maxBytes)
}

func openFilesystem(absRoot, cacheID string, maxBytes int64) (*Filesystem, error) {
	if err := ensureRootDir(absRoot); err != nil {
		return nil, fmt.Errorf("creating cache root %s: %w", absRoot, err)
	}
	if err := syncDir(absRoot); err != nil {
		return nil, fmt.Errorf("cache directory %s does not support directory sync: %w", absRoot, err)
	}

	id, err := checkedIdentity(absRoot, cacheID)
	if err != nil {
		return nil, err
	}
	f := &Filesystem{root: absRoot, cacheID: id, maxBytes: maxBytes}

	scan := startupScan{root: absRoot, lastProgress: time.Now()}
	if err := scan.walkDir(absRoot); err != nil {
		return nil, fmt.Errorf("walking cache dir: %w", err)
	}

	f.usedBytes.Store(scan.bytes)
	slog.Info("cache initialized", "root", absRoot, "files", scan.files, "bytes", scan.bytes, "stale_tmp_removed", scan.tmpRemoved)

	return f, nil
}

const (
	startupWalkBatch        = 256
	startupProgressInterval = 10 * time.Second
)

type startupScan struct {
	root         string
	files        int
	bytes        int64
	tmpRemoved   int
	lastProgress time.Time
}

// walkDir reads dir in batches of startupWalkBatch entries and removes the
// directory's stale temp files once it has been read to the end.
func (s *startupScan) walkDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()

	var stale []string
	for {
		entries, readErr := d.ReadDir(startupWalkBatch)
		for _, entry := range entries {
			path := filepath.Join(dir, entry.Name())
			switch {
			case entry.IsDir():
				if err := s.walkDir(path); err != nil {
					return err
				}
			case isTempName(entry.Name()):
				stale = append(stale, path)
			case dir == s.root && entry.Name() == identityFileName:
			default:
				if info, infoErr := entry.Info(); infoErr == nil {
					s.bytes += info.Size()
					s.files++
				}
			}
			s.logProgress()
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return readErr
		}
	}
	for _, path := range stale {
		if os.Remove(path) == nil {
			s.tmpRemoved++
		}
	}
	return nil
}

func (s *startupScan) logProgress() {
	now := time.Now()
	if now.Sub(s.lastProgress) < startupProgressInterval {
		return
	}
	s.lastProgress = now
	slog.Info("scanning cache directory", "root", s.root, "files", s.files, "bytes", s.bytes)
}

func ensurePrivateDir(path string) error {
	if err := os.MkdirAll(path, privateDirMode); err != nil {
		return err
	}
	return checkPrivateDir(path)
}

func checkPrivateDir(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", path)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != privateDirMode {
		return os.Chmod(path, privateDirMode)
	}
	return nil
}

// ensureDir creates the missing levels of dir below the cache root as
// createDirs does and keeps dir private.
func (f *Filesystem) ensureDir(dir string) error {
	f.dirMu.RLock()
	err := checkPrivateDir(dir)
	f.dirMu.RUnlock()
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	rel, relErr := filepath.Rel(f.root, dir)
	if relErr != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return ErrInvalidPath
	}
	if rel == "." {
		return err
	}

	f.dirMu.Lock()
	defer f.dirMu.Unlock()
	if err := createDirs(f.root, rel); err != nil {
		return err
	}
	return checkPrivateDir(dir)
}

// ensureRootDir creates the missing levels of the absolute path root as
// createDirs does and keeps root private.
func ensureRootDir(root string) error {
	existing := root
	for {
		_, err := os.Stat(existing)
		if err == nil {
			break
		}
		parent := filepath.Dir(existing)
		if !errors.Is(err, fs.ErrNotExist) || parent == existing {
			return err
		}
		existing = parent
	}
	if existing != root {
		rel, err := filepath.Rel(existing, root)
		if err != nil {
			return err
		}
		if err := createDirs(existing, rel); err != nil {
			return err
		}
	}
	return checkPrivateDir(root)
}

// createDirs creates the missing levels of rel below the directory parent one
// at a time and syncs each new level into its parent before the next. A new
// level whose parent cannot be synced is removed again.
func createDirs(parent, rel string) error {
	for name := range strings.SplitSeq(rel, string(filepath.Separator)) {
		path := filepath.Join(parent, name)
		if err := os.Mkdir(path, privateDirMode); err != nil {
			if !errors.Is(err, fs.ErrExist) {
				return err
			}
		} else if err := syncDir(parent); err != nil {
			syncErr := fmt.Errorf("syncing directory %s: %w", parent, err)
			if rmErr := os.Remove(path); rmErr != nil {
				return errors.Join(syncErr, fmt.Errorf("removing unsynced directory %s: %w", path, rmErr))
			}
			return syncErr
		}
		parent = path
	}
	return nil
}

// RootDir returns the absolute path of the cache root directory.
func (f *Filesystem) RootDir() string {
	return f.root
}

// safePath validates and returns the absolute path for bucket/key.
// Returns ErrInvalidPath if the result escapes the cache root.
func (f *Filesystem) safePath(parts ...string) (string, error) {
	joined := filepath.Join(append([]string{f.root}, parts...)...)
	abs, err := filepath.Abs(joined)
	if err != nil {
		return "", ErrInvalidPath
	}
	// Ensure the resolved path is under root (with trailing separator to prevent prefix-matching attacks).
	rootPrefix := f.root + string(filepath.Separator)
	if !strings.HasPrefix(abs, rootPrefix) {
		return "", ErrInvalidPath
	}
	if len(parts) > 0 {
		namespace := filepath.Clean(parts[0])
		if namespace != parts[0] ||
			namespace == "." ||
			namespace == ".." ||
			filepath.IsAbs(namespace) ||
			strings.ContainsAny(namespace, `/\`) {
			return "", ErrInvalidPath
		}
		base, err := filepath.Abs(filepath.Join(f.root, namespace))
		if err != nil {
			return "", ErrInvalidPath
		}
		basePrefix := base + string(filepath.Separator)
		if abs != base && !strings.HasPrefix(abs, basePrefix) {
			return "", ErrInvalidPath
		}
	}
	return abs, nil
}

var syncDir = fsyncDir

// syncCommittedEntry syncs the renamed entry's directory. On failure it keeps
// replacements and removes new entries. The boolean reports whether destPath
// still holds the staged bytes.
func syncCommittedEntry(destDir, destPath string, existed bool) (bool, error) {
	syncErr := syncDir(destDir)
	if syncErr == nil {
		return true, nil
	}
	err := fmt.Errorf("syncing cache directory: %w", syncErr)
	if existed {
		return true, err
	}
	if rmErr := os.Remove(destPath); rmErr != nil {
		return true, errors.Join(err, fmt.Errorf("removing unsynced cache entry: %w", rmErr))
	}
	return false, err
}

// fsyncDir fsyncs a directory to ensure rename/unlink durability.
func fsyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

func (f *Filesystem) Put(ctx context.Context, bucket, key string, r io.Reader, size int64) (*ObjectInfo, error) {
	staged, err := f.PutStaged(ctx, bucket, key, r, size)
	if err != nil {
		return nil, err
	}
	if err := staged.Commit(); err != nil {
		_ = staged.Rollback()
		return nil, err
	}
	return staged.Info, nil
}

// stagedDestination resolves the final path for a staged commit and makes sure
// its directory exists, so a staged file can be named after its content once the
// checksum is known.
func (f *Filesystem) stagedDestination(bucket, key string) (string, string, error) {
	dst, err := f.safePath(bucket, key)
	if err != nil {
		return "", "", err
	}
	dir := filepath.Dir(dst)
	if err := f.ensureDir(dir); err != nil {
		return "", "", fmt.Errorf("mkdir %s: %w", dir, err)
	}
	return dst, dir, nil
}

func (f *Filesystem) PutStaged(ctx context.Context, bucket, key string, r io.Reader, size int64) (*StagedObject, error) {
	return f.putStaged(ctx, bucket, key, r, size, false)
}

func (f *Filesystem) putStaged(ctx context.Context, bucket, key string, r io.Reader, size int64, replacePart bool) (*StagedObject, error) {
	dst, err := f.safePath(bucket, key)
	if err != nil {
		return nil, err
	}
	dir := filepath.Dir(dst)
	if err := f.ensureDir(dir); err != nil {
		return nil, fmt.Errorf("mkdir %s: %w", dir, err)
	}

	res, err := f.reserve(size)
	if err != nil {
		return nil, err
	}

	// Use os.CreateTemp for unique temp files.
	file, err := os.CreateTemp(dir, ".synaps3-*.tmp")
	if err != nil {
		res.release()
		return nil, fmt.Errorf("creating temp file: %w", err)
	}
	tmpPath := file.Name()
	defer func() {
		if file != nil {
			_ = file.Close()
			_ = os.Remove(tmpPath)
			res.release()
		}
	}()

	md5Hash := md5.New()
	sha256Hash := sha256.New()
	w := &sizeLimitWriter{w: io.MultiWriter(file, md5Hash, sha256Hash), remaining: size}

	n, err := io.Copy(w, r)
	if err != nil {
		return nil, fmt.Errorf("writing cache file: %w", err)
	}

	// fsync to guarantee durability before returning.
	if err := file.Sync(); err != nil {
		return nil, fmt.Errorf("fsync cache file: %w", err)
	}
	if err := file.Close(); err != nil {
		return nil, fmt.Errorf("closing cache file: %w", err)
	}
	file = nil // prevent defer cleanup

	info := &ObjectInfo{
		Path:     dst,
		Size:     n,
		ETag:     hex.EncodeToString(md5Hash.Sum(nil)),
		Checksum: hex.EncodeToString(sha256Hash.Sum(nil)),
	}

	var stateMu sync.Mutex
	committed := false
	commitAs := func(destBucket, destKey string) error {
		stateMu.Lock()
		defer stateMu.Unlock()

		if committed {
			return nil
		}

		destPath, destDir, err := f.stagedDestination(destBucket, destKey)
		if err != nil {
			return err
		}

		// Acquire shard lock for atomic rename and accounting.
		mu := f.shardFor(destBucket, destKey)
		mu.Lock()
		defer mu.Unlock()

		// Determine old file size for accounting.
		var oldSize int64
		stat, statErr := os.Stat(destPath)
		existed := statErr == nil
		if existed {
			oldSize = stat.Size()
		}
		if replacePart && statErr != nil && !os.IsNotExist(statErr) {
			return fmt.Errorf("checking existing part: %w", statErr)
		}
		backupPath := ""
		if replacePart && existed {
			// Part numbers are mutable; keep the old inode until publication is durable.
			backupPath = tmpPath + ".previous"
			if err := os.Link(destPath, backupPath); err != nil {
				return fmt.Errorf("preserving existing part: %w", err)
			}
		}

		if err := os.Rename(tmpPath, destPath); err != nil {
			renameErr := fmt.Errorf("renaming temp to final: %w", err)
			if backupPath != "" {
				if removeErr := os.Remove(backupPath); removeErr != nil {
					f.capacityMu.Lock()
					f.usedBytes.Add(oldSize)
					f.capacityMu.Unlock()
					renameErr = errors.Join(renameErr, fmt.Errorf("removing preserved part: %w", removeErr))
				}
			}
			return renameErr
		}
		kept, syncErr := syncCommittedEntry(destDir, destPath, existed)
		if !kept {
			return syncErr
		}
		if backupPath != "" {
			if syncErr == nil {
				if err := os.Remove(backupPath); err != nil {
					syncErr = fmt.Errorf("removing preserved part: %w", err)
				}
			}
			if syncErr != nil {
				if err := os.Rename(backupPath, destPath); err != nil {
					// Both directory entries remain charged until upload cleanup removes them.
					res.settle(n)
					committed = true
					info.Path = destPath
					return errors.Join(syncErr, fmt.Errorf("restoring existing part: %w", err))
				}
				if err := syncDir(destDir); err != nil {
					syncErr = errors.Join(syncErr, fmt.Errorf("syncing restored part: %w", err))
				}
				return syncErr
			}
		}

		res.settle(n - oldSize)
		committed = true
		info.Path = destPath
		if syncErr != nil {
			return syncErr
		}
		slog.Debug("cached object", "bucket", destBucket, "key", destKey, "size", n)
		return nil
	}
	return &StagedObject{
		Info:     info,
		commit:   func() error { return commitAs(bucket, key) },
		commitAs: commitAs,
		rollback: func() error {
			stateMu.Lock()
			defer stateMu.Unlock()

			if committed {
				return nil
			}
			res.release()
			err := os.Remove(tmpPath)
			if err != nil && !os.IsNotExist(err) {
				return err
			}
			return nil
		},
		open: openStaged(&stateMu, &committed, tmpPath),
	}, nil
}

// openStaged reads a staged file under the lock that guards its commit and
// rollback, so a reader never opens a path that is being renamed or removed.
func openStaged(stateMu *sync.Mutex, committed *bool, tmpPath string) func() (io.ReadCloser, error) {
	return func() (io.ReadCloser, error) {
		stateMu.Lock()
		defer stateMu.Unlock()

		if *committed {
			return nil, errors.New("cache: staged object is already committed")
		}
		return os.Open(tmpPath)
	}
}

func (f *Filesystem) Get(_ context.Context, bucket, key string) (io.ReadCloser, *ObjectInfo, error) {
	p, err := f.safePath(bucket, key)
	if err != nil {
		return nil, nil, err
	}
	file, err := os.Open(p)
	if err != nil {
		return nil, nil, err
	}

	stat, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, nil, err
	}

	info := &ObjectInfo{
		Path: p,
		Size: stat.Size(),
	}
	return file, info, nil
}

func (f *Filesystem) Delete(_ context.Context, bucket, key string) error {
	p, err := f.safePath(bucket, key)
	if err != nil {
		return err
	}

	// Serialize with Put to prevent usedBytes drift.
	mu := f.shardFor(bucket, key)
	mu.Lock()
	defer mu.Unlock()

	stat, err := os.Stat(p)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	if err := os.Remove(p); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	f.usedBytes.Add(-stat.Size())

	// Fsync parent directory to ensure the unlink is durable.
	if dir := filepath.Dir(p); dir != "" {
		if syncErr := syncDir(dir); syncErr != nil {
			slog.Warn("fsync parent dir after delete failed", "dir", dir, "error", syncErr)
		}
	}

	return nil
}

func (f *Filesystem) Exists(_ context.Context, bucket, key string) bool {
	p, err := f.safePath(bucket, key)
	if err != nil {
		return false
	}
	_, err = os.Stat(p)
	return err == nil
}

func (f *Filesystem) UsedBytes() int64 {
	return f.usedBytes.Load()
}

func (f *Filesystem) CapacitySnapshot() CapacitySnapshot {
	f.capacityMu.Lock()
	defer f.capacityMu.Unlock()
	return CapacitySnapshot{UsedBytes: f.usedBytes.Load(), ReservedBytes: f.reservedBytes, MaxBytes: f.maxBytes}
}

func (f *Filesystem) ConsumeRefusedWriteBytes() int64 {
	f.capacityMu.Lock()
	defer f.capacityMu.Unlock()
	size := f.refusedBytes
	f.refusedBytes = 0
	return size
}

func (f *Filesystem) CreateBucketDir(_ context.Context, bucket string) error {
	p, err := f.safePath(bucket)
	if err != nil {
		return err
	}
	return f.ensureDir(p)
}

func (f *Filesystem) DeleteBucketDir(_ context.Context, bucket string) error {
	p, err := f.safePath(bucket)
	if err != nil {
		return err
	}

	// Lock all shards to prevent concurrent Put/Delete from causing usedBytes drift.
	// Bucket deletion is rare, so the brief global lock is acceptable.
	for i := range f.keyShards {
		f.keyShards[i].Lock()
	}
	defer func() {
		for i := range f.keyShards {
			f.keyShards[i].Unlock()
		}
	}()

	// Walk to compute total size of files being removed for accounting.
	// Skip temp files — they were never counted in usedBytes.
	var totalSize int64
	_ = filepath.WalkDir(p, func(_ string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() {
			return nil
		}
		if strings.HasPrefix(d.Name(), ".synaps3-") && strings.HasSuffix(d.Name(), ".tmp") {
			return nil
		}
		if info, infoErr := d.Info(); infoErr == nil {
			totalSize += info.Size()
		}
		return nil
	})

	if err := os.RemoveAll(p); err != nil {
		return err
	}

	if totalSize > 0 {
		f.usedBytes.Add(-totalSize)
	}
	return nil
}

// multipartDir returns the path to .multipart/<uploadID>.
func (f *Filesystem) multipartDir(uploadID string) (string, error) {
	return f.safePath(".multipart", uploadID)
}

// partPath returns the path to .multipart/<uploadID>/<partNumber>.
func (f *Filesystem) partPath(uploadID string, partNumber int) (string, error) {
	return f.safePath(".multipart", uploadID, fmt.Sprintf("%d", partNumber))
}

func (f *Filesystem) PutPartStaged(ctx context.Context, uploadID string, partNumber int, r io.Reader, size int64) (*StagedObject, error) {
	return f.putStaged(ctx, ".multipart", filepath.Join(uploadID, fmt.Sprintf("%d", partNumber)), r, size, true)
}

// partsReader reads part files one after another and records the MD5 of each
// part it has read to its end.
type partsReader struct {
	paths   []string
	numbers []int
	etags   []string
	file    *os.File
	md5     hash.Hash
}

func (p *partsReader) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	for {
		index := len(p.etags)
		if p.file == nil {
			if index == len(p.paths) {
				return 0, io.EOF
			}
			file, err := os.Open(p.paths[index])
			if err != nil {
				return 0, fmt.Errorf("opening part %d: %w", p.numbers[index], err)
			}
			p.file, p.md5 = file, md5.New()
		}
		n, err := p.file.Read(b)
		p.md5.Write(b[:n])
		if err != nil && err != io.EOF {
			return n, fmt.Errorf("reading part %d: %w", p.numbers[index], err)
		}
		if err == io.EOF {
			_ = p.file.Close()
			p.file = nil
			p.etags = append(p.etags, hex.EncodeToString(p.md5.Sum(nil)))
		}
		if n > 0 {
			return n, nil
		}
	}
}

func (p *partsReader) Close() {
	if p.file != nil {
		_ = p.file.Close()
		p.file = nil
	}
}

func (f *Filesystem) AssemblePartsStaged(_ context.Context, bucket, key, uploadID string, partNumbers []int, form StoredForm) (*StagedObject, []string, error) {
	dst, err := f.safePath(bucket, key)
	if err != nil {
		return nil, nil, err
	}
	dir := filepath.Dir(dst)
	if err := f.ensureDir(dir); err != nil {
		return nil, nil, fmt.Errorf("mkdir %s: %w", dir, err)
	}

	partFiles := make([]string, len(partNumbers))
	var expectedSize int64
	for i, pn := range partNumbers {
		partFile, pErr := f.partPath(uploadID, pn)
		if pErr != nil {
			return nil, nil, fmt.Errorf("part path %d: %w", pn, pErr)
		}
		stat, statErr := os.Stat(partFile)
		if statErr != nil {
			return nil, nil, fmt.Errorf("opening part %d: %w", pn, statErr)
		}
		partFiles[i] = partFile
		expectedSize += stat.Size()
	}

	parts := &partsReader{paths: partFiles, numbers: partNumbers}
	defer parts.Close()
	var source io.Reader = parts
	stagedSize := expectedSize
	if form != nil {
		stored, maxStored, err := form(parts, expectedSize)
		if err != nil {
			return nil, nil, err
		}
		defer func() { _ = stored.Close() }()
		source, stagedSize = stored, maxStored
	}

	res, err := f.reserve(stagedSize)
	if err != nil {
		return nil, nil, err
	}

	file, err := os.CreateTemp(dir, ".synaps3-*.tmp")
	if err != nil {
		res.release()
		return nil, nil, fmt.Errorf("creating temp file: %w", err)
	}
	tmpPath := file.Name()
	defer func() {
		if file != nil {
			_ = file.Close()
			_ = os.Remove(tmpPath)
			res.release()
		}
	}()

	sha256Hash := sha256.New()
	w := &sizeLimitWriter{w: io.MultiWriter(file, sha256Hash), remaining: stagedSize}

	totalSize, err := io.Copy(w, source)
	if err != nil {
		return nil, nil, err
	}
	partETags := parts.etags

	if err := file.Sync(); err != nil {
		return nil, nil, fmt.Errorf("fsync assembled file: %w", err)
	}
	if err := file.Close(); err != nil {
		return nil, nil, fmt.Errorf("closing assembled file: %w", err)
	}
	file = nil

	info := &ObjectInfo{
		Path:     dst,
		Size:     totalSize,
		Checksum: hex.EncodeToString(sha256Hash.Sum(nil)),
	}

	var stateMu sync.Mutex
	committed := false
	commitAs := func(destBucket, destKey string) error {
		stateMu.Lock()
		defer stateMu.Unlock()

		if committed {
			return nil
		}

		destPath, destDir, err := f.stagedDestination(destBucket, destKey)
		if err != nil {
			return err
		}

		mu := f.shardFor(destBucket, destKey)
		mu.Lock()
		defer mu.Unlock()

		var oldSize int64
		stat, statErr := os.Stat(destPath)
		existed := statErr == nil
		if existed {
			oldSize = stat.Size()
		}

		if err := os.Rename(tmpPath, destPath); err != nil {
			return fmt.Errorf("renaming assembled to final: %w", err)
		}
		kept, syncErr := syncCommittedEntry(destDir, destPath, existed)
		if !kept {
			return syncErr
		}

		res.settle(totalSize - oldSize)
		committed = true
		info.Path = destPath
		return syncErr
	}
	return &StagedObject{
		Info:     info,
		commit:   func() error { return commitAs(bucket, key) },
		commitAs: commitAs,
		rollback: func() error {
			stateMu.Lock()
			defer stateMu.Unlock()

			if committed {
				return nil
			}
			res.release()
			if err := os.Remove(tmpPath); err != nil && !os.IsNotExist(err) {
				return err
			}
			return nil
		},
		open: openStaged(&stateMu, &committed, tmpPath),
	}, partETags, nil
}

func (f *Filesystem) DeleteUpload(ctx context.Context, uploadID string) error {
	mpDir, err := f.multipartDir(uploadID)
	if err != nil {
		return err
	}
	var dirs []string
	err = filepath.WalkDir(mpDir, func(path string, d fs.DirEntry, walkErr error) error {
		if os.IsNotExist(walkErr) {
			return nil
		}
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.IsDir() {
			dirs = append(dirs, path)
			return nil
		}
		info, err := d.Info()
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		f.capacityMu.Lock()
		defer f.capacityMu.Unlock()
		if err := os.Remove(path); err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if !strings.HasPrefix(d.Name(), ".synaps3-") || !strings.HasSuffix(d.Name(), ".tmp") {
			f.usedBytes.Add(-info.Size())
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("removing upload files: %w", err)
	}
	for _, dir := range slices.Backward(dirs) {
		if err := os.Remove(dir); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("removing upload directory: %w", err)
		}
	}
	return nil
}
