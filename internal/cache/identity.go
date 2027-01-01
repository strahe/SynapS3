package cache

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
)

const identityFileName = ".synaps3-cache-id"

// ErrInvalidIdentity reports an identity file that is not a regular file
// holding one canonical identifier.
var ErrInvalidIdentity = errors.New("the cache directory's identity file is damaged; replace it with a copy from the original directory or a cache archive")

// BoundDirectory is the absolute cache path and identity confirmed by the database.
type BoundDirectory struct {
	Root string
	ID   string
}

func (d BoundDirectory) Open(maxBytes int64) (*Filesystem, error) {
	if !validIdentity(d.ID) {
		return nil, ErrInvalidIdentity
	}
	return openFilesystem(d.Root, d.ID, maxBytes)
}

func checkedIdentity(root, expected string) (string, error) {
	id, err := readIdentity(filepath.Join(root, identityFileName))
	if expected == "" && errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("checking the cache directory identity: %w", err)
	}
	if expected != "" && id != expected {
		return "", errors.New("the cache directory identity has changed")
	}
	return id, nil
}

func (f *Filesystem) VerifyIdentity() error {
	_, err := checkedIdentity(f.root, f.cacheID)
	return err
}

// DirState describes a cache directory without changing it. ID is empty when
// the directory has no identity file. HasContent reports any entry other than
// directories, temp files and the identity file.
type DirState struct {
	ID         string
	HasContent bool
}

// InspectDir reads the cache directory rooted at dir. A missing root is the
// zero state.
func InspectDir(dir string) (DirState, error) {
	if _, err := os.Stat(dir); errors.Is(err, fs.ErrNotExist) {
		return DirState{}, nil
	} else if err != nil {
		return DirState{}, err
	}
	id, err := checkedIdentity(dir, "")
	if err != nil {
		return DirState{}, err
	}
	hasContent, err := dirHasContent(dir, true)
	if err != nil {
		return DirState{}, err
	}
	return DirState{ID: id, HasContent: hasContent}, nil
}

func readIdentity(path string) (string, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", ErrInvalidIdentity
	}
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(io.LimitReader(file, 64))
	if err != nil {
		return "", err
	}
	id := strings.TrimSuffix(string(data), "\n")
	if !validIdentity(id) {
		return "", ErrInvalidIdentity
	}
	return id, nil
}

func validIdentity(id string) bool {
	parsed, err := uuid.Parse(id)
	return err == nil && parsed.String() == id
}

// dirHasContent reads dir in batches and stops at the first content entry.
func dirHasContent(dir string, root bool) (bool, error) {
	d, err := os.Open(dir)
	if err != nil {
		return false, err
	}
	defer func() { _ = d.Close() }()
	for {
		entries, readErr := d.ReadDir(startupWalkBatch)
		for _, entry := range entries {
			name := entry.Name()
			switch {
			case entry.IsDir():
				found, err := dirHasContent(filepath.Join(dir, name), false)
				if found || err != nil {
					return found, err
				}
			case isTempName(name) || (root && name == identityFileName):
			default:
				return true, nil
			}
		}
		if errors.Is(readErr, io.EOF) {
			return false, nil
		}
		if readErr != nil {
			return false, readErr
		}
	}
}

// WriteIdentity creates a durable identity file without replacing an existing one.
func WriteIdentity(dir, id string) error {
	prepared, err := PrepareIdentity(dir, id)
	if err != nil {
		return err
	}
	defer prepared.Discard()
	return prepared.Publish()
}

// PreparedIdentity is a synced temporary file awaiting publication.
type PreparedIdentity struct {
	tmpPath string
}

// PrepareIdentity stages id without replacing the current identity file.
// Callers should defer Discard and publish after committing the new binding.
func PrepareIdentity(dir, id string) (*PreparedIdentity, error) {
	if !validIdentity(id) {
		return nil, fmt.Errorf("invalid cache identifier %q", id)
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err := ensureRootDir(root); err != nil {
		return nil, err
	}
	file, err := os.CreateTemp(root, ".synaps3-*.tmp")
	if err != nil {
		return nil, err
	}
	prepared := &PreparedIdentity{tmpPath: file.Name()}
	_, err = file.WriteString(id + "\n")
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = SyncIdentityDir(root)
	}
	if err != nil {
		prepared.Discard()
		return nil, err
	}
	return prepared, nil
}

// CheckReplacement rechecks the empty directory and tests publication on the
// prepared volume before the database invalidates the old cache.
func (p *PreparedIdentity) CheckReplacement() error {
	dir, err := InspectDir(filepath.Dir(p.tmpPath))
	if err != nil {
		return err
	}
	if dir.ID != "" || dir.HasContent {
		return errors.New("the cache directory changed during startup. Check the cache mount and restart SynapS3")
	}
	probe := p.tmpPath + ".link.tmp"
	if err := os.Link(p.tmpPath, probe); err != nil {
		return err
	}
	return os.Remove(probe)
}

// Publish atomically creates the identity file. A failed directory sync
// leaves the new identity visible for recovery.
func (p *PreparedIdentity) Publish() error {
	root := filepath.Dir(p.tmpPath)
	if err := os.Link(p.tmpPath, filepath.Join(root, identityFileName)); err != nil {
		return err
	}
	p.Discard()
	return SyncIdentityDir(root)
}

// Discard removes the temporary file if it has not been published.
func (p *PreparedIdentity) Discard() {
	if p.tmpPath != "" {
		_ = os.Remove(p.tmpPath)
		p.tmpPath = ""
	}
}

// SyncIdentityDir makes an already visible identity file durable before
// confirming a pending binding.
func SyncIdentityDir(dir string) error {
	if err := syncDir(dir); err != nil {
		return fmt.Errorf("syncing %s: %w", dir, err)
	}
	return nil
}

func isTempName(name string) bool {
	return strings.HasPrefix(name, ".synaps3-") && strings.HasSuffix(name, ".tmp")
}
