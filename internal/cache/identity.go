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
var ErrInvalidIdentity = errors.New("the cache directory's identity file is damaged; replace it with a copy from the original directory or a cache archive, or take over the cache if it is lost")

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
	id, err := readIdentity(filepath.Join(dir, identityFileName))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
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

// WriteIdentity durably replaces the identity file of the cache directory
// rooted at dir, creating the root when it is missing.
func WriteIdentity(dir, id string) error {
	if !validIdentity(id) {
		return fmt.Errorf("invalid cache identifier %q", id)
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	_, statErr := os.Stat(root)
	if err := ensurePrivateDir(root); err != nil {
		return err
	}
	if errors.Is(statErr, fs.ErrNotExist) {
		if err := syncDir(filepath.Dir(root)); err != nil {
			return fmt.Errorf("syncing the parent of %s: %w", root, err)
		}
	}
	file, err := os.CreateTemp(root, ".synaps3-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := file.Name()
	committed := false
	defer func() {
		if !committed {
			_ = file.Close()
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := file.WriteString(id + "\n"); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, filepath.Join(root, identityFileName)); err != nil {
		return err
	}
	committed = true
	if err := syncDir(root); err != nil {
		return fmt.Errorf("syncing %s: %w", root, err)
	}
	return nil
}

func isTempName(name string) bool {
	return strings.HasPrefix(name, ".synaps3-") && strings.HasSuffix(name, ".tmp")
}
