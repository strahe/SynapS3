package backend

import (
	"bytes"
	"crypto/md5"
	"encoding/hex"
	"io"

	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/objectlimits"
)

// splitSmallBody reads body far enough to tell whether it holds an object too
// small for Filecoin. It returns the whole object when it does, and otherwise a
// nil small and a reader that replays body from its first byte. Only a clean
// end of body ends a small object: a read error, including a truncated body, is
// returned.
func splitSmallBody(body io.Reader) (small []byte, rest io.Reader, err error) {
	head, err := io.ReadAll(io.LimitReader(body, objectlimits.MinFOCUploadSize))
	if err != nil {
		return nil, nil, err
	}
	if int64(len(head)) < objectlimits.MinFOCUploadSize {
		return head, nil, nil
	}
	return nil, io.MultiReader(bytes.NewReader(head), body), nil
}

// readStaged returns the bytes of a staged object too small for Filecoin.
func readStaged(staged *cache.StagedObject) ([]byte, error) {
	file, err := staged.Open()
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	return io.ReadAll(io.LimitReader(file, objectlimits.MinFOCUploadSize))
}

// holdInDatabase makes version keep data in its own row, with the ETag of a
// single-part upload.
func holdInDatabase(version *model.ObjectVersion, data []byte) {
	sum := md5.Sum(data)
	version.ContentID = nil
	version.InlineData = data
	version.Size = int64(len(data))
	version.ETag = hex.EncodeToString(sum[:])
}
