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

// splitSmallBody returns the whole object only on a clean EOF below the
// inline limit. Otherwise it returns a read error or a reader that replays
// body from its first byte.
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
