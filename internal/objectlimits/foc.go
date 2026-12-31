package objectlimits

import (
	"errors"
	"fmt"
	"io"

	"github.com/strahe/synapse-go/chain"
)

const (
	// MinFOCUploadSize is the smallest object SynapS3 sends to Filecoin.
	MinFOCUploadSize = chain.MinUploadSize
	// MaxFOCUploadSize is the raw payload of a 1 GiB padded piece. It is the
	// stable object size limit, independent of the larger SDK upload maximum.
	MaxFOCUploadSize = int64(chain.GiB * 127 / 128)
	// MaxEncryptedObjectSize is the object size limit of an encrypted bucket.
	// The difference holds the envelope and the tag of every chunk.
	MaxEncryptedObjectSize = MaxFOCUploadSize - 1<<20
)

// MaxObjectSize returns the object size limit of a bucket.
func MaxObjectSize(encrypted bool) int64 {
	if encrypted {
		return MaxEncryptedObjectSize
	}
	return MaxFOCUploadSize
}

var (
	ErrTooSmall = errors.New("object size below the SynapS3 upload threshold")
	ErrTooLarge = errors.New("object size above the maximum")
)

// SizeError reports an object size outside the limits. Limit is the largest
// size allowed when Err is ErrTooLarge.
type SizeError struct {
	Size  int64
	Limit int64
	Err   error
}

func TooLarge(size, limit int64) *SizeError {
	return &SizeError{Size: size, Limit: limit, Err: ErrTooLarge}
}

func (e *SizeError) Error() string {
	switch {
	case errors.Is(e.Err, ErrTooSmall):
		return fmt.Sprintf("object size %d is below the SynapS3 upload threshold of %d bytes", e.Size, MinFOCUploadSize)
	case errors.Is(e.Err, ErrTooLarge):
		return fmt.Sprintf("object size %d exceeds the maximum of %d bytes", e.Size, e.Limit)
	default:
		return "object size is outside the upload limits"
	}
}

func (e *SizeError) Unwrap() error {
	return e.Err
}

func ValidateFOCUploadSize(size, limit int64) error {
	switch {
	case size < MinFOCUploadSize:
		return &SizeError{Size: size, Err: ErrTooSmall}
	case size > limit:
		return TooLarge(size, limit)
	default:
		return nil
	}
}

// LimitFOCUploadReader fails with a SizeError once r yields more than limit
// bytes.
func LimitFOCUploadReader(r io.Reader, limit int64) io.Reader {
	return &maxReader{r: r, limit: limit, remaining: limit}
}

type maxReader struct {
	r         io.Reader
	limit     int64
	remaining int64
}

func (r *maxReader) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		var probe [1]byte
		n, err := r.r.Read(probe[:])
		if n > 0 {
			return 0, TooLarge(r.limit+1, r.limit)
		}
		return 0, err
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.r.Read(p)
	r.remaining -= int64(n)
	return n, err
}
