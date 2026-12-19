package backend

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/versity/versitygw/s3err"
)

type unexpectedContentWrite struct {
	repository.StorageContentRepository
	t *testing.T
}

func (r unexpectedContentWrite) EnsureContent(context.Context, repository.EnsureContentInput) (*model.StorageContent, error) {
	r.t.Fatal("mismatched encryption reached the repository")
	return nil, nil
}

func TestEnsureContentForBytesRejectsMismatchedEncryption(t *testing.T) {
	key, err := testutil.ObjectCrypt().NewBucketKey()
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name       string
		bucket     model.Bucket
		encryption *repository.ContentEncryption
	}{
		{name: "plaintext in encrypted bucket", bucket: model.Bucket{EncryptionGroupKeyID: &key.GroupKeyID, EncryptionCommitment: &key.Commitment}},
		{name: "ciphertext in plain bucket", encryption: &repository.ContentEncryption{PlaintextSize: 127, PlaintextChecksum: testutil.StorageChecksum("plain")}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			repos := &repository.Repositories{Contents: unexpectedContentWrite{t: t}}
			staged := &stagedWrite{
				file:       &cache.StagedObject{Info: &cache.ObjectInfo{Size: 400, Checksum: testutil.StorageChecksum("stored")}},
				encryption: tt.encryption,
			}
			if _, err := new(SynapseBackend).ensureContentForBytes(t.Context(), repos, &tt.bucket, staged); err == nil {
				t.Fatal("accepted content with the wrong encryption for its bucket")
			}
		})
	}
}

func TestContentWriteErrorPreservesS3Errors(t *testing.T) {
	for _, want := range []s3err.S3Error{
		s3err.GetAPIError(s3err.ErrIncompleteBody),
		s3err.GetInvalidArgumentErr(s3err.InvalidArgPartNumber, "0"),
	} {
		t.Run(want.BaseError().Code, func(t *testing.T) {
			got := contentWriteError(fmt.Errorf("staging object: %w", fmt.Errorf("reading body: %w", want)))
			if got != want {
				t.Fatalf("contentWriteError = %T %v, want original %T %v", got, got, want, want)
			}
		})
	}
}

func TestContentWriteErrorKeepsStorageMappings(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
		want s3err.ErrorCode
	}{
		{name: "cleanup", err: repository.ErrContentCleanupInProgress, want: s3err.ErrSlowDown},
		{name: "cache full", err: cache.ErrCacheFull, want: s3err.ErrSlowDown},
		{name: "size exceeded", err: cache.ErrSizeExceeded, want: s3err.ErrContentLengthMismatch},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := errors.Join(s3err.GetAPIError(s3err.ErrIncompleteBody), fmt.Errorf("cache write: %w", tt.err))
			got, ok := contentWriteError(err).(s3err.S3Error)
			want := s3err.GetAPIError(tt.want)
			if !ok || got.BaseError().Code != want.Code || got.StatusCode() != want.StatusCode() {
				t.Fatalf("contentWriteError = %v, want %s (%d)", got, want.Code, want.StatusCode())
			}
		})
	}
	for _, err := range []error{
		errors.New("disk write failed"),
		fmt.Errorf("reading copy source: %w", io.ErrUnexpectedEOF),
	} {
		if got := contentWriteError(err); got != err {
			t.Fatalf("contentWriteError = %v, want original error %v", got, err)
		}
	}
}
