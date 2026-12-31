package backend_test

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/versity/versitygw/s3err"
	"github.com/versity/versitygw/s3response"
)

func TestPutObjectBadChecksumPreservesCurrentVersionAndCapacity(t *testing.T) {
	tb := newTestBackend(t)
	ctx := t.Context()
	bucket := seedActiveBucket(t, tb, "bad-object-checksum")
	first := putValidTestObjectOutput(t, tb, bucket.Name, "object", "original object")
	baseline := tb.cache.CapacitySnapshot()
	body := "replacement object"
	wrong := sha256.Sum256([]byte("different bytes"))
	_, err := tb.backend.PutObject(ctx, s3response.PutObjectInput{
		Bucket: &bucket.Name, Key: aws.String("object"), Body: strings.NewReader(body),
		ContentLength: aws.Int64(int64(len(body))), ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(wrong[:])),
	})
	requireAPIErrorCode(t, err, s3err.GetAPIError(s3err.ErrBadDigest))
	current, err := tb.repos.Objects.GetCurrentVersionByBucketAndKey(ctx, bucket.ID, "object")
	if err != nil || current == nil || current.VersionID != first.VersionID {
		t.Fatalf("current version after BadDigest = %#v, %v; want %s", current, err, first.VersionID)
	}
	if got := tb.cache.CapacitySnapshot(); got != baseline {
		t.Fatalf("capacity after BadDigest = %#v, want %#v", got, baseline)
	}
}

func TestUploadPartReadFailureLeavesNoPartOrCapacityReservation(t *testing.T) {
	tb := newTestBackend(t)
	ctx := t.Context()
	bucket := seedActiveBucket(t, tb, "bad-part-checksum")
	upload, err := tb.backend.CreateMultipartUpload(ctx, s3response.CreateMultipartUploadInput{
		Bucket: &bucket.Name, Key: aws.String("object"),
	})
	if err != nil {
		t.Fatal(err)
	}
	baseline := tb.cache.CapacitySnapshot()
	wrong := make([]byte, 4)
	binary.BigEndian.PutUint32(wrong, crc32.ChecksumIEEE([]byte("different bytes")))
	input := &s3.UploadPartInput{
		Bucket: &bucket.Name, Key: aws.String("object"), UploadId: &upload.UploadId, PartNumber: aws.Int32(1),
		ContentLength: aws.Int64(0), Body: iotest.ErrReader(io.ErrUnexpectedEOF),
	}
	if _, err := tb.backend.UploadPart(ctx, input); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("UploadPart error = %v, want unexpected EOF", err)
	}
	input.ChecksumCRC32 = aws.String(base64.StdEncoding.EncodeToString(wrong))
	for _, body := range []string{"", "part"} {
		input.ContentLength = aws.Int64(int64(len(body)))
		input.Body = strings.NewReader(body)
		_, err = tb.backend.UploadPart(ctx, input)
		requireAPIErrorCode(t, err, s3err.GetAPIError(s3err.ErrBadDigest))
	}
	parts, err := tb.repos.Multiparts.GetParts(ctx, upload.UploadId, 0, 10)
	if err != nil || len(parts) != 0 {
		t.Fatalf("parts after read failure = %#v, %v; want none", parts, err)
	}
	if got := tb.cache.CapacitySnapshot(); got != baseline {
		t.Fatalf("capacity after read failure = %#v, want %#v", got, baseline)
	}
	entries, err := os.ReadDir(filepath.Join(tb.cache.(*cache.Filesystem).RootDir(), ".multipart", upload.UploadId))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("read failure left %d multipart files", len(entries))
	}
}
