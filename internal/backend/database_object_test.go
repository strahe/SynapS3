package backend_test

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/objectlimits"
	"github.com/versity/versitygw/s3err"
	"github.com/versity/versitygw/s3response"
)

func putSmallObject(t *testing.T, tb *testBackend, bucket, key string, data []byte) s3response.PutObjectOutput {
	t.Helper()
	out, err := tb.backend.PutObject(t.Context(), s3response.PutObjectInput{
		Bucket: &bucket, Key: &key, Body: bytes.NewReader(data), ContentLength: aws.Int64(int64(len(data))),
	})
	if err != nil {
		t.Fatalf("PutObject(%s/%s): %v", bucket, key, err)
	}
	return out
}

func readObject(t *testing.T, tb *testBackend, input *s3.GetObjectInput) ([]byte, *s3.GetObjectOutput) {
	t.Helper()
	out, err := tb.backend.GetObject(t.Context(), input)
	if err != nil {
		t.Fatalf("GetObject(%s/%s): %v", aws.ToString(input.Bucket), aws.ToString(input.Key), err)
	}
	defer func() { _ = out.Body.Close() }()
	data, err := io.ReadAll(out.Body)
	if err != nil {
		t.Fatalf("reading %s/%s: %v", aws.ToString(input.Bucket), aws.ToString(input.Key), err)
	}
	return data, out
}

func countTasks(t *testing.T, tb *testBackend) int {
	t.Helper()
	count, err := tb.db.NewSelect().Model((*model.Task)(nil)).Count(t.Context())
	if err != nil {
		t.Fatalf("counting tasks: %v", err)
	}
	return int(count)
}

func TestSmallObjectsAreHeldInTheDatabase(t *testing.T) {
	writers := map[string]func(t *testing.T, tb *testBackend, bucket string, data []byte){
		"PutObject": func(t *testing.T, tb *testBackend, bucket string, data []byte) {
			putSmallObject(t, tb, bucket, "object", data)
		},
		"PutObject without a declared length": func(t *testing.T, tb *testBackend, bucket string, data []byte) {
			if _, err := tb.backend.PutObject(t.Context(), s3response.PutObjectInput{
				Bucket: &bucket, Key: aws.String("object"), Body: bytes.NewReader(data),
			}); err != nil {
				t.Fatalf("PutObject: %v", err)
			}
		},
		"CopyObject": func(t *testing.T, tb *testBackend, bucket string, data []byte) {
			source := seedActiveBucket(t, tb, "small-copy-source")
			putSmallObject(t, tb, source.Name, "source", data)
			if _, err := tb.backend.CopyObject(t.Context(), s3response.CopyObjectInput{
				Bucket: &bucket, Key: aws.String("object"), CopySource: aws.String("/" + source.Name + "/source"),
			}); err != nil {
				t.Fatalf("CopyObject: %v", err)
			}
		},
		"CompleteMultipartUpload": func(t *testing.T, tb *testBackend, bucket string, data []byte) {
			ctx := t.Context()
			upload, err := tb.backend.CreateMultipartUpload(ctx, s3response.CreateMultipartUploadInput{Bucket: &bucket, Key: aws.String("object")})
			if err != nil {
				t.Fatalf("CreateMultipartUpload: %v", err)
			}
			part, err := tb.backend.UploadPart(ctx, &s3.UploadPartInput{
				Bucket: &bucket, Key: aws.String("object"), UploadId: &upload.UploadId, PartNumber: aws.Int32(1), Body: bytes.NewReader(data),
			})
			if err != nil {
				t.Fatalf("UploadPart: %v", err)
			}
			completed, _, err := tb.backend.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
				Bucket: &bucket, Key: aws.String("object"), UploadId: &upload.UploadId,
				MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{{PartNumber: aws.Int32(1), ETag: part.ETag}}},
			})
			if err != nil {
				t.Fatalf("CompleteMultipartUpload: %v", err)
			}
			head, err := tb.backend.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &bucket, Key: aws.String("object")})
			if err != nil {
				t.Fatalf("HeadObject: %v", err)
			}
			if stored, want := aws.ToString(head.ETag), aws.ToString(completed.ETag); stored != want || !strings.HasSuffix(want, `-1"`) {
				t.Fatalf("stored ETag = %s, want the multipart ETag %s", stored, want)
			}
		},
		"RestoreObjectVersion": func(t *testing.T, tb *testBackend, bucket string, data []byte) {
			source := putSmallObject(t, tb, bucket, "object", data)
			current := putSmallObject(t, tb, bucket, "object", bytes.Repeat([]byte("n"), max(len(data), 1)))
			if _, err := tb.backend.RestoreObjectVersion(t.Context(), bucket, "object", source.VersionID, current.VersionID); err != nil {
				t.Fatalf("RestoreObjectVersion: %v", err)
			}
		},
	}
	for name, write := range writers {
		for _, size := range []int{0, 1, int(objectlimits.MinFOCUploadSize) - 1} {
			t.Run(fmt.Sprintf("%s/%d bytes", name, size), func(t *testing.T) {
				tb := newTestBackend(t)
				bucket := seedActiveBucket(t, tb, "small-object-bucket")
				data := bytes.Repeat([]byte("s"), size)

				write(t, tb, bucket.Name, data)

				got, out := readObject(t, tb, &s3.GetObjectInput{Bucket: &bucket.Name, Key: aws.String("object")})
				if !bytes.Equal(got, data) || aws.ToInt64(out.ContentLength) != int64(size) {
					t.Fatalf("read back %d bytes with Content-Length %d, want the %d written", len(got), aws.ToInt64(out.ContentLength), size)
				}
				current, err := tb.repos.Objects.GetCurrentVersionByBucketAndKey(t.Context(), bucket.ID, "object")
				if err != nil || current == nil || !current.InDatabase() || current.State != model.ObjectStateDatabase {
					t.Fatalf("current version = %+v, err=%v; want it held in the database", current, err)
				}
				if contents, tasks, used := countContents(t, tb), countTasks(t, tb), tb.cache.UsedBytes(); contents != 0 || tasks != 0 || used != 0 {
					t.Fatalf("small write left contents=%d tasks=%d cache bytes=%d, want none", contents, tasks, used)
				}
			})
		}
	}
}

type fullCache struct {
	cache.Cache
}

func (fullCache) PutStaged(context.Context, string, string, io.Reader, int64) (*cache.StagedObject, error) {
	return nil, cache.ErrCacheFull
}

func TestSmallObjectWritesSucceedWhenTheCacheIsFull(t *testing.T) {
	tb := newTestBackendWithCache(t, fullCache{Cache: newTestCache(t, 1<<30)})
	ctx := t.Context()
	bucket := seedActiveBucket(t, tb, "small-full-cache-bucket")
	data := []byte("abc")

	source := putSmallObject(t, tb, bucket.Name, "declared", data)
	if _, err := tb.backend.PutObject(ctx, s3response.PutObjectInput{
		Bucket: &bucket.Name, Key: aws.String("undeclared"), Body: bytes.NewReader(data),
	}); err != nil {
		t.Fatalf("PutObject without a declared length: %v", err)
	}
	if _, err := tb.backend.CopyObject(ctx, s3response.CopyObjectInput{
		Bucket: &bucket.Name, Key: aws.String("copy"), CopySource: aws.String("/" + bucket.Name + "/declared"),
	}); err != nil {
		t.Fatalf("CopyObject: %v", err)
	}
	current := putSmallObject(t, tb, bucket.Name, "declared", []byte("abd"))
	if _, err := tb.backend.RestoreObjectVersion(ctx, bucket.Name, "declared", source.VersionID, current.VersionID); err != nil {
		t.Fatalf("RestoreObjectVersion: %v", err)
	}

	_, err := tb.backend.PutObject(ctx, s3response.PutObjectInput{
		Bucket: &bucket.Name, Key: aws.String("large"), Body: strings.NewReader(validTestObjectBody("large")),
	})
	requireAPIErrorCode(t, err, s3err.GetAPIError(s3err.ErrSlowDown))
}

func TestObjectAtFilecoinMinimumStaysOnTheContentPath(t *testing.T) {
	tb := newTestBackend(t)
	bucket := seedActiveBucket(t, tb, "minimum-object-bucket")
	data := bytes.Repeat([]byte("m"), int(objectlimits.MinFOCUploadSize))

	putSmallObject(t, tb, bucket.Name, "object", data)

	current, err := tb.repos.Objects.GetCurrentVersionByBucketAndKey(t.Context(), bucket.ID, "object")
	if err != nil || current == nil || current.InDatabase() || current.ContentID == nil {
		t.Fatalf("current version = %+v, err=%v; want it backed by content", current, err)
	}
	if got, _ := readObject(t, tb, &s3.GetObjectInput{Bucket: &bucket.Name, Key: aws.String("object")}); !bytes.Equal(got, data) {
		t.Fatalf("read back %d bytes, want the %d written", len(got), len(data))
	}
}

func TestSmallObjectMetadataMatchesItsBytes(t *testing.T) {
	tb := newTestBackend(t)
	ctx := t.Context()
	bucket := seedActiveBucket(t, tb, "small-metadata-bucket")
	data := []byte("small object")
	md5Sum, shaSum := md5.Sum(data), sha256.Sum256(data)
	wantETag := `"` + hex.EncodeToString(md5Sum[:]) + `"`

	put := putSmallObject(t, tb, bucket.Name, "object", data)
	if put.ETag != wantETag {
		t.Fatalf("PutObject ETag = %s, want %s", put.ETag, wantETag)
	}

	head, err := tb.backend.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &bucket.Name, Key: aws.String("object")})
	if err != nil {
		t.Fatalf("HeadObject: %v", err)
	}
	if aws.ToInt64(head.ContentLength) != int64(len(data)) || aws.ToString(head.ETag) != wantETag {
		t.Fatalf("HeadObject = length:%d etag:%s", aws.ToInt64(head.ContentLength), aws.ToString(head.ETag))
	}

	list, err := tb.backend.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: &bucket.Name})
	if err != nil || len(list.Contents) != 1 || aws.ToInt64(list.Contents[0].Size) != int64(len(data)) {
		t.Fatalf("ListObjectsV2 = %+v, err=%v; want one object of %d bytes", list.Contents, err, len(data))
	}

	ranged, out := readObject(t, tb, &s3.GetObjectInput{Bucket: &bucket.Name, Key: aws.String("object"), Range: aws.String("bytes=6-11")})
	if string(ranged) != "object" || aws.ToString(out.ContentRange) != "bytes 6-11/12" {
		t.Fatalf("range read = %q with Content-Range %q", ranged, aws.ToString(out.ContentRange))
	}

	attributes, err := tb.backend.GetObjectAttributes(ctx, &s3.GetObjectAttributesInput{
		Bucket: &bucket.Name, Key: aws.String("object"),
		ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesChecksum, types.ObjectAttributesObjectSize},
	})
	if err != nil {
		t.Fatalf("GetObjectAttributes: %v", err)
	}
	if attributes.Checksum == nil || aws.ToString(attributes.Checksum.ChecksumSHA256) != base64.StdEncoding.EncodeToString(shaSum[:]) ||
		aws.ToInt64(attributes.ObjectSize) != int64(len(data)) {
		t.Fatalf("GetObjectAttributes = checksum:%+v size:%d", attributes.Checksum, aws.ToInt64(attributes.ObjectSize))
	}
}

func TestSmallObjectVersionIsDeletedPermanently(t *testing.T) {
	tb := newTestBackend(t)
	ctx := t.Context()
	bucket := seedActiveBucket(t, tb, "small-delete-bucket")
	written := putSmallObject(t, tb, bucket.Name, "object", []byte("abc"))

	if _, err := tb.backend.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: &bucket.Name, Key: aws.String("object"), VersionId: &written.VersionID,
	}); err != nil {
		t.Fatalf("permanent DeleteObject: %v", err)
	}
	if version, err := tb.repos.Objects.GetVersionByID(ctx, written.VersionID); err != nil || version != nil {
		t.Fatalf("deleted version = %v, err=%v; want absent", version, err)
	}
	if tasks := countTasks(t, tb); tasks != 0 {
		t.Fatalf("deleting a small object enqueued %d tasks, want none", tasks)
	}
}

func TestSmallObjectConditionalCreateKeepsExistingObject(t *testing.T) {
	tb := newTestBackend(t)
	bucket := seedActiveBucket(t, tb, "small-conditional-bucket")
	putSmallObject(t, tb, bucket.Name, "object", []byte("abc"))

	_, err := tb.backend.PutObject(t.Context(), s3response.PutObjectInput{
		Bucket: &bucket.Name, Key: aws.String("object"), Body: strings.NewReader("abd"),
		ContentLength: aws.Int64(3), IfNoneMatch: aws.String("*"),
	})
	if apiErr, ok := errors.AsType[s3err.S3Error](err); !ok || apiErr.BaseError().HTTPStatusCode != http.StatusPreconditionFailed {
		t.Fatalf("conditional PutObject error = %v; want HTTP 412", err)
	}
	if got, _ := readObject(t, tb, &s3.GetObjectInput{Bucket: &bucket.Name, Key: aws.String("object")}); string(got) != "abc" {
		t.Fatalf("object after refused conditional write = %q, want abc", got)
	}
}

func TestRestoreComparesSmallObjectBytes(t *testing.T) {
	tb := newTestBackend(t)
	ctx := t.Context()
	bucket := seedActiveBucket(t, tb, "small-restore-bucket")
	source := putSmallObject(t, tb, bucket.Name, "same", []byte("abc"))
	current := putSmallObject(t, tb, bucket.Name, "same", []byte("abc"))
	if _, err := tb.backend.RestoreObjectVersion(ctx, bucket.Name, "same", source.VersionID, current.VersionID); !errors.Is(err, repository.ErrAlreadyCurrent) {
		t.Fatalf("restore of identical bytes error = %v, want ErrAlreadyCurrent", err)
	}

	source = putSmallObject(t, tb, bucket.Name, "different", []byte("abc"))
	current = putSmallObject(t, tb, bucket.Name, "different", []byte("abd"))
	if _, err := tb.backend.RestoreObjectVersion(ctx, bucket.Name, "different", source.VersionID, current.VersionID); err != nil {
		t.Fatalf("restore of different bytes of the same size: %v", err)
	}
	if got, _ := readObject(t, tb, &s3.GetObjectInput{Bucket: &bucket.Name, Key: aws.String("different")}); string(got) != "abc" {
		t.Fatalf("restored object = %q, want abc", got)
	}
}

type truncatedBody struct {
	data []byte
	read bool
}

func (b *truncatedBody) Read(p []byte) (int, error) {
	if b.read {
		return 0, io.ErrUnexpectedEOF
	}
	b.read = true
	return copy(p, b.data), nil
}

func TestTruncatedSmallBodyStoresNothing(t *testing.T) {
	for name, contentLength := range map[string]*int64{"declared length": aws.Int64(10), "no declared length": nil} {
		t.Run(name, func(t *testing.T) {
			tb := newTestBackend(t)
			bucket := seedActiveBucket(t, tb, "small-truncated-bucket")

			_, err := tb.backend.PutObject(t.Context(), s3response.PutObjectInput{
				Bucket: &bucket.Name, Key: aws.String("object"), Body: &truncatedBody{data: []byte("abc")}, ContentLength: contentLength,
			})
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("PutObject error = %v, want the truncated body reported", err)
			}
			if version, err := tb.repos.Objects.GetCurrentVersionByBucketAndKey(t.Context(), bucket.ID, "object"); err != nil || version != nil {
				t.Fatalf("truncated body left version %v, err=%v", version, err)
			}
		})
	}
}

func TestSmallObjectBadChecksumStoresNothing(t *testing.T) {
	tb := newTestBackend(t)
	bucket := seedActiveBucket(t, tb, "small-checksum-bucket")
	wrong := sha256.Sum256([]byte("different bytes"))

	_, err := tb.backend.PutObject(t.Context(), s3response.PutObjectInput{
		Bucket: &bucket.Name, Key: aws.String("object"), Body: strings.NewReader("abc"),
		ContentLength: aws.Int64(3), ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(wrong[:])),
	})
	requireAPIErrorCode(t, err, s3err.GetAPIError(s3err.ErrBadDigest))
	if version, err := tb.repos.Objects.GetCurrentVersionByBucketAndKey(t.Context(), bucket.ID, "object"); err != nil || version != nil {
		t.Fatalf("bad checksum left version %v, err=%v", version, err)
	}
}

type readTrackingBody struct {
	io.Reader
	bytesRead int
}

func (b *readTrackingBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	b.bytesRead += n
	return n, err
}

type unreadBodyCache struct {
	cache.Cache
	body          *readTrackingBody
	readAtStaging int
}

func (c *unreadBodyCache) PutStaged(ctx context.Context, bucket, key string, body io.Reader, size int64) (*cache.StagedObject, error) {
	c.readAtStaging = c.body.bytesRead
	return c.Cache.PutStaged(ctx, bucket, key, body, size)
}

func TestPutObjectOfDeclaredFilecoinSizeReachesCacheUnread(t *testing.T) {
	data := []byte(validTestObjectBody("unread"))
	body := &readTrackingBody{Reader: bytes.NewReader(data)}
	staging := &unreadBodyCache{Cache: newTestCache(t, 1<<30), body: body, readAtStaging: -1}
	tb := newTestBackendWithCache(t, staging)
	bucket := seedActiveBucket(t, tb, "unread-body-bucket")

	if _, err := tb.backend.PutObject(t.Context(), s3response.PutObjectInput{
		Bucket: &bucket.Name, Key: aws.String("object"), Body: body, ContentLength: aws.Int64(int64(len(data))),
	}); err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	if staging.readAtStaging != 0 {
		t.Fatalf("body bytes read before cache admission = %d, want 0", staging.readAtStaging)
	}
}
