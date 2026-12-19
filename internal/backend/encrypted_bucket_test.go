package backend_test

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"
	"testing/iotest"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/ipfs/go-cid"
	"github.com/strahe/synaps3/internal/backend"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/objectlimits"
	synaps3testutil "github.com/strahe/synaps3/internal/testutil"
	"github.com/strahe/synapse-go/storage"
	"github.com/versity/versitygw/s3err"
	"github.com/versity/versitygw/s3response"
)

func seedEncryptedBucket(t *testing.T, tb *testBackend, name string) *model.Bucket {
	t.Helper()
	key, err := synaps3testutil.ObjectCrypt().NewBucketKey()
	if err != nil {
		t.Fatalf("NewBucketKey: %v", err)
	}
	bucket := &model.Bucket{
		Name: name, Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1,
		EncryptionGroupKeyID: &key.GroupKeyID, EncryptionCommitment: &key.Commitment,
	}
	if err := tb.repos.Buckets.Create(t.Context(), bucket); err != nil {
		t.Fatalf("seeding encrypted bucket %q: %v", name, err)
	}
	return bucket
}

// objectBytes returns size bytes that never repeat a 32-byte window, so a
// window found in other bytes was copied from them.
func objectBytes(seed string, size int) []byte {
	data := make([]byte, 0, size+sha256.Size)
	for block := 0; len(data) < size; block++ {
		sum := sha256.Sum256(fmt.Appendf(nil, "%s-%d", seed, block))
		data = append(data, sum[:]...)
	}
	return data[:size]
}

func putObjectBytes(t *testing.T, tb *testBackend, bucket, key string, data []byte) s3response.PutObjectOutput {
	t.Helper()
	out, err := tb.backend.PutObject(t.Context(), s3response.PutObjectInput{
		Bucket: &bucket, Key: &key, Body: bytes.NewReader(data), ContentLength: aws.Int64(int64(len(data))),
	})
	if err != nil {
		t.Fatalf("PutObject(%s/%s): %v", bucket, key, err)
	}
	return out
}

// storedObject is what the database and the cache hold for a version.
type storedObject struct {
	version *model.ObjectVersion
	content *model.StorageContent
	cached  []byte
}

func readStoredObject(t *testing.T, tb *testBackend, bucket, versionID string) storedObject {
	t.Helper()
	version, err := tb.repos.Objects.GetVersionByID(t.Context(), versionID)
	if err != nil || version == nil || version.ContentID == nil {
		t.Fatalf("version %s = %+v, err=%v; want a version with content", versionID, version, err)
	}
	content, err := tb.repos.Contents.GetByID(t.Context(), *version.ContentID)
	if err != nil || content == nil {
		t.Fatalf("content of %s = %+v, err=%v", versionID, content, err)
	}
	file, _, err := tb.cache.Get(t.Context(), bucket, version.CacheKey())
	if err != nil {
		t.Fatalf("cache file of %s: %v", versionID, err)
	}
	defer func() { _ = file.Close() }()
	cached, err := io.ReadAll(file)
	if err != nil {
		t.Fatalf("reading cache file of %s: %v", versionID, err)
	}
	return storedObject{version: version, content: content, cached: cached}
}

// requireEncrypted fails unless stored holds object as ciphertext and reports
// the object's own size and checksum.
func requireEncrypted(t *testing.T, stored storedObject, object []byte) {
	t.Helper()
	sum := sha256.Sum256(object)
	cachedSum := sha256.Sum256(stored.cached)
	content := stored.content
	if stored.version.Size != int64(len(object)) || stored.version.Checksum != hex.EncodeToString(sum[:]) {
		t.Fatalf("version size = %d checksum = %s, want those of the object", stored.version.Size, stored.version.Checksum)
	}
	if !content.Encrypted() || *content.PlaintextSize != int64(len(object)) || *content.PlaintextChecksum != stored.version.Checksum ||
		content.ContentSize != int64(len(stored.cached)) || content.Checksum != hex.EncodeToString(cachedSum[:]) {
		t.Fatalf("content = %+v, want an encrypted record of the %d cached bytes", content, len(stored.cached))
	}
	for offset := 0; offset+32 <= len(object); offset += 4096 {
		if bytes.Contains(stored.cached, object[offset:offset+32]) {
			t.Fatalf("the cache file holds the object's bytes at offset %d", offset)
		}
	}
}

func readObjectError(t *testing.T, tb *testBackend, input *s3.GetObjectInput) error {
	t.Helper()
	out, err := tb.backend.GetObject(t.Context(), input)
	if err != nil {
		return err
	}
	defer func() { _ = out.Body.Close() }()
	_, err = io.Copy(io.Discard, out.Body)
	return err
}

func TestEncryptedBucketStoresCiphertextAndServesTheObject(t *testing.T) {
	tb := newTestBackend(t)
	const bucket = "encrypted-objects"
	seedEncryptedBucket(t, tb, bucket)
	object := objectBytes("object", 600_000)
	md5Sum := md5.Sum(object)
	wantETag := `"` + hex.EncodeToString(md5Sum[:]) + `"`

	put := putObjectBytes(t, tb, bucket, "declared.bin", object)
	if put.ETag != wantETag || put.Size == nil || *put.Size != int64(len(object)) {
		t.Fatalf("PutObject = %+v, want the object's ETag and size", put)
	}
	requireEncrypted(t, readStoredObject(t, tb, bucket, put.VersionID), object)

	data, got := readObject(t, tb, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("declared.bin")})
	if !bytes.Equal(data, object) || aws.ToInt64(got.ContentLength) != int64(len(object)) || aws.ToString(got.ETag) != wantETag {
		t.Fatalf("GetObject returned %d bytes, length %d, ETag %s", len(data), aws.ToInt64(got.ContentLength), aws.ToString(got.ETag))
	}
	// The range starts in one encrypted chunk and ends in the next.
	data, got = readObject(t, tb, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("declared.bin"), Range: aws.String("bytes=262100-262199")})
	if !bytes.Equal(data, object[262100:262200]) || aws.ToString(got.ContentRange) != "bytes 262100-262199/600000" {
		t.Fatalf("ranged GetObject returned %d bytes, range %s", len(data), aws.ToString(got.ContentRange))
	}

	// A body without a declared length is stored the same way.
	key := "undeclared.bin"
	undeclared, err := tb.backend.PutObject(t.Context(), s3response.PutObjectInput{Bucket: aws.String(bucket), Key: &key, Body: bytes.NewReader(object)})
	if err != nil || undeclared.ETag != wantETag {
		t.Fatalf("PutObject without a length = %+v, err=%v", undeclared, err)
	}
	second := readStoredObject(t, tb, bucket, undeclared.VersionID)
	requireEncrypted(t, second, object)
	data, _ = readObject(t, tb, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: &key})
	if !bytes.Equal(data, object) {
		t.Fatal("GetObject of a body without a declared length did not return the object")
	}

	// Writing the same object again encrypts it again.
	if first := readStoredObject(t, tb, bucket, put.VersionID); first.content.ID == second.content.ID || bytes.Equal(first.cached, second.cached) {
		t.Fatal("two writes of the same object share their stored bytes")
	}
}

func TestEncryptedBucketRejectsWhatItCannotStore(t *testing.T) {
	tb := newTestBackend(t)
	const bucket = "encrypted-limits"
	seedEncryptedBucket(t, tb, bucket)
	object := objectBytes("limits", 1000)
	key := "object.bin"

	_, err := tb.backend.PutObject(t.Context(), s3response.PutObjectInput{
		Bucket: aws.String(bucket), Key: &key, Body: unreadObjectBody{t: t}, ContentLength: aws.Int64(objectlimits.MaxEncryptedObjectSize + 1),
	})
	assertS3ErrorCode(t, err, s3err.ErrEntityTooLarge)

	sizeErr := objectlimits.TooLarge(objectlimits.MaxEncryptedObjectSize+1, objectlimits.MaxEncryptedObjectSize)
	_, err = tb.backend.PutObject(t.Context(), s3response.PutObjectInput{
		Bucket: aws.String(bucket), Key: &key, Body: io.MultiReader(bytes.NewReader(object), iotest.ErrReader(sizeErr)),
	})
	assertS3ErrorCode(t, err, s3err.ErrEntityTooLarge)
	if apiErr, ok := errors.AsType[s3err.APIError](err); !ok || apiErr.Description != sizeErr.Error() {
		t.Fatalf("streaming PutObject error = %v, want only %q as description", err, sizeErr)
	}

	upload, err := tb.backend.CreateMultipartUpload(t.Context(), s3response.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: &key})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	_, err = tb.backend.UploadPart(t.Context(), &s3.UploadPartInput{
		Bucket: aws.String(bucket), Key: &key, UploadId: &upload.UploadId, PartNumber: aws.Int32(1),
		Body: unreadObjectBody{t: t}, ContentLength: aws.Int64(objectlimits.MaxEncryptedObjectSize + 1),
	})
	assertS3ErrorCode(t, err, s3err.ErrEntityTooLarge)

	for name, declared := range map[string]int64{"longer": 1100, "shorter": 900} {
		_, err := tb.backend.PutObject(t.Context(), s3response.PutObjectInput{
			Bucket: aws.String(bucket), Key: &key, Body: bytes.NewReader(object), ContentLength: aws.Int64(declared),
		})
		if apiErr, ok := errors.AsType[s3err.APIError](err); !ok || apiErr.Code != s3err.GetAPIError(s3err.ErrContentLengthMismatch).Code {
			t.Fatalf("PutObject with a %s declared length error = %v, want ContentLengthMismatch", name, err)
		}
	}
	if count, err := tb.db.NewSelect().Model((*model.ObjectVersion)(nil)).Count(t.Context()); err != nil || count != 0 {
		t.Fatalf("versions after refused writes = %d, err=%v", count, err)
	}
}

func TestEncryptedBucketRefusesOversizedCopiesBeforeDownload(t *testing.T) {
	tb := newTestBackend(t)
	const bucket = "encrypted-part-copy"
	seedEncryptedBucket(t, tb, bucket)
	source := seedActiveBucket(t, tb, "part-copy-source")
	pieceCID, retrievalURL := buildDummyCID(t), "https://provider.example/pieces/1"
	seedBackendObjectVersion(t, tb, source, "large.bin", objectlimits.MaxEncryptedObjectSize+1, "etag", "", "application/octet-stream", model.ObjectStateStored, &pieceCID, &retrievalURL)
	tb.storage.DownloadFunc = func(context.Context, cid.Cid, *storage.DownloadOptions) (io.ReadCloser, error) {
		t.Error("the refused copy downloaded its source")
		return nil, errors.New("provider unavailable")
	}

	key := "object.bin"
	copySource := source.Name + "/large.bin"
	_, err := tb.backend.CopyObject(t.Context(), s3response.CopyObjectInput{
		Bucket: aws.String(bucket), Key: &key, CopySource: &copySource,
	})
	assertS3ErrorCode(t, err, s3err.ErrEntityTooLarge)

	upload, err := tb.backend.CreateMultipartUpload(t.Context(), s3response.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: &key})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	_, err = tb.backend.UploadPartCopy(t.Context(), &s3.UploadPartCopyInput{
		Bucket: aws.String(bucket), Key: &key, UploadId: &upload.UploadId, PartNumber: aws.Int32(1),
		CopySource: &copySource,
	})
	assertS3ErrorCode(t, err, s3err.ErrEntityTooLarge)
}

func TestEncryptedBucketRejectsContentWithoutEncryptionMetadata(t *testing.T) {
	tb := newTestBackend(t)
	const bucket = "encrypted-missing-metadata"
	seedEncryptedBucket(t, tb, bucket)
	putTestObject(t, tb, bucket, "source.bin", validTestObjectBody("plain"))

	if err := readObjectError(t, tb, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("source.bin")}); err == nil {
		t.Fatal("GetObject served unencrypted content in an encrypted bucket")
	}
	if _, err := tb.backend.CopyObject(t.Context(), s3response.CopyObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("copy.bin"), CopySource: aws.String(bucket + "/source.bin"),
	}); err == nil {
		t.Fatal("CopyObject accepted unencrypted content in an encrypted bucket")
	}
}

func TestEncryptedBucketFailsReadsOfDamagedCacheFiles(t *testing.T) {
	tb := newTestBackend(t)
	const bucket = "encrypted-damage"
	seedEncryptedBucket(t, tb, bucket)
	object := objectBytes("damage", 600_000)
	put := putObjectBytes(t, tb, bucket, "object.bin", object)
	stored := readStoredObject(t, tb, bucket, put.VersionID)

	// The changed byte lies in the first encrypted chunk.
	path := tb.cache.(*cache.Filesystem).RootDir() + "/" + bucket + "/" + stored.version.CacheKey()
	damaged := bytes.Clone(stored.cached)
	damaged[1000] ^= 0x01
	if err := os.WriteFile(path, damaged, 0o600); err != nil {
		t.Fatalf("damaging the cache file: %v", err)
	}

	if err := readObjectError(t, tb, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("object.bin")}); err == nil {
		t.Fatal("a full read of a damaged cache file succeeded")
	}
	if err := readObjectError(t, tb, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("object.bin"), Range: aws.String("bytes=0-99")}); err == nil {
		t.Fatal("a ranged read of the damaged chunk succeeded")
	}
	data, _ := readObject(t, tb, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("object.bin"), Range: aws.String("bytes=599900-599999")})
	if !bytes.Equal(data, object[599900:]) {
		t.Fatal("a ranged read of an intact chunk did not return the object's bytes")
	}
}

func TestEncryptedBucketReadsFromProviders(t *testing.T) {
	tb := newTestBackendWithOptions(t, backend.WithEvictionPolicy(cache.EvictionPolicyLRU))
	const bucket = "encrypted-cold"
	seedEncryptedBucket(t, tb, bucket)
	object := objectBytes("cold", 600_000)
	put := putObjectBytes(t, tb, bucket, "object.bin", object)
	stored := readStoredObject(t, tb, bucket, put.VersionID)
	acceptBackendVersionUpload(t, tb.db, tb.repos, put.VersionID, buildDummyCID(t), "https://provider.example/pieces/1")
	evict := func() {
		t.Helper()
		if err := tb.cache.Delete(t.Context(), bucket, stored.version.CacheKey()); err != nil {
			t.Fatalf("evicting the cache file: %v", err)
		}
	}
	piece := stored.cached
	tb.storage.DownloadFunc = func(context.Context, cid.Cid, *storage.DownloadOptions) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(piece)), nil
	}

	evict()
	opened, err := tb.backend.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("object.bin")})
	if err != nil {
		t.Fatal(err)
	}
	if err := opened.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if tb.cache.Exists(t.Context(), bucket, stored.version.CacheKey()) {
		t.Fatal("closing after the envelope read left a partial cache entry")
	}

	data, got := readObject(t, tb, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("object.bin"), Range: aws.String("bytes=262100-262199")})
	if !bytes.Equal(data, object[262100:262200]) || aws.ToInt64(got.ContentLength) != 100 {
		t.Fatalf("ranged read from the provider returned %d bytes", len(data))
	}
	if rehydrated := readStoredObject(t, tb, bucket, put.VersionID); !bytes.Equal(rehydrated.cached, stored.cached) {
		t.Fatal("the read did not restore the piece to the cache")
	}

	evict()
	data, _ = readObject(t, tb, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("object.bin"), VersionId: aws.String(put.VersionID)})
	if !bytes.Equal(data, object) {
		t.Fatal("a read of a version from the provider did not return the object")
	}

	// A copy within the bucket takes the piece as it is.
	evict()
	copied, err := tb.backend.CopyObject(t.Context(), s3response.CopyObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("copy.bin"), CopySource: aws.String(bucket + "/object.bin"),
	})
	if err != nil {
		t.Fatalf("CopyObject of an evicted source: %v", err)
	}
	if copy := readStoredObject(t, tb, bucket, aws.ToString(copied.VersionId)); copy.content.ID != stored.content.ID || !bytes.Equal(copy.cached, stored.cached) {
		t.Fatal("the copy of an evicted source does not hold the source's piece")
	}

	evict()
	piece = bytes.Clone(stored.cached)
	piece[len(piece)-100] ^= 0x01
	if err := readObjectError(t, tb, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("object.bin")}); err == nil {
		t.Fatal("a read of a damaged piece succeeded")
	}
}

func TestEncryptedBucketReadsAndCopiesTheRequestedVersion(t *testing.T) {
	tb := newTestBackendWithOptions(t, backend.WithEvictionPolicy(cache.EvictionPolicyAfterUpload))
	const bucket = "encrypted-versions"
	seedEncryptedBucket(t, tb, bucket)
	old := objectBytes("old", 300_000)
	first := putObjectBytes(t, tb, bucket, "source.bin", old)
	stored := readStoredObject(t, tb, bucket, first.VersionID)
	current := objectBytes("current", len(old))
	putObjectBytes(t, tb, bucket, "source.bin", current)

	check := func(t *testing.T) {
		t.Helper()
		input := &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("source.bin")}
		if got, _ := readObject(t, tb, input); !bytes.Equal(got, current) {
			t.Fatal("GetObject did not return the current version")
		}
		input.VersionId = &first.VersionID
		if got, _ := readObject(t, tb, input); !bytes.Equal(got, old) {
			t.Fatal("GetObject did not return the requested version")
		}
		input.Range = aws.String("bytes=262100-262199")
		if got, _ := readObject(t, tb, input); !bytes.Equal(got, old[262100:262200]) {
			t.Fatal("GetObject returned the wrong range of the requested version")
		}
		copied, err := tb.backend.CopyObject(t.Context(), s3response.CopyObjectInput{
			Bucket: aws.String(bucket), Key: aws.String("copy.bin"),
			CopySource: aws.String(bucket + "/source.bin?versionId=" + first.VersionID),
		})
		if err != nil {
			t.Fatalf("CopyObject: %v", err)
		}
		if copy := readStoredObject(t, tb, bucket, aws.ToString(copied.VersionId)); !bytes.Equal(copy.cached, stored.cached) {
			t.Fatal("CopyObject did not reuse the requested version's ciphertext")
		}
	}

	t.Run("cached", check)
	t.Run("provider", func(t *testing.T) {
		acceptBackendVersionUpload(t, tb.db, tb.repos, first.VersionID, buildDummyCID(t), "https://provider.example/pieces/1")
		if err := tb.cache.Delete(t.Context(), bucket, stored.version.CacheKey()); err != nil {
			t.Fatal(err)
		}
		tb.storage.DownloadFunc = func(context.Context, cid.Cid, *storage.DownloadOptions) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(stored.cached)), nil
		}
		check(t)
	})
}

func TestEncryptedBucketCopiesWithinTheBucketReuseTheStoredBytes(t *testing.T) {
	tb := newTestBackend(t)
	const bucket = "encrypted-copy"
	seedEncryptedBucket(t, tb, bucket)
	object := objectBytes("copy", 600_000)
	put := putObjectBytes(t, tb, bucket, "source.bin", object)
	source := readStoredObject(t, tb, bucket, put.VersionID)

	copied, err := tb.backend.CopyObject(t.Context(), s3response.CopyObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("copy.bin"), CopySource: aws.String(bucket + "/source.bin"),
	})
	if err != nil {
		t.Fatalf("CopyObject: %v", err)
	}
	if aws.ToString(copied.CopyObjectResult.ETag) != put.ETag {
		t.Fatalf("copy ETag = %s, want the source's %s", aws.ToString(copied.CopyObjectResult.ETag), put.ETag)
	}
	if copy := readStoredObject(t, tb, bucket, aws.ToString(copied.VersionId)); copy.content.ID != source.content.ID {
		t.Fatalf("copy content = %d, want the source's %d", copy.content.ID, source.content.ID)
	}
	data, _ := readObject(t, tb, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("copy.bin")})
	if !bytes.Equal(data, object) {
		t.Fatal("the copy does not read back as the object")
	}

	// A version is restored the same way.
	current := putObjectBytes(t, tb, bucket, "source.bin", objectBytes("replacement", 1000))
	restoredID, err := tb.backend.RestoreObjectVersion(t.Context(), bucket, "source.bin", put.VersionID, current.VersionID)
	if err != nil {
		t.Fatalf("RestoreObjectVersion: %v", err)
	}
	restored := readStoredObject(t, tb, bucket, restoredID)
	if restored.content.ID != source.content.ID || `"`+restored.version.ETag+`"` != put.ETag {
		t.Fatalf("restored version content = %d ETag = %s, want the source's", restored.content.ID, restored.version.ETag)
	}

	// Stored bytes that no longer match their record are not copied.
	path := tb.cache.(*cache.Filesystem).RootDir() + "/" + bucket + "/" + source.version.CacheKey()
	damaged := bytes.Clone(source.cached)
	damaged[len(damaged)-100] ^= 0x01
	if err := os.WriteFile(path, damaged, 0o600); err != nil {
		t.Fatalf("damaging the cache file: %v", err)
	}
	if _, err := tb.backend.CopyObject(t.Context(), s3response.CopyObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("damaged.bin"), CopySource: aws.String(bucket + "/copy.bin"),
	}); err == nil {
		t.Fatal("CopyObject of damaged stored bytes succeeded")
	}
}

func TestCopiesBetweenBucketsStoreTheDestinationsForm(t *testing.T) {
	tb := newTestBackend(t)
	seedEncryptedBucket(t, tb, "encrypted-a")
	seedEncryptedBucket(t, tb, "encrypted-b")
	seedActiveBucket(t, tb, "plain")
	object := objectBytes("between", 600_000)
	put := putObjectBytes(t, tb, "encrypted-a", "object.bin", object)

	copyTo := func(destination, from string) storedObject {
		t.Helper()
		out, err := tb.backend.CopyObject(t.Context(), s3response.CopyObjectInput{
			Bucket: aws.String(destination), Key: aws.String("object.bin"), CopySource: aws.String(from + "/object.bin"),
		})
		if err != nil {
			t.Fatalf("CopyObject %s to %s: %v", from, destination, err)
		}
		if aws.ToString(out.CopyObjectResult.ETag) != put.ETag {
			t.Fatalf("ETag of the copy in %s = %s, want %s", destination, aws.ToString(out.CopyObjectResult.ETag), put.ETag)
		}
		return readStoredObject(t, tb, destination, aws.ToString(out.VersionId))
	}

	requireEncrypted(t, copyTo("encrypted-b", "encrypted-a"), object)
	if plain := copyTo("plain", "encrypted-a"); !bytes.Equal(plain.cached, object) || plain.content.Encrypted() {
		t.Fatal("a copy to a bucket that is not encrypted is not stored as the object")
	}
	requireEncrypted(t, copyTo("encrypted-b", "plain"), object)
}

func TestEncryptedBucketMultipartUpload(t *testing.T) {
	tb := newTestBackend(t)
	const bucket = "encrypted-multipart"
	seedEncryptedBucket(t, tb, bucket)
	first, second := objectBytes("part-1", 300_000), objectBytes("part-2", 200_000)
	object := append(bytes.Clone(first), second...)

	completed := completeMultipartTestObject(t, tb, bucket, "assembled.bin", []string{string(first), string(second)})
	stored := readStoredObject(t, tb, bucket, completed.VersionID)
	requireEncrypted(t, stored, object)
	firstSum, secondSum := md5.Sum(first), md5.Sum(second)
	etagSum := md5.Sum(append(firstSum[:], secondSum[:]...))
	if want := hex.EncodeToString(etagSum[:]) + "-2"; stored.version.ETag != want {
		t.Fatalf("multipart ETag = %s, want %s", stored.version.ETag, want)
	}
	data, _ := readObject(t, tb, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("assembled.bin")})
	if !bytes.Equal(data, object) {
		t.Fatal("the assembled object does not read back")
	}

	// A part copied from an encrypted object holds the object's bytes.
	const copyKey = "part-copy.bin"
	upload, err := tb.backend.CreateMultipartUpload(t.Context(), s3response.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(copyKey)})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	partNumber := int32(1)
	part, err := tb.backend.UploadPartCopy(t.Context(), &s3.UploadPartCopyInput{
		Bucket: aws.String(bucket), Key: aws.String(copyKey), UploadId: &upload.UploadId, PartNumber: &partNumber,
		CopySource: aws.String(bucket + "/assembled.bin"),
	})
	if err != nil {
		t.Fatalf("UploadPartCopy: %v", err)
	}
	if err := completeMultipartTestParts(t.Context(), tb, bucket, copyKey, upload.UploadId, []types.CompletedPart{{PartNumber: &partNumber, ETag: part.ETag}}); err != nil {
		t.Fatalf("CompleteMultipartUpload of a copied part: %v", err)
	}
	data, _ = readObject(t, tb, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(copyKey)})
	if !bytes.Equal(data, object) {
		t.Fatal("the object assembled from a copied part does not hold the source object")
	}

	// An object too small for Filecoin stays in the database as it is.
	small := completeMultipartTestObject(t, tb, bucket, "small.bin", []string{"tiny"})
	version, err := tb.repos.Objects.GetVersionByID(t.Context(), small.VersionID)
	if err != nil || version == nil || version.ContentID != nil {
		t.Fatalf("small multipart version = %+v, err=%v; want one without content", version, err)
	}
	data, _ = readObject(t, tb, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("small.bin")})
	if string(data) != "tiny" {
		t.Fatalf("small multipart object = %q", data)
	}
}
