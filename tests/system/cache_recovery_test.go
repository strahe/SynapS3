//go:build systemtest

package system_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/strahe/synaps3/internal/systemtest"
	"github.com/strahe/synaps3/internal/testwait"
	"github.com/strahe/synaps3/tests/testutil/e2e"
)

func TestSystemCacheRecovery(t *testing.T) {
	for _, tt := range []struct {
		name             string
		keepIdentityFile bool
		encrypted        bool
	}{
		{name: "replacement"},
		{name: "original", keepIdentityFile: true},
		{name: "encrypted replacement", encrypted: true},
		{name: "encrypted original", keepIdentityFile: true, encrypted: true},
	} {
		t.Run(tt.name, func(t *testing.T) { testSystemCacheRecovery(t, tt.keepIdentityFile, tt.encrypted) })
	}
}

func newCacheHarness(t *testing.T, bucket string, encrypted bool) (*systemtest.Harness, *e2e.AdminClient, *awss3.Client) {
	t.Helper()
	ctx := t.Context()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	harness, err := newSystemHarness(t, logger, systemtest.HarnessOptions{EncryptNewBuckets: encrypted})
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), testwait.Timeout)
		defer cancel()
		if err := harness.Close(closeCtx); err != nil {
			t.Errorf("Close harness: %v", err)
		}
	})
	admin := e2e.NewAdminClient(t, harness.AdminURL)
	admin.Login(t, ctx, systemtest.AdminUsername, systemtest.AdminPassword)
	s3Client := harness.S3Client(systemtest.OwnerAccess, systemtest.OwnerSecret)
	if _, err := s3Client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	waitForBucketReady(t, admin, bucket)
	return harness, admin, s3Client
}

func stopCacheHarness(t *testing.T, harness *systemtest.Harness) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testwait.Timeout)
	defer cancel()
	if err := harness.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func testSystemCacheRecovery(t *testing.T, keepIdentityFile, encrypted bool) {
	ctx := t.Context()
	bucket := "system-cache-recovery"
	harness, admin, s3Client := newCacheHarness(t, bucket, encrypted)
	put := func(key string, content []byte) string {
		t.Helper()
		out, err := s3Client.PutObject(ctx, &awss3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(content)})
		if err != nil {
			t.Fatalf("PutObject %s: %v", key, err)
		}
		return aws.ToString(out.VersionId)
	}

	storedKey, storedContent := "stored.bin", bytes.Repeat([]byte("stored at providers\n"), 64)
	put(storedKey, storedContent)
	waitForObject(t, admin, bucket, storedKey, func(item e2e.ObjectListItem) bool { return item.State == "stored" && item.Location.Filecoin })
	e2e.WaitForNoLiveTasks(t, ctx, admin, "upload_plan", "cache_evict")
	const emptyKey = "empty.bin"
	put(emptyKey, nil)
	harness.HoldUploadPlanning(true)
	const lostKey, sharedKey = "lost.bin", "shared.bin"
	lostContent := bytes.Repeat([]byte("only in the cache\n"), 64)
	versions := map[string]string{lostKey: put(lostKey, lostContent)}
	if encrypted {
		copied, err := s3Client.CopyObject(ctx, &awss3.CopyObjectInput{
			Bucket: &bucket, Key: aws.String(sharedKey), CopySource: aws.String(bucket + "/" + lostKey),
		})
		if err != nil {
			t.Fatalf("CopyObject: %v", err)
		}
		versions[sharedKey] = aws.ToString(copied.VersionId)
	}

	stopCacheHarness(t, harness)
	const identityFile = ".synaps3-cache-id"
	cacheID := func() string {
		t.Helper()
		id, err := os.ReadFile(filepath.Join(harness.CacheDir(), identityFile))
		if err != nil || len(id) == 0 {
			t.Fatalf("cache identity = %q, err = %v", id, err)
		}
		return string(id)
	}
	originalID := cacheID()
	entries, err := os.ReadDir(harness.CacheDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if keepIdentityFile && entry.Name() == identityFile {
			continue
		}
		if err := os.RemoveAll(filepath.Join(harness.CacheDir(), entry.Name())); err != nil {
			t.Fatal(err)
		}
	}
	start := func() {
		t.Helper()
		if err := harness.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		admin = e2e.NewAdminClient(t, harness.AdminURL)
		admin.Login(t, ctx, systemtest.AdminUsername, systemtest.AdminPassword)
		s3Client = harness.S3Client(systemtest.OwnerAccess, systemtest.OwnerSecret)
	}
	start()
	recoveredID := cacheID()
	if (recoveredID == originalID) != keepIdentityFile {
		t.Fatalf("cache identity before = %q, after = %q, kept identity file = %t", originalID, recoveredID, keepIdentityFile)
	}
	e2e.AssertS3Object(t, ctx, s3Client, bucket, storedKey, storedContent, sha256.Sum256(storedContent))
	e2e.AssertS3Object(t, ctx, s3Client, bucket, emptyKey, nil, sha256.Sum256(nil))
	assertUnavailable := func(key string) {
		t.Helper()
		_, err := readS3Object(ctx, s3Client, bucket, key, nil)
		var responseErr *smithyhttp.ResponseError
		var apiErr smithy.APIError
		if !errors.As(err, &responseErr) || responseErr.HTTPStatusCode() != http.StatusInternalServerError ||
			!errors.As(err, &apiErr) || apiErr.ErrorCode() != "InternalError" {
			t.Fatalf("GetObject %s after restart: %v, want 500 InternalError", key, err)
		}
		item := waitForObject(t, admin, bucket, key, func(e2e.ObjectListItem) bool { return true })
		if item.CurrentVersionID != versions[key] || item.Status != "unavailable" {
			t.Fatalf("%s after restart = %+v, want original version unavailable", key, item)
		}
	}
	assertUnavailable(lostKey)
	put("replacement.bin", lostContent)
	harness.HoldUploadPlanning(false)
	waitForObject(t, admin, bucket, "replacement.bin", func(item e2e.ObjectListItem) bool {
		return item.State == "stored" && !item.Location.Cache
	})
	e2e.WaitForNoLiveTasks(t, ctx, admin, "upload_plan", "cache_evict")
	stopCacheHarness(t, harness)
	start()
	if id := cacheID(); id != recoveredID {
		t.Fatalf("cache identity after second restart = %q, want %q", id, recoveredID)
	}
	if !encrypted {
		e2e.AssertS3Object(t, ctx, s3Client, bucket, lostKey, lostContent, sha256.Sum256(lostContent))
		return
	}

	var cancelled e2e.TaskListResponse
	if _, err := admin.GetJSON(ctx, "/api/v1/tasks?scope=history&type=upload_plan&status=cancelled", &cancelled); err != nil || len(cancelled.Tasks) != 1 {
		t.Errorf("cancelled upload plans = %+v, err = %v, want one", cancelled.Tasks, err)
	}
	deleteVersion := func(key string, wantCleanups int) {
		t.Helper()
		assertUnavailable(key)
		if _, err := s3Client.DeleteObject(ctx, &awss3.DeleteObjectInput{Bucket: &bucket, Key: &key, VersionId: aws.String(versions[key])}); err != nil {
			t.Fatalf("delete lost encrypted version %s: %v", key, err)
		}
		e2e.WaitForNoLiveTasks(t, ctx, admin, "storage_cleanup")
		var cleanups e2e.TaskListResponse
		if _, err := admin.GetJSON(ctx, "/api/v1/tasks?scope=history&type=storage_cleanup", &cleanups); err != nil || len(cleanups.Tasks) != wantCleanups {
			t.Fatalf("cleanup after deleting %s = %+v, err = %v, want %d tasks", key, cleanups.Tasks, err, wantCleanups)
		}
		if wantCleanups > 0 && cleanups.Tasks[0].Status != "completed" {
			t.Fatalf("cleanup after deleting %s = %+v, want completed", key, cleanups.Tasks[0])
		}
	}
	deleteVersion(lostKey, 0)
	deleteVersion(sharedKey, 1)
	e2e.WaitForNoLiveTasks(t, ctx, admin, "upload_plan", "storage_transfer_plan", "storage_store", "storage_pull")
	e2e.AssertS3Object(t, ctx, s3Client, bucket, "replacement.bin", lostContent, sha256.Sum256(lostContent))
}

func TestSystemCacheReplacementMultipart(t *testing.T) {
	ctx := t.Context()
	bucket, key := "system-cache-multipart", "multipart.bin"
	harness, admin, client := newCacheHarness(t, bucket, false)
	create := func() *string {
		t.Helper()
		upload, err := client.CreateMultipartUpload(ctx, &awss3.CreateMultipartUploadInput{Bucket: &bucket, Key: &key})
		if err != nil {
			t.Fatalf("CreateMultipartUpload: %v", err)
		}
		return upload.UploadId
	}
	upload := func(id *string, content []byte) (*awss3.UploadPartOutput, error) {
		return client.UploadPart(ctx, &awss3.UploadPartInput{
			Bucket: &bucket, Key: &key, UploadId: id, PartNumber: aws.Int32(1), Body: bytes.NewReader(content),
		})
	}
	complete := func(id, etag *string) error {
		_, err := client.CompleteMultipartUpload(ctx, &awss3.CompleteMultipartUploadInput{
			Bucket: &bucket, Key: &key, UploadId: id,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{{PartNumber: aws.Int32(1), ETag: etag}}},
		})
		return err
	}
	write := func(content []byte) {
		t.Helper()
		id := create()
		part, err := upload(id, content)
		if err != nil {
			t.Fatalf("UploadPart: %v", err)
		}
		if err := complete(id, part.ETag); err != nil {
			t.Fatalf("CompleteMultipartUpload: %v", err)
		}
	}

	stored := []byte("completed before replacement")
	write(stored)
	item := waitForObject(t, admin, bucket, key, func(item e2e.ObjectListItem) bool {
		return item.State == "stored" && item.Location.Filecoin
	})
	e2e.WaitForNoLiveTasks(t, ctx, admin, "upload_plan", "cache_evict")
	pending, empty := create(), create()
	content := []byte("completed after replacement")
	part, err := upload(pending, content)
	if err != nil {
		t.Fatalf("UploadPart before replacement: %v", err)
	}
	stopCacheHarness(t, harness)
	if err := os.RemoveAll(harness.CacheDir()); err != nil {
		t.Fatal(err)
	}
	if err := harness.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	client = harness.S3Client(systemtest.OwnerAccess, systemtest.OwnerSecret)
	wantNoSuchUpload := func(err error) {
		t.Helper()
		var apiErr smithy.APIError
		if !errors.As(err, &apiErr) || apiErr.ErrorCode() != "NoSuchUpload" {
			t.Fatalf("S3 error after replacement = %v, want NoSuchUpload", err)
		}
	}
	for _, id := range []*string{pending, empty} {
		_, err := client.ListParts(ctx, &awss3.ListPartsInput{Bucket: &bucket, Key: &key, UploadId: id})
		wantNoSuchUpload(err)
		_, err = upload(id, content)
		wantNoSuchUpload(err)
		wantNoSuchUpload(complete(id, part.ETag))
	}
	e2e.AssertS3Object(t, ctx, client, bucket, key, stored, sha256.Sum256(stored))
	write(content)
	e2e.AssertS3Object(t, ctx, client, bucket, key, content, sha256.Sum256(content))
	attrs, err := client.GetObjectAttributes(ctx, &awss3.GetObjectAttributesInput{
		Bucket: &bucket, Key: &key, VersionId: &item.CurrentVersionID, ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesObjectParts},
	})
	if err != nil || attrs.ObjectParts == nil || len(attrs.ObjectParts.Parts) != 1 ||
		aws.ToInt32(attrs.ObjectParts.Parts[0].PartNumber) != 1 || aws.ToInt64(attrs.ObjectParts.Parts[0].Size) != int64(len(stored)) {
		t.Fatalf("parts of completed version %s = %+v, err = %v", item.CurrentVersionID, attrs, err)
	}
}

// waitForObject waits until the admin object list shows key and ready accepts
// it.
func waitForObject(t *testing.T, admin *e2e.AdminClient, bucket, key string, ready func(e2e.ObjectListItem) bool) e2e.ObjectListItem {
	t.Helper()
	return e2e.Eventually(t, t.Context(), testwait.Timeout, key+" in the object list", func(ctx context.Context) (e2e.ObjectListItem, bool, error) {
		var list e2e.ObjectListResponse
		if _, err := admin.GetJSON(ctx, "/api/v1/buckets/"+url.PathEscape(bucket)+"/objects?prefix="+url.QueryEscape(key), &list); err != nil {
			return e2e.ObjectListItem{}, false, err
		}
		if len(list.Objects) != 1 {
			return e2e.ObjectListItem{}, false, nil
		}
		return list.Objects[0], ready(list.Objects[0]), nil
	})
}
