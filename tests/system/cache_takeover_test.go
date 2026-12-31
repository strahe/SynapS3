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
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/systemtest"
	"github.com/strahe/synaps3/internal/testwait"
	"github.com/strahe/synaps3/tests/testutil/e2e"
)

func TestSystemCacheTakeover(t *testing.T) {
	for _, tt := range []struct {
		name             string
		keepIdentityFile bool
		encrypted        bool
	}{
		{name: "cache directory emptied"},
		{name: "contents removed, identity file kept", keepIdentityFile: true},
		{name: "encrypted bucket", encrypted: true},
	} {
		t.Run(tt.name, func(t *testing.T) { testSystemCacheTakeover(t, tt.keepIdentityFile, tt.encrypted) })
	}
}

func testSystemCacheTakeover(t *testing.T, keepIdentityFile, encrypted bool) {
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
	credentials := admin.CreateS3User(t, ctx)
	s3Client := e2e.NewUnixSocketS3Client(harness.S3SocketPath(), credentials.AccessKey, credentials.SecretKey)
	bucket := "system-cache-takeover"
	if _, err := s3Client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	waitForBucketReady(t, admin, bucket)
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

	stop := func() {
		t.Helper()
		stopCtx, cancel := context.WithTimeout(ctx, testwait.Timeout)
		defer cancel()
		if err := harness.Stop(stopCtx); err != nil {
			t.Fatalf("Stop: %v", err)
		}
	}
	stop()
	const identityFile = ".synaps3-cache-id"
	entries, err := os.ReadDir(harness.CacheDir())
	if err != nil {
		t.Fatal(err)
	}
	kept := false
	for _, entry := range entries {
		if keepIdentityFile && entry.Name() == identityFile {
			kept = true
			continue
		}
		if err := os.RemoveAll(filepath.Join(harness.CacheDir(), entry.Name())); err != nil {
			t.Fatal(err)
		}
	}
	if kept != keepIdentityFile {
		t.Fatalf("identity file kept = %t, want %t", kept, keepIdentityFile)
	}

	if err := harness.Start(ctx); !errors.Is(err, repository.ErrCacheMissing) {
		t.Fatalf("Start with the lost cache: %v, want %v", err, repository.ErrCacheMissing)
	}
	var report *repository.CacheLossReport
	applied, err := harness.TakeOverCache(ctx, func(lost *repository.CacheLossReport) (bool, error) {
		report = lost
		return true, nil
	})
	if err != nil || !applied {
		t.Fatalf("TakeOverCache = %t, %v", applied, err)
	}
	if len(report.Versions) != len(versions) || len(report.Uploads) != 0 {
		t.Fatalf("loss report = %+v, want only %v", report, versions)
	}
	for _, v := range report.Versions {
		if v.Bucket != bucket || versions[v.Key] != v.VersionID {
			t.Fatalf("unexpected lost version: %+v", v)
		}
	}
	start := func() {
		t.Helper()
		if err := harness.Start(ctx); err != nil {
			t.Fatalf("Start after takeover: %v", err)
		}
		admin = e2e.NewAdminClient(t, harness.AdminURL)
		admin.Login(t, ctx, systemtest.AdminUsername, systemtest.AdminPassword)
		s3Client = e2e.NewUnixSocketS3Client(harness.S3SocketPath(), credentials.AccessKey, credentials.SecretKey)
	}
	start()
	e2e.AssertS3Object(t, ctx, s3Client, bucket, storedKey, storedContent, sha256.Sum256(storedContent))
	e2e.AssertS3Object(t, ctx, s3Client, bucket, emptyKey, nil, sha256.Sum256(nil))
	assertUnavailable := func(key string) {
		t.Helper()
		_, err := readS3Object(ctx, s3Client, bucket, key, nil)
		var responseErr *smithyhttp.ResponseError
		var apiErr smithy.APIError
		if !errors.As(err, &responseErr) || responseErr.HTTPStatusCode() != http.StatusInternalServerError ||
			!errors.As(err, &apiErr) || apiErr.ErrorCode() != "InternalError" {
			t.Fatalf("GetObject %s after takeover: %v, want 500 InternalError", key, err)
		}
		item := waitForObject(t, admin, bucket, key, func(e2e.ObjectListItem) bool { return true })
		if item.CurrentVersionID != versions[key] || item.Status != "unavailable" {
			t.Fatalf("%s after takeover = %+v, want original version unavailable", key, item)
		}
	}
	assertUnavailable(lostKey)
	put("replacement.bin", lostContent)
	harness.HoldUploadPlanning(false)
	waitForObject(t, admin, bucket, "replacement.bin", func(item e2e.ObjectListItem) bool {
		return item.State == "stored" && !item.Location.Cache
	})
	e2e.WaitForNoLiveTasks(t, ctx, admin, "upload_plan", "cache_evict")
	if !encrypted {
		e2e.AssertS3Object(t, ctx, s3Client, bucket, lostKey, lostContent, sha256.Sum256(lostContent))
		return
	}

	var cancelled e2e.TaskListResponse
	if _, err := admin.GetJSON(ctx, "/api/v1/tasks?scope=history&type=upload_plan&status=cancelled", &cancelled); err != nil || len(cancelled.Tasks) != 1 {
		t.Errorf("cancelled upload plans = %+v, err = %v, want one", cancelled.Tasks, err)
	}
	stop()
	start()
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
