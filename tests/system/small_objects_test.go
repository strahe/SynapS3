//go:build systemtest

package system_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/strahe/synaps3/internal/systemtest"
	"github.com/strahe/synaps3/tests/testutil/e2e"
)

func TestSystemSmallObjectStorage(t *testing.T) {
	t.Run("plain", func(t *testing.T) { testSystemSmallObjectStorage(t, false) })
	t.Run("encrypted", func(t *testing.T) { testSystemSmallObjectStorage(t, true) })
}

func testSystemSmallObjectStorage(t *testing.T, encrypted bool) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	harness, err := newSystemHarness(t, logger, systemtest.HarnessOptions{EncryptNewBuckets: encrypted})
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := harness.Close(closeCtx); err != nil {
			t.Errorf("Close harness: %v", err)
		}
	})
	ctx := t.Context()
	admin := e2e.NewAdminClient(t, harness.AdminURL)
	admin.Login(t, ctx, systemtest.AdminUsername, systemtest.AdminPassword)
	credentials := admin.CreateS3User(t, ctx)
	s3Client := e2e.NewUnixSocketS3Client(harness.S3SocketPath(), credentials.AccessKey, credentials.SecretKey)
	bucket := "system-small-objects"
	if _, err := s3Client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	waitForBucketReady(t, admin, bucket)
	objects := "/api/v1/buckets/" + bucket + "/objects"

	for _, size := range []int{0, 1, 126, 127} {
		t.Run(fmt.Sprintf("%d bytes", size), func(t *testing.T) {
			key := fmt.Sprintf("small/%d.bin", size)
			content := bytes.Repeat([]byte("s"), size)
			var uploaded struct {
				VersionID string `json:"version_id"`
				Size      int64  `json:"size"`
			}
			if raw, err := admin.PostBody(ctx, objects+"/upload?key="+url.QueryEscape(key), "application/octet-stream", content, &uploaded); err != nil {
				t.Fatalf("Admin upload: %v: %s", err, raw)
			}
			if uploaded.VersionID == "" || uploaded.Size != int64(size) {
				t.Fatalf("Admin upload result = %+v, want a version of %d bytes", uploaded, size)
			}

			downloaded, err := admin.GetJSON(ctx, objects+"/download?key="+url.QueryEscape(key), nil)
			if err != nil || downloaded != string(content) {
				t.Fatalf("Admin download: bytes=%d, error=%v", len(downloaded), err)
			}
			e2e.AssertS3Object(t, ctx, s3Client, bucket, key, content, sha256.Sum256(content))

			item := waitForObject(t, admin, bucket, key, func(item e2e.ObjectListItem) bool {
				return size == 0 || (item.State == "stored" && item.Location.Filecoin && !item.Location.Cache)
			})
			var provenance e2e.ProvenanceResponse
			if raw, err := admin.GetJSON(ctx, objects+"/provenance?version_id="+url.QueryEscape(uploaded.VersionID), &provenance); err != nil {
				t.Fatalf("provenance: %v: %s", err, raw)
			}
			if item.Status != "success" || provenance.Status != "success" || item.State != provenance.State {
				t.Fatalf("object = %+v, provenance = %+v", item, provenance)
			}
			if size == 0 {
				if item.State != "empty" || item.Location != (e2e.ObjectLocation{}) || provenance.RequestedCopies != 0 || len(provenance.Copies) != 0 {
					t.Fatalf("empty object = %+v, provenance = %+v", item, provenance)
				}
				return
			}
			if provenance.SuccessCopies == 0 || provenance.SuccessCopies != provenance.RequestedCopies {
				t.Fatalf("committed copies = %d, requested = %d", provenance.SuccessCopies, provenance.RequestedCopies)
			}
			piece, ok := harness.Filecoin().StoredPiece(provenance.PieceCID)
			if !ok || encrypted && len(piece) <= size || !encrypted && !bytes.Equal(piece, content) {
				t.Fatalf("stored piece length = %d, object length = %d, encrypted = %t", len(piece), size, encrypted)
			}
			e2e.AssertS3Object(t, ctx, s3Client, bucket, key, content, sha256.Sum256(content))
		})
	}
	e2e.WaitForNoLiveTasks(t, ctx, admin, "upload_plan", "cache_evict")
}
