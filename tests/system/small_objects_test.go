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

func TestSystemSmallObjectsStayInTheDatabase(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	harness, err := newSystemHarness(t, logger, systemtest.HarnessOptions{})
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

	for _, size := range []int{0, 1, 126} {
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

			var list e2e.ObjectListResponse
			if raw, err := admin.GetJSON(ctx, objects+"?prefix="+url.QueryEscape(key), &list); err != nil || len(list.Objects) != 1 {
				t.Fatalf("object list = %s, error=%v; want one object", raw, err)
			}
			item := list.Objects[0]
			if item.State != "database" || item.Status != "success" || item.Location != (e2e.ObjectLocation{Database: true}) {
				t.Fatalf("object = state:%s status:%s location:%+v, want it reported in the database", item.State, item.Status, item.Location)
			}

			var provenance e2e.ProvenanceResponse
			if raw, err := admin.GetJSON(ctx, objects+"/provenance?version_id="+url.QueryEscape(uploaded.VersionID), &provenance); err != nil {
				t.Fatalf("provenance: %v: %s", err, raw)
			}
			if provenance.State != "database" || provenance.Status != "success" ||
				provenance.RequestedCopies != 0 || provenance.SuccessCopies != 0 || len(provenance.Copies) != 0 {
				t.Fatalf("provenance = %+v, want no replicas for an object in the database", provenance)
			}
		})
	}
}
