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
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/strahe/synaps3/internal/systemtest"
	"github.com/strahe/synaps3/internal/testwait"
	"github.com/strahe/synaps3/tests/testutil/e2e"
)

func TestSystemGoldenPath(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	harness, err := newSystemHarness(t, logger, systemtest.HarnessOptions{})
	if err != nil {
		t.Fatalf("NewHarness: %v", err)
	}
	closed := false
	t.Cleanup(func() {
		if closed {
			return
		}
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := harness.Close(closeCtx); err != nil {
			t.Errorf("Close harness: %v", err)
		}
	})

	admin := e2e.NewAdminClient(t, harness.AdminURL)
	admin.Login(t, t.Context(), systemtest.AdminUsername, systemtest.AdminPassword)
	credentials := admin.CreateS3User(t, t.Context())

	s3Client := e2e.NewUnixSocketS3Client(harness.S3SocketPath(), credentials.AccessKey, credentials.SecretKey)
	bucket, key := "system-golden", "objects/golden.bin"
	if _, err := s3Client.CreateBucket(t.Context(), &awss3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	waitForBucketReady(t, admin, bucket)
	content := bytes.Repeat([]byte("synaps3-system-golden\n"), 6000)
	checksum := sha256.Sum256(content)
	if _, err := s3Client.PutObject(t.Context(), &awss3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(content), ContentType: aws.String("application/octet-stream"),
	}, func(options *awss3.Options) {
		options.Retryer = aws.NopRetryer{}
	}); err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	e2e.AssertS3Object(t, t.Context(), s3Client, bucket, key, content, checksum)

	adminBody, err := admin.GetJSON(t.Context(), "/api/v1/buckets/"+bucket+"/objects/download?key="+url.QueryEscape(key), nil)
	if err != nil || adminBody != string(content) {
		t.Fatalf("Admin download: bytes=%d, error=%v", len(adminBody), err)
	}
	e2e.Eventually(t, t.Context(), testwait.Timeout, "client transfer metrics", func(ctx context.Context) (string, bool, error) {
		metrics, err := admin.GetJSON(ctx, "/metrics", nil)
		upload := fmt.Sprintf("synaps3_transfer_bytes_total{direction=\"upload\",scope=\"client\"} %d\n", len(content))
		download := fmt.Sprintf("synaps3_transfer_bytes_total{direction=\"download\",scope=\"client\"} %d\n", 2*len(content))
		return metrics, strings.Contains(metrics, upload) && strings.Contains(metrics, download), err
	})

	object := e2e.Eventually(t, t.Context(), 30*time.Second, "object to complete three-copy upload", func(ctx context.Context) (struct {
		VersionID string
		Snapshot  string
	}, bool, error,
	) {
		var list e2e.ObjectListResponse
		raw, err := admin.GetJSON(ctx, "/api/v1/buckets/"+bucket+"/objects?prefix="+url.QueryEscape(key), &list)
		if err != nil {
			return struct {
				VersionID string
				Snapshot  string
			}{Snapshot: raw}, false, err
		}
		if len(list.Objects) != 1 {
			return struct {
				VersionID string
				Snapshot  string
			}{Snapshot: raw}, false, nil
		}
		item := list.Objects[0]
		return struct {
			VersionID string
			Snapshot  string
		}{VersionID: item.CurrentVersionID, Snapshot: raw}, item.State == "stored" && item.Location.Filecoin, nil
	})

	provenancePath := "/api/v1/buckets/" + bucket + "/objects/provenance?version_id=" + url.QueryEscape(object.VersionID)
	provenance := e2e.Eventually(t, t.Context(), testwait.Timeout, "three readable committed copies", func(ctx context.Context) (e2e.ProvenanceResponse, bool, error) {
		var value e2e.ProvenanceResponse
		_, err := admin.GetJSON(ctx, provenancePath, &value)
		if err != nil {
			return value, false, err
		}
		if value.SuccessCopies != 3 || value.RequestedCopies != 3 || len(value.Copies) != 3 {
			return value, false, nil
		}
		for _, copy := range value.Copies {
			if copy.Status != "committed" || copy.ProviderID == "" || copy.DataSetID == "" || copy.PieceID == "" ||
				!strings.HasSuffix(copy.RetrievalURL, "/public/"+value.PieceCID) {
				return value, false, nil
			}
		}
		return value, true, nil
	})
	if provenance.State != "stored" {
		t.Fatalf("provenance state = %q, want stored", provenance.State)
	}

	e2e.Eventually(t, t.Context(), testwait.Timeout, "completed upload tasks", func(ctx context.Context) (string, bool, error) {
		var tasks e2e.TaskListResponse
		raw, err := admin.GetJSON(ctx, "/api/v1/tasks?scope=history&type=upload_plan&limit=100", &tasks)
		if err != nil {
			return raw, false, err
		}
		// Ingest is planned for the content, not for one version of it, and this
		// bucket holds exactly one object, so every plan task here is its plan.
		completed, failed := 0, 0
		for _, task := range tasks.Tasks {
			if task.SubjectType == nil || *task.SubjectType != "storage_content" {
				continue
			}
			switch task.Status {
			case "completed":
				completed++
			case "failed":
				failed++
			}
		}
		return raw, completed > 0 && failed == 0, nil
	})

	e2e.Eventually(t, t.Context(), testwait.Timeout, "automatic cache eviction", func(ctx context.Context) (string, bool, error) {
		var list e2e.ObjectListResponse
		raw, err := admin.GetJSON(ctx, "/api/v1/buckets/"+bucket+"/objects?prefix="+url.QueryEscape(key), &list)
		if err != nil {
			return raw, false, err
		}
		ready := len(list.Objects) == 1 && !list.Objects[0].Location.Cache && list.Objects[0].Location.Filecoin
		return raw, ready, nil
	})
	e2e.AssertS3Object(t, t.Context(), s3Client, bucket, key, content, checksum)

	e2e.Eventually(t, t.Context(), testwait.Timeout, "provider and dataset observability snapshots", func(ctx context.Context) (string, bool, error) {
		var providers e2e.ProviderObservationPage
		providerRaw, err := admin.GetJSON(ctx, "/api/v1/observability/providers?limit=20", &providers)
		if err != nil {
			return providerRaw, false, err
		}
		var dataSets e2e.DataSetObservationPage
		dataSetRaw, err := admin.GetJSON(ctx, "/api/v1/observability/data-sets?limit=20", &dataSets)
		if err != nil {
			return providerRaw + "\n" + dataSetRaw, false, err
		}
		// Every configured provider is observed; the bucket's three replicas
		// account for the data sets.
		return providerRaw + "\n" + dataSetRaw,
			providers.Summary.Available == systemtest.MemoryFilecoinProviders && dataSets.Summary.Available == 3, nil
	})
	e2e.WaitForNoLiveTasks(t, t.Context(), admin, "upload_plan", "cache_evict")
	if _, err := s3Client.DeleteObject(t.Context(), &awss3.DeleteObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), VersionId: aws.String(object.VersionID),
	}); err != nil {
		t.Fatalf("DeleteObject: %v", err)
	}
	e2e.Eventually(t, t.Context(), testwait.Timeout, "three removal batches and content cleanup complete", func(ctx context.Context) (string, bool, error) {
		var batches, cleanups e2e.TaskListResponse
		batchRaw, err := admin.GetJSON(ctx, "/api/v1/tasks?scope=history&type=storage_removal&limit=100", &batches)
		if err != nil {
			return batchRaw, false, err
		}
		cleanupRaw, err := admin.GetJSON(ctx, "/api/v1/tasks?scope=history&type=storage_cleanup&limit=100", &cleanups)
		if err != nil {
			return batchRaw + "\n" + cleanupRaw, false, err
		}
		completed := 0
		for _, batch := range batches.Tasks {
			if batch.Status == "completed" {
				completed++
			}
		}
		contentComplete := len(cleanups.Tasks) == 1 && cleanups.Tasks[0].Status == "completed"
		return batchRaw + "\n" + cleanupRaw, completed == 3 && contentComplete, nil
	})

	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := harness.Close(closeCtx); err != nil {
		t.Fatalf("Close harness: %v", err)
	}
	closed = true
}
