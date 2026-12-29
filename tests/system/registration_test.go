//go:build systemtest

package system_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"golang.org/x/sync/errgroup"

	"github.com/strahe/synaps3/internal/config"
	"github.com/strahe/synaps3/internal/systemtest"
	"github.com/strahe/synaps3/internal/testwait"
	"github.com/strahe/synaps3/tests/testutil/e2e"
)

func TestSystemSmallObjectsRegisterTogether(t *testing.T) {
	const objects = 12

	const maxPieces = 4
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	wait, pieces := 30*time.Minute, maxPieces
	harness, err := newSystemHarness(t, logger, systemtest.HarnessOptions{CommitMaxWait: &wait, CommitMaxPieces: &pieces})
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

	admin := e2e.NewAdminClient(t, harness.AdminURL)
	admin.Login(t, t.Context(), systemtest.AdminUsername, systemtest.AdminPassword)
	credentials := admin.CreateS3User(t, t.Context())
	s3Client := e2e.NewUnixSocketS3Client(harness.S3SocketPath(), credentials.AccessKey, credentials.SecretKey)
	bucket := "system-registration"
	if _, err := s3Client.CreateBucket(t.Context(), &awss3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	waitForBucketReady(t, admin, bucket)

	filecoin := harness.Filecoin()
	filecoin.SetFunding(systemtest.StorageFunding{BatchDeposit: 1})
	contentFor := func(i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("synaps3-registration-%02d\n", i)), 2000)
	}
	group, ctx := errgroup.WithContext(t.Context())
	for i := range objects {
		group.Go(func() error {
			content := contentFor(i)
			_, err := s3Client.PutObject(ctx, &awss3.PutObjectInput{
				Bucket: aws.String(bucket), Key: aws.String(fmt.Sprintf("objects/%02d.bin", i)), Body: bytes.NewReader(content),
			})
			return err
		})
	}
	if err := group.Wait(); err != nil {
		t.Fatalf("PutObject: %v", err)
	}

	waiting := e2e.Eventually(t, t.Context(), testwait.Timeout, "a full batch to wait for funding", func(ctx context.Context) (e2e.TaskItem, bool, error) {
		var page e2e.TaskListResponse
		_, err := admin.GetJSON(ctx, "/api/v1/tasks?scope=work&type=storage_commit", &page)
		for _, task := range page.Tasks {
			if task.WaitReason != nil && *task.WaitReason == "funding" {
				return task, true, err
			}
		}
		return e2e.TaskItem{}, false, err
	})
	calls := filecoin.Calls()
	if waiting.RetryCount != 0 || calls.Commits != 0 || len(calls.LastBatchSizes) != maxPieces {
		t.Fatalf("expected a full batch to wait without retries or submissions: %+v, %+v", waiting, calls)
	}
	size := uint64(len(contentFor(0)))
	for _, quoted := range calls.LastBatchSizes {
		if quoted != size {
			t.Fatalf("batch quote = %v, want %d bytes per piece", calls.LastBatchSizes, size)
		}
	}
	filecoin.SetFunding(systemtest.StorageFunding{})

	e2e.Eventually(t, t.Context(), 60*time.Second, "every object stored on Filecoin", func(ctx context.Context) (string, bool, error) {
		var list e2e.ObjectListResponse
		raw, err := admin.GetJSON(ctx, "/api/v1/buckets/"+bucket+"/objects?limit=100", &list)
		if err != nil {
			return raw, false, err
		}
		stored := 0
		for _, item := range list.Objects {
			if item.State == "stored" && item.Location.Filecoin {
				stored++
			}
		}
		return raw, stored == objects, nil
	})

	copies := 0
	for i := range objects {
		var list e2e.ObjectListResponse
		key := fmt.Sprintf("objects/%02d.bin", i)
		if _, err := admin.GetJSON(t.Context(), "/api/v1/buckets/"+bucket+"/objects?prefix="+url.QueryEscape(key), &list); err != nil || len(list.Objects) != 1 {
			t.Fatalf("list %s: %v", key, err)
		}
		var provenance e2e.ProvenanceResponse
		path := "/api/v1/buckets/" + bucket + "/objects/provenance?version_id=" + url.QueryEscape(list.Objects[0].CurrentVersionID)
		if _, err := admin.GetJSON(t.Context(), path, &provenance); err != nil {
			t.Fatalf("provenance %s: %v", key, err)
		}
		for _, copy := range provenance.Copies {
			if copy.Status != "committed" || copy.PieceID == "" {
				t.Fatalf("%s copy = %#v, want committed", key, copy)
			}
			copies++
		}
	}
	if copies != objects*config.DefaultFilecoinCopies {
		t.Fatalf("committed copies = %d, want %d", copies, objects*config.DefaultFilecoinCopies)
	}

	// Uploads and Pull replicas share the same batching policy.
	var page struct {
		Batches []struct {
			MemberCount int `json:"member_count"`
		} `json:"batches"`
	}
	raw, err := admin.GetJSON(t.Context(), "/api/v1/commit-batches?status=confirmed&limit=100", &page)
	if err != nil {
		t.Fatalf("list confirmed batches: %v\n%s", err, raw)
	}
	if len(page.Batches) != copies/maxPieces {
		t.Fatalf("confirmed batches = %d for %d copies, want %d full batches:\n%s", len(page.Batches), copies, copies/maxPieces, raw)
	}
	for _, batch := range page.Batches {
		if batch.MemberCount != maxPieces {
			t.Fatalf("confirmed batch members = %d, want %d:\n%s", batch.MemberCount, maxPieces, raw)
		}
	}
}

func TestSystemManualSealBypassesLongCollectionWindow(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	wait := 30 * time.Minute
	harness, err := newSystemHarness(t, logger, systemtest.HarnessOptions{CommitMaxWait: &wait})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := harness.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	admin := e2e.NewAdminClient(t, harness.AdminURL)
	admin.Login(t, t.Context(), systemtest.AdminUsername, systemtest.AdminPassword)
	credentials := admin.CreateS3User(t, t.Context())
	client := e2e.NewUnixSocketS3Client(harness.S3SocketPath(), credentials.AccessKey, credentials.SecretKey)
	for _, bucket := range []string{"manual-registration-a", "manual-registration-b"} {
		if _, err := client.CreateBucket(t.Context(), &awss3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
			t.Fatal(err)
		}
		waitForBucketReady(t, admin, bucket)
		if _, err := client.PutObject(t.Context(), &awss3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("manual.bin"), Body: bytes.NewReader(bytes.Repeat([]byte(bucket), 8000))}); err != nil {
			t.Fatal(err)
		}
	}
	type batch struct {
		ID          string     `json:"request_id"`
		Status      string     `json:"status"`
		Bucket      string     `json:"bucket_name"`
		CanSeal     bool       `json:"can_seal"`
		MemberCount int        `json:"member_count"`
		Deadline    *time.Time `json:"collection_deadline"`
	}
	for range 2 * config.DefaultFilecoinCopies {
		ready := e2e.Eventually(t, t.Context(), testwait.Timeout, "a batch waiting for manual sealing", func(ctx context.Context) (batch, bool, error) {
			var page struct {
				Batches []batch `json:"batches"`
			}
			_, err := admin.GetJSON(ctx, "/api/v1/commit-batches?status=collecting", &page)
			for _, item := range page.Batches {
				if item.CanSeal {
					return item, true, err
				}
			}
			return batch{}, false, err
		})
		if ready.Deadline == nil || ready.Deadline.Before(time.Now().Add(29*time.Minute)) || ready.MemberCount != 1 {
			t.Fatalf("collection policy = %#v", ready)
		}
		path := "/api/v1/commit-batches/" + url.PathEscape(ready.ID)
		for range 2 {
			var accepted batch
			if _, err := admin.DoJSON(t.Context(), http.MethodPost, path+"/seal", nil, &accepted); err != nil {
				t.Fatal(err)
			}
			if accepted.ID != ready.ID {
				t.Fatalf("seal returned a different batch: %#v", accepted)
			}
		}
		// A seal requested during a running collection pass can wait for the next 30-second poll.
		e2e.Eventually(t, t.Context(), 60*time.Second, "manual batch confirmation", func(ctx context.Context) (string, bool, error) {
			var current batch
			raw, err := admin.GetJSON(ctx, path, &current)
			return raw, current.Status == "confirmed" && !current.CanSeal && current.MemberCount == 1, err
		})
	}
	var page struct {
		Batches []batch `json:"batches"`
	}
	if _, err := admin.GetJSON(t.Context(), "/api/v1/commit-batches?status=confirmed", &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Batches) != 2*config.DefaultFilecoinCopies {
		t.Fatalf("confirmed batches = %d", len(page.Batches))
	}
	for _, bucket := range []string{"manual-registration-a", "manual-registration-b"} {
		e2e.Eventually(t, t.Context(), testwait.Timeout, "stored object after manual sealing", func(ctx context.Context) (string, bool, error) {
			var list e2e.ObjectListResponse
			raw, err := admin.GetJSON(ctx, "/api/v1/buckets/"+bucket+"/objects", &list)
			return raw, len(list.Objects) == 1 && list.Objects[0].State == "stored" && list.Objects[0].Location.Filecoin, err
		})
	}
}
