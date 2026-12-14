//go:build systemtest

package system_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"log/slog"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/strahe/synaps3/internal/systemtest"
	"github.com/strahe/synaps3/internal/testwait"
	"github.com/strahe/synaps3/tests/testutil/e2e"
)

// What leaves SynapS3 for an encrypted bucket is ciphertext, and every read
// through SynapS3 returns the object.
func TestSystemEncryptedBucket(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	harness, err := newSystemHarness(t, logger, systemtest.HarnessOptions{EncryptNewBuckets: true})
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

	var settings struct {
		RuntimeEncryptNewBuckets bool `json:"runtime_encrypt_new_buckets"`
	}
	if _, err := admin.GetJSON(t.Context(), "/api/v1/settings", &settings); err != nil || !settings.RuntimeEncryptNewBuckets {
		t.Fatalf("settings report encrypting new buckets = %t, err=%v", settings.RuntimeEncryptNewBuckets, err)
	}

	bucket, key := "system-encrypted", "objects/secret.bin"
	if _, err := s3Client.CreateBucket(t.Context(), &awss3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	waitForBucketReady(t, admin, bucket)
	var detail struct {
		Encrypted bool `json:"encrypted"`
	}
	if _, err := admin.GetJSON(t.Context(), "/api/v1/buckets/"+bucket, &detail); err != nil || !detail.Encrypted {
		t.Fatalf("bucket encrypted = %t, err=%v", detail.Encrypted, err)
	}
	var plain struct {
		Encrypted bool `json:"encrypted"`
	}
	admin.PostJSON(t, t.Context(), "/api/v1/buckets", map[string]any{
		"name": "system-not-encrypted", "owner_access_key": credentials.AccessKey, "encrypted": false,
	}, &plain)
	if plain.Encrypted {
		t.Fatal("a bucket created with encryption off is encrypted")
	}
	waitForBucketReady(t, admin, "system-not-encrypted")

	// The provider replicas of an encrypted bucket name its key; those of the
	// other bucket do not.
	keyed := map[string]string{}
	for id, metadata := range harness.Filecoin().DataSetMetadata() {
		groupKeyID, commitment := metadata["foc/gkid"], metadata["foc/kc"]
		switch metadata["bucket"] {
		case bucket:
			if groupKeyID == "" || commitment == "" {
				t.Fatalf("data set %s metadata = %v, want the bucket's key", id, metadata)
			}
			keyed[groupKeyID] = commitment
		default:
			if groupKeyID != "" || commitment != "" {
				t.Fatalf("data set %s metadata = %v, want no key", id, metadata)
			}
		}
	}
	if len(keyed) != 1 {
		t.Fatalf("encrypted bucket data sets name %d keys, want 1: %v", len(keyed), keyed)
	}

	line := []byte("synaps3-system-encrypted\n")
	content := bytes.Repeat(line, 25000)
	checksum := sha256.Sum256(content)
	if _, err := s3Client.PutObject(t.Context(), &awss3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(content),
	}, func(options *awss3.Options) {
		options.Retryer = aws.NopRetryer{}
	}); err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	e2e.AssertS3Object(t, t.Context(), s3Client, bucket, key, content, checksum)
	downloaded, err := admin.GetJSON(t.Context(), "/api/v1/buckets/"+bucket+"/objects/download?key="+url.QueryEscape(key), nil)
	if err != nil || downloaded != string(content) {
		t.Fatalf("Admin download: bytes=%d, error=%v", len(downloaded), err)
	}

	stored := waitForObject(t, admin, bucket, key, func(item e2e.ObjectListItem) bool {
		return !item.Location.Cache && item.Location.Filecoin
	})
	var provenance e2e.ProvenanceResponse
	if _, err := admin.GetJSON(t.Context(),
		"/api/v1/buckets/"+bucket+"/objects/provenance?version_id="+url.QueryEscape(stored.CurrentVersionID), &provenance); err != nil {
		t.Fatalf("provenance: %v", err)
	}
	piece, ok := harness.Filecoin().StoredPiece(provenance.PieceCID)
	if !ok {
		t.Fatalf("providers hold no piece %q", provenance.PieceCID)
	}
	if len(piece) <= len(content) || bytes.Contains(piece, line) {
		t.Fatalf("piece of %d bytes for an object of %d bytes is not ciphertext", len(piece), len(content))
	}

	// The cache copy is gone, so these read the piece back from a provider.
	e2e.AssertS3Object(t, t.Context(), s3Client, bucket, key, content, checksum)
	first, last := 262000, 263000
	ranged, err := readS3Object(t.Context(), s3Client, bucket, key, aws.String("bytes=262000-263000"))
	if err != nil || !bytes.Equal(ranged, content[first:last+1]) {
		t.Fatalf("ranged read = %d bytes, err=%v; want bytes %d-%d of the object", len(ranged), err, first, last)
	}

	if !harness.Filecoin().DamagePiece(provenance.PieceCID, len(piece)/2) {
		t.Fatal("could not damage the stored piece")
	}
	if damaged, err := readS3Object(t.Context(), s3Client, bucket, key, nil); err == nil {
		t.Fatalf("read of a damaged piece returned %d bytes without an error", len(damaged))
	}
	e2e.WaitForNoLiveTasks(t, t.Context(), admin, "upload_plan", "cache_evict")
}

func readS3Object(ctx context.Context, client *awss3.Client, bucket, key string, byteRange *string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, testwait.Timeout)
	defer cancel()
	output, err := client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Range: byteRange}, func(options *awss3.Options) {
		options.Retryer = aws.NopRetryer{}
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = output.Body.Close() }()
	return io.ReadAll(output.Body)
}
