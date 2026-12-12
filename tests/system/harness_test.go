//go:build systemtest

package system_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/strahe/synaps3/internal/systemtest"
	"github.com/strahe/synaps3/tests/testutil/e2e"
)

func newSystemHarness(t *testing.T, logger *slog.Logger, options systemtest.HarnessOptions) (*systemtest.Harness, error) {
	t.Helper()
	return systemtest.NewHarness(t.Context(), logger, options)
}

func waitForBucketReady(t *testing.T, admin *e2e.AdminClient, bucket string) {
	t.Helper()
	e2e.Eventually(t, t.Context(), 60*time.Second, "bucket ready for uploads", func(ctx context.Context) (string, bool, error) {
		var detail struct {
			Status string `json:"status"`
		}
		_, err := admin.GetJSON(ctx, "/api/v1/buckets/"+url.PathEscape(bucket), &detail)
		return detail.Status, detail.Status == "ready", err
	})
}

func matrixSignRequest(t *testing.T, request *http.Request, payloadHash string) {
	t.Helper()
	request.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if err := v4.NewSigner().SignHTTP(request.Context(), aws.Credentials{AccessKeyID: systemtest.OwnerAccess, SecretAccessKey: systemtest.OwnerSecret}, request, payloadHash, "s3", "us-east-1", time.Now()); err != nil {
		t.Fatal(err)
	}
}
