package synapse

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ipfs/go-cid"
	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/piece"
	"github.com/strahe/synapse-go/spregistry"
	"github.com/strahe/synapse-go/storage"
)

func providerReply(t *testing.T, code int, body string) *dataSetTargetAdapter {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(code)
		_, _ = fmt.Fprint(w, body)
	}))
	t.Cleanup(server.Close)
	return testDataSetTarget(t, server.URL, server.Client())
}

func TestCommitStatusDistinguishesUnreadableAndMismatchedReceipts(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name     string
		body     string
		mismatch bool
	}{
		{"truncated", `{"txHash":`, false},
		{"wrong field type", `{"pieceCount":"two"}`, false},
		{"invalid piece ID", fmt.Sprintf(`{"txHash":%q,"confirmedPieceIds":[-1]}`, testCreateDataSetTxHash), false},
		{"different transaction", `{"txHash":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`, true},
		{"nonconsecutive pieces", fmt.Sprintf(`{"txHash":%q,"dataSetId":202,"txStatus":"confirmed","pieceCount":2,"addMessageOk":true,"piecesAdded":true,"confirmedPieceIds":[40,42]}`, testCreateDataSetTxHash), true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			target := providerReply(t, http.StatusOK, tt.body)
			_, err := target.GetCommitStatus(t.Context(), target.ServiceURL()+"/pdp/data-sets/202/pieces/added/"+testCreateDataSetTxHash)
			if !errors.Is(err, pdp.ErrInvalidStatus) || IsPDPStatusMismatch(err) != tt.mismatch {
				t.Fatalf("status error = %v, want invalid status with mismatch=%t", err, tt.mismatch)
			}
		})
	}
}

func TestCommitSubmissionTimeoutIsNotARefusal(t *testing.T) {
	t.Parallel()
	info, err := piece.CalculateFromBytes(make([]byte, 127))
	if err != nil {
		t.Fatal(err)
	}
	req := storage.CommitRequest{Pieces: []storage.PieceInput{{PieceCID: info.CIDv2}}, ExtraData: []byte{1}}
	for _, tt := range []struct {
		code int
		want CommitRejection
	}{
		{http.StatusRequestTimeout, CommitNotRejected},
		{http.StatusBadRequest, CommitRejectedByProvider},
	} {
		t.Run(http.StatusText(tt.code), func(t *testing.T) {
			_, err := providerReply(t, tt.code, "").SubmitCommit(t.Context(), req)
			response, ok := errors.AsType[*pdp.HTTPError](err)
			if !ok || response.StatusCode != tt.code || ClassifyCommitRejection(err) != tt.want {
				t.Fatalf("submit error = %v, want HTTP %d with disposition %d", err, tt.code, tt.want)
			}
		})
	}
}

func TestClassifyCommitRejection(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		err  error
		want CommitRejection
	}{
		{name: "piece dropped", err: &pdp.HTTPError{StatusCode: http.StatusBadRequest}, want: CommitRejectedByProvider},
		{name: "rate limited", err: &ProviderUnavailableError{Cause: &pdp.HTTPError{StatusCode: http.StatusTooManyRequests}}, want: CommitRejectedByProvider},
		{name: "data set unknown", err: &pdp.HTTPError{StatusCode: http.StatusNotFound}, want: CommitRejectedDataSetUnavailable},
		{name: "data set terminated", err: &pdp.HTTPError{StatusCode: http.StatusConflict}, want: CommitRejectedDataSetUnavailable},
		{name: "server error", err: &pdp.HTTPError{StatusCode: http.StatusInternalServerError}, want: CommitNotRejected},
		{name: "timeout", err: context.DeadlineExceeded, want: CommitNotRejected},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := ClassifyCommitRejection(tt.err); got != tt.want {
				t.Fatalf("ClassifyCommitRejection(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

func TestPullMissingPieceIsNotAConfirmedFailure(t *testing.T) {
	t.Parallel()
	info, err := piece.CalculateFromBytes(make([]byte, 127))
	if err != nil {
		t.Fatal(err)
	}
	req := storage.PullRequest{
		Pieces: []cid.Cid{info.CIDv2}, ExtraData: []byte{1},
		From: func(c cid.Cid) string { return "https://source.example/download/" + c.String() },
	}
	for _, status := range []string{"complete", "failed"} {
		target := providerReply(t, http.StatusOK, fmt.Sprintf(`{"status":%q,"pieces":[]}`, status))
		_, err := target.SubmitPull(t.Context(), req)
		if !errors.Is(err, pdp.ErrInvalidStatus) || ClassifyPullError(err) != PullErrorUnknown {
			t.Fatalf("missing piece in %s response = %v, want an unknown outcome", status, err)
		}
	}
	target := providerReply(t, http.StatusOK, fmt.Sprintf(`{"status":"failed","pieces":[{"pieceCid":%q,"status":"failed"}]}`, info.CIDv2))
	result, err := target.SubmitPull(t.Context(), req)
	if err != nil || result == nil || len(result.Pieces) != 1 || result.Pieces[0].Status != storage.PullStatusFailed {
		t.Fatalf("reported piece failure = %#v, %v", result, err)
	}
}

func TestClassifyPullError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		want PullErrorDisposition
	}{
		{name: "provider failed", err: fmt.Errorf("pull: %w", pdp.ErrPullFailed), want: PullErrorTerminal},
		{name: "invalid request", err: fmt.Errorf("pull: %w", storage.ErrInvalidArgument), want: PullErrorTerminal},
		{name: "bad request", err: &pdp.HTTPError{StatusCode: http.StatusBadRequest}, want: PullErrorTerminal},
		{name: "not found", err: &pdp.HTTPError{StatusCode: http.StatusNotFound}, want: PullErrorTerminal},
		{name: "request timeout", err: &pdp.HTTPError{StatusCode: http.StatusRequestTimeout}, want: PullErrorRetryable},
		{name: "too early", err: &pdp.HTTPError{StatusCode: http.StatusTooEarly}, want: PullErrorRetryable},
		{name: "rate limited", err: &pdp.HTTPError{StatusCode: http.StatusTooManyRequests}, want: PullErrorRetryable},
		{name: "server error", err: &pdp.HTTPError{StatusCode: http.StatusBadGateway}, want: PullErrorRetryable},
		{name: "network error", err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection reset")}, want: PullErrorRetryable},
		{name: "caller cancelled", err: context.Canceled, want: PullErrorRetryable},
		{name: "caller deadline", err: context.DeadlineExceeded, want: PullErrorRetryable},
		{name: "normalized provider unavailable", err: &ProviderUnavailableError{Cause: errors.New("offline")}, want: PullErrorRetryable},
		{name: "unknown", err: errors.New("new sdk error"), want: PullErrorUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := ClassifyPullError(tt.err); got != tt.want {
				t.Fatalf("ClassifyPullError(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

func TestNormalizeSelectUploadTargetsError(t *testing.T) {
	t.Parallel()

	for _, selectionErr := range []error{
		storage.ErrInsufficientUploadContexts,
		storage.ErrNoHealthyProviders,
		storage.ErrNoEndorsedProvider,
		storage.ErrEndorsementsNotConfigured,
	} {
		t.Run(selectionErr.Error(), func(t *testing.T) {
			t.Parallel()
			got := normalizeSelectUploadTargetsError(fmt.Errorf("select targets: %w", selectionErr))
			if !IsNoProviderCandidates(got) {
				t.Fatalf("error = %T %v, want NoProviderCandidatesError", got, got)
			}
		})
	}

	legacyText := errors.New("storage.Service.CreateContexts: storage.ServiceResolver.ResolveUploadContexts: no remaining providers")
	if got := normalizeSelectUploadTargetsError(legacyText); IsNoProviderCandidates(got) {
		t.Fatalf("legacy string = %T %v, must remain unclassified", got, got)
	}
}

func TestNormalizeOpenDataSetTargetErrorUsesTypedLifecycleError(t *testing.T) {
	t.Parallel()

	got := normalizeOpenDataSetTargetError(context.Background(), fmt.Errorf("open data set: %w", storage.ErrDataSetUnavailable))
	if !IsDataSetServiceEnded(got) {
		t.Fatalf("error = %T %v, want DataSetServiceEndedError", got, got)
	}
	if !errors.Is(got, storage.ErrDataSetUnavailable) {
		t.Fatalf("error = %T %v, want wrapped ErrDataSetUnavailable", got, got)
	}
}

func TestNormalizeOpenTargetErrorsUseTypedProviderNotFound(t *testing.T) {
	t.Parallel()

	for name, normalize := range map[string]func(context.Context, error) error{
		"provider": normalizeOpenProviderTargetError,
		"data set": normalizeOpenDataSetTargetError,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got := normalize(context.Background(), fmt.Errorf("open target: %w", spregistry.ErrNotFound))
			if !IsProviderUnavailable(got) {
				t.Fatalf("error = %T %v, want ProviderUnavailableError", got, got)
			}
		})
	}
}

func TestNormalizeOpenDataSetTargetErrorPreservesInvalidArgument(t *testing.T) {
	t.Parallel()

	invalid := fmt.Errorf("provider mismatch: %w", storage.ErrInvalidArgument)
	got := normalizeOpenDataSetTargetError(context.Background(), invalid)
	if !errors.Is(got, storage.ErrInvalidArgument) || IsProviderUnavailable(got) || IsDataSetServiceEnded(got) {
		t.Fatalf("error = %T %v, want ordinary ErrInvalidArgument", got, got)
	}
}

func TestKnownTargetNetworkErrorsAreProviderUnavailable(t *testing.T) {
	t.Parallel()

	rpcFailure := &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", IsNotFound: true}}
	if got := normalizeOpenDataSetTargetError(context.Background(), rpcFailure); !IsProviderUnavailable(got) {
		t.Fatalf("open data set RPC error = %T %v, want ProviderUnavailableError", got, got)
	}
	if got := NormalizeProviderOperationError(context.Background(), rpcFailure); !IsProviderUnavailable(got) {
		t.Fatalf("provider endpoint error = %T %v, want ProviderUnavailableError", got, got)
	}
	for _, status := range []int{400, 401, 403, 429, 500, 503} {
		cause := &pdp.HTTPError{Method: http.MethodPost, URL: "https://provider.example/pdp/data-sets", StatusCode: status}
		got := NormalizeProviderOperationError(context.Background(), fmt.Errorf("provider request: %w", cause))
		if IsProviderUnavailable(got) != (status == 429 || status >= 500) {
			t.Fatalf("provider HTTP %d classification = %T %v", status, got, got)
		}
		response, ok := errors.AsType[*pdp.HTTPError](got)
		if !ok || response != cause || !errors.Is(got, cause) {
			t.Fatalf("provider HTTP %d evidence lost: %T %v", status, got, got)
		}
	}
	if got := IsProviderUnavailable(rpcFailure); got {
		t.Fatal("raw network error must not bypass adapter classification")
	}
}

func TestNormalizeProviderOperationErrorDistinguishesCallerAndClientTimeouts(t *testing.T) {
	t.Parallel()

	if got := NormalizeProviderOperationError(context.Background(), context.DeadlineExceeded); !IsProviderUnavailable(got) {
		t.Fatalf("client timeout = %T %v, want ProviderUnavailableError", got, got)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got := NormalizeProviderOperationError(ctx, context.Canceled)
	if !errors.Is(got, context.Canceled) || IsProviderUnavailable(got) {
		t.Fatalf("caller cancellation = %T %v, want unclassified context cancellation", got, got)
	}

	ctx, cancel = context.WithTimeout(context.Background(), 0)
	defer cancel()
	<-ctx.Done()
	got = NormalizeProviderOperationError(ctx, context.DeadlineExceeded)
	if !errors.Is(got, context.DeadlineExceeded) || IsProviderUnavailable(got) {
		t.Fatalf("caller deadline = %T %v, want unclassified context deadline", got, got)
	}
}
