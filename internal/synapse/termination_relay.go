package synapse

import (
	"context"
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/signer"
	"github.com/strahe/synapse-go/storage"
)

type relaySubmitter func(context.Context, TerminationTarget, *storage.TerminateServiceOptions) (*storage.TerminateServiceSubmission, error)

// ConfigureTerminationRelay gives the worker sole control of relay retries.
// This SDK context can sign a provider request but has no wallet transactor.
func (s *StorageServiceAdapter) ConfigureTerminationRelay(wallet signer.StorageSigner, reader storage.FWSSDataSetReader) {
	s.submitRelay = func(ctx context.Context, target TerminationTarget, opts *storage.TerminateServiceOptions) (*storage.TerminateServiceSubmission, error) {
		resolved, err := s.resolveTerminationProvider(ctx, target)
		if err != nil {
			return nil, unsentTermination(err, ErrTerminationNotSent)
		}
		client := *s.terminationHTTPClient()
		transport := &relayTransport{RoundTripper: client.Transport}
		client.Transport = transport
		provider, err := pdp.New(resolved.ServiceURL(), pdp.WithHTTPClient(&client), pdp.WithMaxRetries(0))
		if err != nil {
			return nil, unsentTermination(err, ErrTerminationNotSent)
		}
		ref, _ := resolved.DataSetRef()
		bound, err := storage.NewDataSetContext(resolved.GetProviderInfo(), provider, wallet, ref,
			storage.WithPayer(s.identity.Payer), storage.WithChainID(s.identity.ChainID),
			storage.WithRecordKeeper(s.identity.RecordKeeper), storage.WithFWSSDataSetReader(reader),
			storage.WithPaymentStateReader(s.payments, s.terminationChain, s.paymentToken))
		if err != nil {
			return nil, unsentTermination(err, ErrTerminationNotSent)
		}
		sub, err := bound.SubmitTerminateService(ctx, opts)
		if err != nil && !transport.retryAt.IsZero() {
			err = &relayBackoff{cause: err, until: transport.retryAt}
		}
		return sub, err
	}
}

// The SDK maps a 503 to a service error without its response headers.
// A transport belongs to one submission and never changes the shared client.
type relayTransport struct {
	http.RoundTripper
	retryAt time.Time
}

func (t *relayTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.RoundTripper
	if base == nil {
		base = http.DefaultTransport
	}
	resp, err := base.RoundTrip(req)
	if err == nil && (resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable) {
		t.retryAt = retryAfterDeadline(resp.Header.Get("Retry-After"), time.Now().UTC())
	}
	return resp, err
}

func retryAfterDeadline(header string, now time.Time) time.Time {
	value := strings.TrimSpace(header)
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil || errors.Is(err, strconv.ErrRange) {
		if seconds > 0 {
			return now.Add(time.Duration(min(seconds, math.MaxInt64/int64(time.Second))) * time.Second)
		}
	} else if until, err := http.ParseTime(value); err == nil && until.After(now) {
		return until.UTC()
	}
	return time.Time{}
}

type relayBackoff struct {
	cause error
	until time.Time
}

func (e *relayBackoff) Error() string { return e.cause.Error() }
func (e *relayBackoff) Unwrap() error { return e.cause }

// TerminationRetryAt returns the deadline from a relay submission or status read.
func TerminationRetryAt(err error) time.Time {
	if backoff, ok := errors.AsType[*relayBackoff](err); ok {
		return backoff.until
	}
	if httpErr, ok := errors.AsType[*pdp.HTTPError](err); ok && httpErr.RetryAfter > 0 {
		return time.Now().UTC().Add(httpErr.RetryAfter)
	}
	return time.Time{}
}
