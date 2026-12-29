package synapse

import (
	"context"
	"errors"
	"net"
	"net/http"
	"slices"

	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/spregistry"
	"github.com/strahe/synapse-go/storage"
	"github.com/strahe/synapse-go/warmstorage"
)

// NoProviderCandidatesError reports that automatic selection cannot currently
// satisfy a newly authorized replica slot.
type NoProviderCandidatesError struct {
	Cause error
}

func (e *NoProviderCandidatesError) Error() string {
	if e == nil || e.Cause == nil {
		return "no storage provider candidates"
	}
	return e.Cause.Error()
}

func (e *NoProviderCandidatesError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// ProviderUnavailableError reports a recoverable provider or transport
// dependency failure.
type ProviderUnavailableError struct {
	Cause error
}

func (e *ProviderUnavailableError) Error() string {
	if e == nil || e.Cause == nil {
		return "storage provider unavailable"
	}
	return e.Cause.Error()
}

func (e *ProviderUnavailableError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// DataSetServiceEndedError reports typed evidence that an established data
// set no longer represents a writable service.
type DataSetServiceEndedError struct {
	Cause error
}

type PullErrorDisposition uint8

const (
	PullErrorUnknown PullErrorDisposition = iota
	PullErrorRetryable
	PullErrorTerminal
)

// ErrProviderTransactionRejected is the adapter-level identity for a provider
// transaction that reached a terminal rejected state.
var ErrProviderTransactionRejected = pdp.ErrTxRejected

func (e *DataSetServiceEndedError) Error() string {
	if e == nil || e.Cause == nil {
		return "storage data set service ended"
	}
	return e.Cause.Error()
}

func (e *DataSetServiceEndedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

func IsNoProviderCandidates(err error) bool {
	var target *NoProviderCandidatesError
	return errors.As(err, &target)
}

// IsProviderCandidateWait identifies an empty selection without a failed probe.
func IsProviderCandidateWait(err error) bool {
	var candidates *NoProviderCandidatesError
	if !errors.As(err, &candidates) {
		return false
	}
	return candidates.Cause == nil || candidateAbsenceOnly(candidates.Cause)
}

func candidateAbsenceOnly(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, cause := range joined.Unwrap() {
			if !candidateAbsenceOnly(cause) {
				return false
			}
		}
		return true
	}
	if cause := errors.Unwrap(err); cause != nil {
		return candidateAbsenceOnly(cause)
	}
	return err == storage.ErrNoHealthyProviders || err == storage.ErrNoEndorsedProvider || err == storage.ErrEndorsementsNotConfigured || errors.Is(err, storage.ErrInsufficientUploadContexts)
}

func IsProviderUnavailable(err error) bool {
	var unavailable *ProviderUnavailableError
	return errors.As(err, &unavailable)
}

// IsPDPStatusMismatch reports validation failures for commit and data set
// creation statuses. Decode errors for these responses match ErrInvalidStatus
// through Is but unwrap to the decoder error.
func IsPDPStatusMismatch(err error) bool {
	for ; err != nil; err = errors.Unwrap(err) {
		if err == pdp.ErrInvalidStatus {
			return true
		}
		if joined, ok := err.(interface{ Unwrap() []error }); ok {
			return slices.ContainsFunc(joined.Unwrap(), IsPDPStatusMismatch)
		}
	}
	return false
}

// ClassifyPullError keeps SDK-specific pull failures at the adapter boundary.
// Provider and caller interruptions remain retryable; deterministic request or
// provider rejection errors are terminal. Unknown errors use the task's bounded
// retry budget so a newly introduced SDK error cannot create a permanent loop.
func ClassifyPullError(err error) PullErrorDisposition {
	if err == nil {
		return PullErrorUnknown
	}
	if IsProviderUnavailable(err) || errors.Is(err, context.Canceled) || providerOperationUnavailable(err) {
		return PullErrorRetryable
	}
	// A terminal response missing a requested piece also matches ErrPullFailed.
	if errors.Is(err, pdp.ErrInvalidStatus) {
		return PullErrorUnknown
	}
	if errors.Is(err, pdp.ErrPullFailed) || errors.Is(err, storage.ErrInvalidArgument) ||
		IsDataSetServiceEnded(err) || IsDataSetWriteBlocked(err) {
		return PullErrorTerminal
	}
	if httpErr, ok := errors.AsType[*pdp.HTTPError](err); ok {
		if providerHTTPStatusUnavailable(httpErr.StatusCode) {
			return PullErrorRetryable
		}
		if httpErr.StatusCode >= http.StatusBadRequest && httpErr.StatusCode < http.StatusInternalServerError {
			return PullErrorTerminal
		}
	}
	return PullErrorUnknown
}

// CommitRejection classifies an explicit refusal of SubmitCommit.
type CommitRejection uint8

const (
	CommitNotRejected CommitRejection = iota
	// CommitRejectedDataSetUnavailable means the provider does not know the
	// data set (404) or reports it terminated (409).
	CommitRejectedDataSetUnavailable
	// CommitRejectedByProvider covers other refusals, including a piece the
	// provider no longer holds and rate limiting.
	CommitRejectedByProvider
)

// ClassifyCommitRejection leaves uncertain submissions to nonce recovery.
func ClassifyCommitRejection(err error) CommitRejection {
	if _, uncertain := errors.AsType[*storage.CommitRecoveryError](err); uncertain {
		return CommitNotRejected
	}
	httpErr, ok := errors.AsType[*pdp.HTTPError](err)
	if !ok || httpErr.StatusCode < http.StatusBadRequest || httpErr.StatusCode >= http.StatusInternalServerError {
		return CommitNotRejected
	}
	switch httpErr.StatusCode {
	case http.StatusRequestTimeout:
		return CommitNotRejected
	case http.StatusNotFound, http.StatusConflict:
		return CommitRejectedDataSetUnavailable
	default:
		return CommitRejectedByProvider
	}
}

type RemovalRejection uint8

const (
	RemovalNotRejected RemovalRejection = iota
	RemovalRejectedPieceNotFound
	RemovalRejectedByProvider
)

// ClassifyRemovalRejection retains the distinction between an explicit refusal
// and an uncertain send. A refusal does not revoke an exposed removal signature.
func ClassifyRemovalRejection(err error) RemovalRejection {
	httpErr, ok := errors.AsType[*pdp.HTTPError](err)
	if !ok || httpErr.StatusCode < http.StatusBadRequest || httpErr.StatusCode >= http.StatusInternalServerError {
		return RemovalNotRejected
	}
	if httpErr.StatusCode == http.StatusNotFound {
		return RemovalRejectedPieceNotFound
	}
	return RemovalRejectedByProvider
}

// ClassifyDataSetCreationRejection reports the status of a CreateDataSet error
// that is a provider refusal. Curio answers 400, 401, and 403 before sending a
// transaction, so a refused request never reached the chain.
func ClassifyDataSetCreationRejection(err error) (statusCode int, rejected bool) {
	httpErr, ok := errors.AsType[*pdp.HTTPError](err)
	if !ok {
		return 0, false
	}
	switch httpErr.StatusCode {
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden:
		return httpErr.StatusCode, true
	default:
		return 0, false
	}
}

func providerOperationUnavailable(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if httpErr, ok := errors.AsType[*pdp.HTTPError](err); ok {
		return providerHTTPStatusUnavailable(httpErr.StatusCode)
	}
	if _, ok := errors.AsType[*net.DNSError](err); ok {
		return true
	}
	if _, ok := errors.AsType[*net.OpError](err); ok {
		return true
	}
	var networkErr net.Error
	return errors.As(err, &networkErr) && networkErr.Timeout()
}

func providerHTTPStatusUnavailable(statusCode int) bool {
	return statusCode == http.StatusRequestTimeout ||
		statusCode == http.StatusTooEarly ||
		statusCode == http.StatusTooManyRequests ||
		statusCode >= http.StatusInternalServerError
}

func IsDataSetServiceEnded(err error) bool {
	if err == nil {
		return false
	}
	if _, ok := errors.AsType[*DataSetServiceEndedError](err); ok {
		return true
	}
	var notLive *warmstorage.DataSetNotLiveError
	return errors.As(err, &notLive) || errors.Is(err, warmstorage.ErrNotFound) || errors.Is(err, storage.ErrDataSetUnavailable)
}

// IsDataSetWriteBlocked reports whether err means the data set can no longer
// accept writes because its PDP payment ended. The SDK raises it while
// validating the data set, before the provider is contacted, so a commit that
// fails this way never reached the provider.
func IsDataSetWriteBlocked(err error) bool {
	if err == nil {
		return false
	}
	_, ok := errors.AsType[*storage.DataSetPDPPaymentTerminatedError](err)
	return ok
}

func normalizeDataSetLifecycleError(err error) error {
	if err == nil || IsNoProviderCandidates(err) {
		return err
	}
	if _, ok := errors.AsType[*DataSetServiceEndedError](err); ok {
		return err
	}
	if IsDataSetServiceEnded(err) {
		return &DataSetServiceEndedError{Cause: err}
	}
	return err
}

// NormalizeProviderOperationError classifies failures from a known provider
// endpoint. Callers must not use it for chain RPC or mixed resolution work.
func NormalizeProviderOperationError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx != nil && ctx.Err() != nil {
		return err
	}
	err = normalizeDataSetLifecycleError(err)
	if IsNoProviderCandidates(err) || IsDataSetServiceEnded(err) {
		return err
	}
	if _, ok := errors.AsType[*ProviderUnavailableError](err); ok {
		return err
	}
	if providerOperationUnavailable(err) {
		return &ProviderUnavailableError{Cause: err}
	}
	return err
}

func normalizeResolutionOperationError(err error) error {
	err = normalizeDataSetLifecycleError(err)
	if err == nil || IsNoProviderCandidates(err) || IsDataSetServiceEnded(err) || IsProviderUnavailable(err) {
		return err
	}
	var httpErr *pdp.HTTPError
	if errors.As(err, &httpErr) && providerHTTPStatusUnavailable(httpErr.StatusCode) {
		return &ProviderUnavailableError{Cause: err}
	}
	return err
}

func normalizeSelectUploadTargetsError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, storage.ErrInsufficientUploadContexts) ||
		errors.Is(err, storage.ErrNoHealthyProviders) ||
		errors.Is(err, storage.ErrNoEndorsedProvider) ||
		errors.Is(err, storage.ErrEndorsementsNotConfigured) {
		return &NoProviderCandidatesError{Cause: err}
	}
	return normalizeResolutionOperationError(err)
}

func normalizeOpenProviderTargetError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, spregistry.ErrNotFound) {
		return &ProviderUnavailableError{Cause: err}
	}
	return NormalizeProviderOperationError(ctx, err)
}

func normalizeOpenDataSetTargetError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	err = normalizeDataSetLifecycleError(err)
	if IsDataSetServiceEnded(err) {
		return err
	}
	if errors.Is(err, spregistry.ErrNotFound) {
		return &ProviderUnavailableError{Cause: err}
	}
	return NormalizeProviderOperationError(ctx, err)
}
