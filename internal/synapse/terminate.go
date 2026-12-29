package synapse

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net/http"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/spregistry"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
	"github.com/strahe/synapse-go/warmstorage"
)

const providerTerminationSubmitTimeout = 30 * time.Second

type storageServiceTerminator interface {
	SubmitTerminateService(context.Context, sdktypes.BigInt, *storage.TerminateServiceOptions) (*storage.TerminateServiceSubmission, error)
	WaitForTerminateService(context.Context, storage.TerminateServiceSubmission, *storage.TerminateServiceWaitOptions) (*storage.TerminateServiceResult, error)
}

// dataSetStateReader reads a data set's FWSS service state from the chain.
type dataSetStateReader interface {
	GetDataSet(context.Context, sdktypes.BigInt) (*warmstorage.DataSetInfo, error)
}

type terminationTransactionReader interface {
	blockNumberSource
	TransactionReceipt(context.Context, common.Hash) (*ethtypes.Receipt, error)
	TransactionByHash(context.Context, common.Hash) (*ethtypes.Transaction, bool, error)
}

// ConfigureTerminationChain supplies the transaction and payer state for retirement.
func (s *StorageServiceAdapter) ConfigureTerminationChain(chain terminationTransactionReader, payments storage.PaymentStateReader, token common.Address) {
	s.terminationChain = chain
	s.payments = payments
	s.paymentToken = token
}

var (
	ErrTerminationTargetMismatch    = errors.New("data set does not match the original storage binding")
	ErrTerminationRelayUnavailable  = errors.New("provider has no registered active PDP offering")
	ErrTerminationEvidenceConflict  = errors.New("termination evidence conflicts with the saved transaction")
	ErrTerminationTransactionFailed = errors.New("termination transaction failed on chain")
	// ErrTerminationNotSent means no termination request or transaction left
	// the process during the failed call.
	ErrTerminationNotSent = errors.New("this termination request was not sent")
	// ErrTerminationTransactionNotSent means the payer wallet broadcast no
	// termination transaction, although a provider relay request may have left.
	ErrTerminationTransactionNotSent = errors.New("the payer wallet sent no termination transaction; the provider may still terminate the data set")
	// A missing status does not rule out an earlier relay request.
	ErrTerminationRequestAbsent = errors.New("provider reported no termination request")
)

// TerminationHooks lets the caller persist termination progress synchronously.
type TerminationHooks struct {
	// PriorRelay identifies a pending provider request the wallet is taking over.
	PriorRelay bool
	// OnSubmitted receives a transaction hash as soon as one is known.
	OnSubmitted func(hash string) error
	// BeforeDirect runs before the payer wallet may broadcast a transaction. An
	// error prevents the direct submission.
	BeforeDirect func() error
}

// TerminationBlockedError means the service cannot be terminated until an
// operator resolves something the gateway must not decide on its own, such as
// settling outstanding payment debt. It is never retried automatically.
type TerminationBlockedError struct {
	Reason    string
	Shortfall *big.Int
	Err       error
}

func (e *TerminationBlockedError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Shortfall != nil {
		return fmt.Sprintf("service termination blocked (%s): outstanding amount %s", e.Reason, e.Shortfall)
	}
	return fmt.Sprintf("service termination blocked (%s)", e.Reason)
}

func (e *TerminationBlockedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// IsTerminationBlocked reports whether termination needs operator action rather
// than another attempt.
func IsTerminationBlocked(err error) bool {
	var blocked *TerminationBlockedError
	return errors.As(err, &blocked)
}

// ErrServicePaidByAnother means the chain records the data set as paid for by a
// wallet other than the one signing. Under this configuration its number names
// someone else's service, so it is never terminated; an operator has to put the
// original wallet or network back.
var ErrServicePaidByAnother = errors.New("data set is paid for by another wallet")

// ErrTerminationObservationUnavailable identifies a temporary provider status outage.
var ErrTerminationObservationUnavailable = errors.New("provider termination status unavailable")

type relayStatusError struct{ status, cause error }

func (e *relayStatusError) Error() string   { return e.status.Error() + ": " + e.cause.Error() }
func (e *relayStatusError) Unwrap() []error { return []error{e.status, e.cause} }

// TerminationRecheckComplete excludes lookup failures that can accompany a
// failed receipt. The caller must still honor any provider retry deadline.
func TerminationRecheckComplete(err error) bool {
	if _, ok := err.(*relayStatusError); ok {
		return true
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, cause := range joined.Unwrap() {
			if !TerminationRecheckComplete(cause) {
				return false
			}
		}
		return true
	}
	if cause := errors.Unwrap(err); cause != nil {
		return TerminationRecheckComplete(cause)
	}
	return err == nil || err == ErrTerminationTransactionFailed || err == ErrTerminationRequestAbsent ||
		err == ErrTerminationRelayUnavailable || err == ErrTerminationObservationUnavailable
}

// TerminateService submits only to the provider.
func (s *StorageServiceAdapter) TerminateService(ctx context.Context, target TerminationTarget, hooks TerminationHooks) (*TerminationResult, error) {
	return s.terminateService(ctx, target, hooks, false)
}

// TerminateServiceDirect uses the payer wallet after the task authorizes a direct submission.
func (s *StorageServiceAdapter) TerminateServiceDirect(ctx context.Context, target TerminationTarget, hooks TerminationHooks) (*TerminationResult, error) {
	return s.terminateService(ctx, target, hooks, true)
}

func (s *StorageServiceAdapter) terminateService(ctx context.Context, target TerminationTarget, hooks TerminationHooks, direct bool) (*TerminationResult, error) {
	if s == nil || s.terminator == nil || (!direct && s.submitRelay == nil) {
		return nil, fmt.Errorf("%w: data set terminator is not configured", ErrTerminationNotSent)
	}
	if ended, err := s.VerifyTerminationTarget(ctx, target); err != nil {
		return nil, unsentTermination(err, ErrTerminationNotSent)
	} else if ended != nil {
		known := TerminationResult{AlreadyEnded: true, RelayRequested: hooks.PriorRelay}
		return s.completedTermination(ctx, target, known, ended, false), nil
	}
	if direct {
		if err := s.checkTerminationAccount(ctx); err != nil {
			return nil, unsentTermination(err, ErrTerminationNotSent)
		}
		if hooks.BeforeDirect != nil {
			if err := hooks.BeforeDirect(); err != nil {
				return nil, unsentTermination(err, ErrTerminationNotSent)
			}
		}
	}
	var evidence TerminationResult
	var recordErr error
	record := func(sub storage.TerminateServiceSubmission) {
		if sub.Direct != direct || !sub.DataSetID.Equal(target.DataSetID) || (!direct && !sub.ProviderID.Equal(target.ProviderID)) {
			recordErr = ErrTerminationEvidenceConflict
			return
		}
		evidence.RelayRequested = !direct
		hash := submissionHash(sub.TransactionID)
		confirmed := submissionHash(sub.ConfirmedTransactionID)
		if (hash != "" && evidence.TxHash != "" && hash != evidence.TxHash) ||
			(confirmed != "" && evidence.ConfirmedTxHash != "" && confirmed != evidence.ConfirmedTxHash) {
			recordErr = ErrTerminationEvidenceConflict
			return
		}
		if confirmed != "" {
			evidence.ConfirmedTxHash = confirmed
		}
		if hash != "" && evidence.TxHash == "" {
			evidence.TxHash = hash
			if hooks.OnSubmitted != nil && recordErr == nil {
				recordErr = hooks.OnSubmitted(hash)
			}
		}
	}
	opts := &storage.TerminateServiceOptions{SkipProvider: direct, OnSubmitted: record}
	var sub *storage.TerminateServiceSubmission
	var err error
	if direct {
		sub, err = s.terminator.SubmitTerminateService(ctx, target.DataSetID, opts)
	} else {
		opts.ProviderWaitTimeout = providerTerminationSubmitTimeout
		sub, err = s.submitRelay(ctx, target, opts)
	}
	if sub != nil {
		record(*sub)
	} else if err == nil {
		err = errors.New("data set termination returned no submission")
	}
	// The task observes relays one request at a time and persists Retry-After.
	var result *storage.TerminateServiceResult
	if direct && err == nil && recordErr == nil {
		result, err = s.terminator.WaitForTerminateService(ctx, *sub, &storage.TerminateServiceWaitOptions{})
		if result != nil {
			receipt := storage.TerminateServiceSubmission{Direct: true, DataSetID: result.DataSetID}
			if result.TxHash != nil {
				receipt.TransactionID = result.TxHash.Hex()
			}
			if result.ConfirmedTxHash != nil {
				receipt.ConfirmedTransactionID = result.ConfirmedTxHash.Hex()
			}
			record(receipt)
		} else if err == nil {
			err = errors.New("data set termination returned no result")
		}
	}
	failure, _ := errors.AsType[*storage.TerminateServiceError](err)
	if failure != nil && failure.Submission != nil {
		record(*failure.Submission)
		if receipt := failure.Receipt; direct && receipt != nil && recordErr == nil {
			if err := evidence.recordReceipt(receipt); err != nil {
				recordErr = err
			}
		}
	}
	if recordErr != nil {
		return &evidence, errors.Join(recordErr, normalizeTerminationError(ctx, err))
	}
	if err != nil {
		err = normalizeTerminationError(ctx, err)
		if errors.Is(err, ErrTerminationNotSent) {
			return &evidence, err
		}
		if evidence.TxHash != "" || evidence.ConfirmedTxHash != "" {
			return &evidence, err
		}
		if sub == nil && failure != nil && failure.Stage == storage.TerminateServiceStagePrepare && failure.Submission == nil {
			return &evidence, unsentTermination(err, ErrTerminationNotSent)
		}
		if !direct {
			evidence.RelayRequested = true
			err = unsentTermination(err, ErrTerminationTransactionNotSent)
			if !TerminationRetryAt(err).IsZero() {
				return &evidence, err
			}
		}
		if ctx.Err() == nil {
			ended, readErr := s.VerifyTerminationTarget(ctx, target)
			if readErr != nil {
				return &evidence, errors.Join(err, readErr)
			}
			if ended != nil {
				return s.completedTermination(ctx, target, evidence, ended, direct), nil
			}
		}
		return &evidence, err
	}
	if result != nil && result.EndEpoch > 0 && result.ConfirmedTxHash != nil && *result.ConfirmedTxHash != (common.Hash{}) {
		if result.EndEpoch > math.MaxInt64 {
			return &evidence, errors.New("invalid termination end epoch")
		}
		evidence.EndEpoch = new(int64(result.EndEpoch))
		evidence.ReceiptStatus = new(uint64(ethtypes.ReceiptStatusSuccessful))
	}
	return &evidence, nil
}

func submissionHash(id string) string {
	if id == "" || common.HexToHash(id) == (common.Hash{}) {
		return ""
	}
	return common.HexToHash(id).Hex()
}

// A mined replacement can have a different hash from the submitted transaction.
// A receipt establishes the transaction outcome, never the service end epoch.
func (r *TerminationResult) recordReceipt(receipt *ethtypes.Receipt) error {
	expected, err := r.receiptHash()
	if err != nil || receipt.TxHash == (common.Hash{}) || receipt.TxHash != expected ||
		(r.ReceiptStatus != nil && *r.ReceiptStatus != receipt.Status) {
		return ErrTerminationEvidenceConflict
	}
	if receipt.Status != ethtypes.ReceiptStatusFailed && receipt.Status != ethtypes.ReceiptStatusSuccessful {
		return fmt.Errorf("termination receipt has invalid status %d", receipt.Status)
	}
	r.ConfirmedTxHash = receipt.TxHash.Hex()
	r.ReceiptStatus = new(receipt.Status)
	return nil
}

// VerifyTerminationTarget returns the verified end epoch, or nil for a running service.
func (s *StorageServiceAdapter) VerifyTerminationTarget(ctx context.Context, target TerminationTarget) (*TerminationResult, error) {
	if s == nil || s.dataSets == nil {
		return nil, errors.New("data set reader is not configured")
	}
	if s.identity.Payer == (common.Address{}) || target.DataSetID.IsZero() || target.ProviderID.IsZero() {
		return nil, fmt.Errorf("%w: incomplete data set identity", ErrTerminationTargetMismatch)
	}
	info, err := s.dataSets.GetDataSet(ctx, target.DataSetID)
	if errors.Is(err, warmstorage.ErrNotFound) {
		return nil, fmt.Errorf("%w: %w", ErrTerminationTargetMismatch, err)
	}
	if err != nil {
		return nil, fmt.Errorf("reading data set state: %w", err)
	}
	if info == nil {
		return nil, fmt.Errorf("%w: no data set record", ErrTerminationTargetMismatch)
	}
	if info.Payer != s.identity.Payer {
		return nil, fmt.Errorf("reading storage service state: data set %s is paid for by %s, not %s: %w",
			target.DataSetID.String(), info.Payer.Hex(), s.identity.Payer.Hex(), ErrServicePaidByAnother)
	}
	if !info.DataSetID.Equal(target.DataSetID) || !info.ProviderID.Equal(target.ProviderID) || !info.ClientDataSetID.Equal(target.ClientDataSetID) {
		return nil, fmt.Errorf("%w: data set %s, provider %s, client data set %s", ErrTerminationTargetMismatch, info.DataSetID, info.ProviderID, info.ClientDataSetID)
	}
	if info.PDPEndEpoch == 0 {
		return nil, nil
	}
	if info.PDPEndEpoch > math.MaxInt64 {
		return nil, errors.New("invalid data set end epoch")
	}
	epoch := int64(info.PDPEndEpoch)
	return &TerminationResult{EndEpoch: &epoch}, nil
}

// The SDK checks payment debt only on the provider path.
func (s *StorageServiceAdapter) checkTerminationAccount(ctx context.Context) error {
	if s.terminationChain == nil || s.payments == nil || s.paymentToken == (common.Address{}) {
		return errors.New("termination payment reader is not configured")
	}
	account, err := s.payments.AccountInfo(ctx, s.paymentToken, s.identity.Payer)
	if err != nil {
		return fmt.Errorf("reading termination payer account: %w", err)
	}
	if account == nil || !paymentAmountsValid(account.Funds, account.LockupCurrent, account.LockupRate, account.LockupLastSettledAt) {
		return errors.New("termination payer account is incomplete")
	}
	height, err := s.terminationChain.BlockNumber(ctx)
	if err != nil {
		return fmt.Errorf("reading termination payer epoch: %w", err)
	}
	epoch := new(big.Int).SetUint64(height)
	if account.LockupLastSettledAt.Cmp(epoch) > 0 {
		return errors.New("termination payer settlement is ahead of the chain head")
	}
	if debt := account.DebtAt(epoch); debt.Sign() > 0 {
		return normalizeTerminationError(ctx, &storage.TerminateServiceDebtError{Shortfall: debt})
	}
	return nil
}

// unsentTermination marks err with what it proves was not sent, if anything.
func unsentTermination(err, unsent error) error {
	if err == nil || unsent == nil {
		return err
	}
	return fmt.Errorf("%w: %w", unsent, err)
}

func normalizeTerminationError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if debt, ok := errors.AsType[*storage.TerminateServiceDebtError](err); ok {
		return &TerminationBlockedError{Reason: "payment_debt", Shortfall: debt.Shortfall, Err: err}
	}
	// The provider accepted the request but has not published it yet. That
	// resolves on its own, so it is a dependency wait rather than a failure.
	if _, ok := errors.AsType[*pdp.TerminateServicePendingError](err); ok {
		return &ProviderUnavailableError{Cause: err}
	}
	return NormalizeProviderOperationError(ctx, err)
}

// ObserveTermination reads chain and provider evidence without sending a request.
func (s *StorageServiceAdapter) ObserveTermination(ctx context.Context, target TerminationTarget, known TerminationResult) (*TerminationResult, bool, error) {
	return s.observeTermination(ctx, target, known, false)
}

// ObserveTerminationDirect checks the admitted transaction without consulting a
// provider request that can still describe a preceding failed attempt or an
// unresolved relay.
func (s *StorageServiceAdapter) ObserveTerminationDirect(ctx context.Context, target TerminationTarget, known TerminationResult) (*TerminationResult, bool, error) {
	return s.observeTermination(ctx, target, known, true)
}

func (s *StorageServiceAdapter) observeTermination(ctx context.Context, target TerminationTarget, known TerminationResult, skipProvider bool) (*TerminationResult, bool, error) {
	ended, err := s.VerifyTerminationTarget(ctx, target)
	if err != nil {
		return nil, false, err
	}
	if ended != nil {
		return s.completedTermination(ctx, target, known, ended, skipProvider), false, nil
	}
	var observed *TerminationResult
	var pending bool
	var providerErr error
	if !skipProvider {
		observed, pending, providerErr = s.observeProviderTermination(ctx, target)
	}
	if known.TxHash == "" && known.ConfirmedTxHash == "" {
		return observed, pending, providerErr
	}
	if !known.mergeRelayHashes(observed) {
		return &known, true, errors.Join(ErrTerminationEvidenceConflict, providerErr)
	}
	if s.terminationChain == nil {
		return &known, true, errors.Join(providerErr, errors.New("termination transaction reader is unavailable"))
	}
	hash, err := known.receiptHash()
	if err != nil {
		return &known, true, err
	}
	readCtx, cancel := context.WithTimeout(ctx, defaultPDPStatusTimeout)
	defer cancel()
	receipt, receiptErr := s.terminationChain.TransactionReceipt(readCtx, hash)
	if receiptErr != nil && !errors.Is(receiptErr, ethereum.NotFound) {
		return &known, true, errors.Join(providerErr, fmt.Errorf("reading termination receipt %s: %w", hash.Hex(), receiptErr))
	}
	if receipt == nil {
		tx, txPending, txErr := s.terminationChain.TransactionByHash(readCtx, hash)
		if txErr != nil {
			return &known, true, errors.Join(providerErr, fmt.Errorf("reading termination transaction %s: %w", hash.Hex(), txErr))
		}
		if tx == nil || tx.Hash() != hash {
			return &known, true, errors.Join(providerErr, ErrTerminationEvidenceConflict)
		}
		if !txPending {
			return &known, true, errors.Join(providerErr, fmt.Errorf("termination transaction %s has no receipt", hash.Hex()))
		}
		return &known, true, providerErr
	}
	if err := known.recordReceipt(receipt); err != nil {
		return &known, true, errors.Join(providerErr, err)
	}
	ended, chainErr := s.VerifyTerminationTarget(ctx, target)
	if ended != nil {
		known.EndEpoch = ended.EndEpoch
		return &known, false, nil
	}
	if receipt.Status == ethtypes.ReceiptStatusFailed {
		return &known, true, errors.Join(providerErr, chainErr, fmt.Errorf("%w: %s", ErrTerminationTransactionFailed, known.ConfirmedTxHash))
	}
	return &known, true, errors.Join(providerErr, chainErr)
}

// Two status reads must share a hash to establish that they describe the
// same transaction. Separate original-only and confirmed-only reports may
// otherwise pair an outstanding request with another transaction's receipt.
func (r *TerminationResult) mergeRelayHashes(observed *TerminationResult) bool {
	if observed == nil || (observed.TxHash == "" && observed.ConfirmedTxHash == "") {
		return true
	}
	if (r.TxHash != "" && observed.TxHash != "" && r.TxHash != observed.TxHash) ||
		(r.ConfirmedTxHash != "" && observed.ConfirmedTxHash != "" && r.ConfirmedTxHash != observed.ConfirmedTxHash) {
		return false
	}
	if r.TxHash != "" && r.ConfirmedTxHash == "" && observed.TxHash == "" && observed.ConfirmedTxHash != r.TxHash {
		return false
	}
	if r.ConfirmedTxHash != "" && r.TxHash == "" && observed.ConfirmedTxHash == "" && observed.TxHash != r.ConfirmedTxHash {
		return false
	}
	if r.TxHash == "" {
		r.TxHash = observed.TxHash
	}
	if r.ConfirmedTxHash == "" {
		r.ConfirmedTxHash = observed.ConfirmedTxHash
	}
	return true
}

func (r TerminationResult) receiptHash() (common.Hash, error) {
	raw := r.ConfirmedTxHash
	if raw == "" {
		raw = r.TxHash
	}
	decoded, err := hexutil.Decode(raw)
	if err != nil || len(decoded) != common.HashLength {
		return common.Hash{}, fmt.Errorf("%w: invalid transaction hash", ErrTerminationEvidenceConflict)
	}
	return common.BytesToHash(decoded), nil
}

// The chain has already proved the service ended. Missing transaction details
// can be filled in within one read deadline, but cannot delay finalization.
func (s *StorageServiceAdapter) completedTermination(ctx context.Context, target TerminationTarget, known TerminationResult, ended *TerminationResult, direct bool) *TerminationResult {
	known.EndEpoch = ended.EndEpoch
	if known.ReceiptStatus != nil {
		return &known
	}
	readCtx, cancel := context.WithTimeout(ctx, defaultPDPStatusTimeout)
	defer cancel()
	if !direct && known.RelayRequested && known.ConfirmedTxHash == "" {
		observed, _, err := s.observeProviderTermination(readCtx, target)
		if err == nil {
			known.mergeRelayHashes(observed)
		}
	}
	if s.terminationChain != nil && (known.TxHash != "" || known.ConfirmedTxHash != "") {
		if hash, err := known.receiptHash(); err == nil {
			if receipt, err := s.terminationChain.TransactionReceipt(readCtx, hash); err == nil && receipt != nil {
				_ = known.recordReceipt(receipt)
			}
		}
	}
	return &known
}

func (s *StorageServiceAdapter) resolveTerminationProvider(ctx context.Context, target TerminationTarget) (*storage.DataSetContext, error) {
	if s.service == nil {
		return nil, errors.New("data set status unavailable")
	}
	resolved, err := s.service.NewDataSetContext(ctx, target.DataSetID, storage.NewDataSetContextOptions{ProviderID: &target.ProviderID})
	if err != nil {
		// A mixed lookup failure does not establish that the registry has no relay.
		for cause := err; cause != nil; cause = errors.Unwrap(cause) {
			if cause == spregistry.ErrNotFound && ctx.Err() == nil {
				return nil, &relayStatusError{ErrTerminationRelayUnavailable, err}
			}
		}
		return nil, err
	}
	ref, ok := resolved.DataSetRef()
	if !ok || !ref.DataSetID().Equal(target.DataSetID) || !ref.ProviderID().Equal(target.ProviderID) || !ref.ClientDataSetID().Equal(target.ClientDataSetID) {
		return nil, ErrTerminationTargetMismatch
	}
	return resolved, nil
}

func (s *StorageServiceAdapter) terminationHTTPClient() *http.Client {
	client := s.providerHTTP
	if client == nil {
		client = NewProviderHTTPClient(defaultPDPStatusTimeout, false)
	}
	return client
}

func (s *StorageServiceAdapter) observeProviderTermination(ctx context.Context, target TerminationTarget) (*TerminationResult, bool, error) {
	resolved, err := s.resolveTerminationProvider(ctx, target)
	if err != nil {
		return nil, false, err
	}
	provider, err := pdp.New(resolved.ServiceURL(), pdp.WithHTTPClient(s.terminationHTTPClient()), pdp.WithMaxRetries(0))
	if err != nil {
		return nil, false, err
	}
	pollCtx, cancel := context.WithTimeout(ctx, defaultPDPStatusTimeout)
	defer cancel()
	status, err := provider.GetTerminateServiceStatus(pollCtx, target.DataSetID)
	if httpErr, ok := errors.AsType[*pdp.HTTPError](err); ok && httpErr.StatusCode == http.StatusNotFound {
		return nil, false, &relayStatusError{ErrTerminationRequestAbsent, err}
	}
	if err != nil {
		normalized := NormalizeProviderOperationError(ctx, err)
		if ctx.Err() == nil && IsProviderUnavailable(normalized) {
			// Rate limiting is a request to wait, not evidence of an offline
			// provider. Keep authorization and malformed responses out too.
			if httpErr, ok := errors.AsType[*pdp.HTTPError](err); !ok ||
				httpErr.StatusCode == http.StatusRequestTimeout || httpErr.StatusCode >= http.StatusInternalServerError {
				return nil, false, &relayStatusError{ErrTerminationObservationUnavailable, normalized}
			}
		}
		return nil, false, normalized
	}
	if status == nil {
		return nil, false, errors.New("termination observation returned no status")
	}
	evidence := &TerminationResult{}
	if status.TerminationTxHash != nil {
		evidence.TxHash = status.TerminationTxHash.Hex()
	}
	if status.ConfirmedTxHash != nil {
		evidence.ConfirmedTxHash = status.ConfirmedTxHash.Hex()
	}
	if evidence.TxHash == "" && evidence.ConfirmedTxHash == "" {
		return nil, true, nil
	}
	return evidence, true, nil
}
