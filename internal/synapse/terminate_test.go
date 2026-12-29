package synapse

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/signer"
	"github.com/strahe/synapse-go/spregistry"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
	"github.com/strahe/synapse-go/warmstorage"
)

type stubStorageServiceTerminator struct {
	calls         []*storage.TerminateServiceOptions
	submittedHash common.Hash
	submitErr     error
	waitCalls     int
	waitResult    *storage.TerminateServiceResult
	waitErr       error
}

func (s *stubStorageServiceTerminator) SubmitTerminateService(
	_ context.Context,
	id sdktypes.BigInt,
	opts *storage.TerminateServiceOptions,
) (*storage.TerminateServiceSubmission, error) {
	s.calls = append(s.calls, opts)
	if s.submitErr != nil {
		return nil, s.submitErr
	}
	sub := &storage.TerminateServiceSubmission{DataSetID: id, Direct: opts.SkipProvider, Accepted: true}
	if !sub.Direct {
		sub.ProviderID = testTerminationTarget().ProviderID
	}
	if s.submittedHash != (common.Hash{}) {
		sub.TransactionID = s.submittedHash.Hex()
	}
	if opts.OnSubmitted != nil {
		opts.OnSubmitted(*sub)
	}
	return sub, nil
}

func (s *stubStorageServiceTerminator) WaitForTerminateService(
	_ context.Context,
	_ storage.TerminateServiceSubmission,
	_ *storage.TerminateServiceWaitOptions,
) (*storage.TerminateServiceResult, error) {
	s.waitCalls++
	return s.waitResult, s.waitErr
}

func terminationFailure(stage storage.TerminateServiceStage, cause error) error {
	return &storage.TerminateServiceError{Stage: stage, Cause: cause}
}

// stubDataSetStateReader reports successive PDP end epochs, repeating the last.
// Zero means the service is still running.
type stubDataSetStateReader struct {
	endEpochs []int64
	payer     common.Address
	err       error
	// errFrom is the first read, counting from zero, that returns err.
	errFrom int
	reads   int
}

func (s *stubDataSetStateReader) GetDataSet(context.Context, sdktypes.BigInt) (*warmstorage.DataSetInfo, error) {
	s.reads++
	if s.err != nil && s.reads > s.errFrom {
		return nil, s.err
	}
	var epoch int64
	if len(s.endEpochs) > 0 {
		epoch = s.endEpochs[min(s.reads, len(s.endEpochs))-1]
	}
	payer := s.payer
	if payer == (common.Address{}) {
		payer = common.HexToAddress("0x1001")
	}
	target := testTerminationTarget()
	return &warmstorage.DataSetInfo{
		DataSetID: target.DataSetID, ProviderID: target.ProviderID, ClientDataSetID: target.ClientDataSetID,
		PDPEndEpoch: sdktypes.Epoch(epoch), Payer: payer,
	}, nil
}

func runningService() *stubDataSetStateReader { return &stubDataSetStateReader{} }

func testTerminationTarget() TerminationTarget {
	return TerminationTarget{DataSetID: sdktypes.NewBigInt(42), ProviderID: sdktypes.NewBigInt(101), ClientDataSetID: sdktypes.NewBigInt(303)}
}

func terminationAdapter(terminator storageServiceTerminator, state dataSetStateReader) *StorageServiceAdapter {
	adapter := &StorageServiceAdapter{terminator: terminator, dataSets: state, identity: storage.ContextIdentity{Payer: common.HexToAddress("0x1001")}}
	adapter.submitRelay = func(ctx context.Context, target TerminationTarget, opts *storage.TerminateServiceOptions) (*storage.TerminateServiceSubmission, error) {
		return terminator.SubmitTerminateService(ctx, target.DataSetID, opts)
	}
	adapter.ConfigureTerminationChain(&terminationChainStub{}, newMockWalletPayments(), common.HexToAddress("0x4004"))
	return adapter
}

func TestStorageServiceAdapterDefersRelayObservationToTheTask(t *testing.T) {
	target := testTerminationTarget()
	for _, tc := range []struct {
		name  string
		cause error
	}{
		{"accepted without a hash", nil},
		{"last dial failed", &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}},
		{"provider error", &pdp.HTTPError{StatusCode: http.StatusServiceUnavailable}},
		{"provider timeout", context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &stubStorageServiceTerminator{}
			if tc.cause != nil {
				stub.submitErr = &storage.TerminateServiceError{
					Stage: storage.TerminateServiceStageSubmit, Cause: tc.cause,
					Submission: &storage.TerminateServiceSubmission{ProviderID: target.ProviderID, DataSetID: target.DataSetID},
				}
			}
			adapter := terminationAdapter(stub, runningService())
			got, err := adapter.TerminateService(t.Context(), target, TerminationHooks{})
			if len(stub.calls) != 1 || stub.calls[0].SkipProvider || stub.calls[0].ProviderWaitTimeout != providerTerminationSubmitTimeout || stub.waitCalls != 0 {
				t.Fatalf("calls=%v waits=%d, want only a bounded relay submission", stub.calls, stub.waitCalls)
			}
			if got == nil || got.TxHash != "" || got.EndEpoch != nil || !errors.Is(err, tc.cause) ||
				errors.Is(err, ErrTerminationTransactionNotSent) != (tc.cause != nil) || errors.Is(err, ErrTerminationNotSent) {
				t.Fatalf("result=%+v err=%v, want unresolved relay", got, err)
			}
		})
	}
}

func TestStorageServiceAdapterTerminationDoesNotDuplicatePendingRelay(t *testing.T) {
	stub := &stubStorageServiceTerminator{submitErr: &pdp.TerminateServicePendingError{Message: "queued"}}
	adapter := terminationAdapter(stub, runningService())
	_, err := adapter.TerminateService(context.Background(), testTerminationTarget(), TerminationHooks{})
	if !IsProviderUnavailable(err) {
		t.Fatalf("error = %T %v, want dependency wait", err, err)
	}
	if len(stub.calls) != 1 {
		t.Fatalf("calls = %d, want no direct fallback for pending relay", len(stub.calls))
	}
}

func TestStorageServiceAdapterTerminationHonorsCallerCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stub := &stubStorageServiceTerminator{submitErr: context.Canceled}
	adapter := terminationAdapter(stub, runningService())
	_, err := adapter.TerminateService(ctx, testTerminationTarget(), TerminationHooks{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context cancellation", err)
	}
	if len(stub.calls) != 1 {
		t.Fatalf("calls = %d, want no fallback after caller cancellation", len(stub.calls))
	}
}

// Payment debt needs the operator. Falling back to the direct path would hide
// it behind whatever that path reports.
func TestStorageServiceAdapterTerminationReportsPaymentDebtWithoutFallback(t *testing.T) {
	stub := &stubStorageServiceTerminator{
		submitErr: terminationFailure(storage.TerminateServiceStagePrepare, &storage.TerminateServiceDebtError{Shortfall: big.NewInt(1)}),
	}
	adapter := terminationAdapter(stub, runningService())
	_, err := adapter.TerminateService(context.Background(), testTerminationTarget(), TerminationHooks{})
	if !IsTerminationBlocked(err) {
		t.Fatalf("error = %T %v, want a blocked termination", err, err)
	}
	if len(stub.calls) != 1 {
		t.Fatalf("termination requests = %d, want no direct fallback", len(stub.calls))
	}
}

// A failed termination states what it proves was not sent: nothing at all, or
// no payer transaction. The payer wallet is announced before it may broadcast.
func TestStorageServiceAdapterTerminationReportsWhatWasNotSent(t *testing.T) {
	ours := common.HexToAddress("0x00000000000000000000000000000000000000a1")
	prepare := func(cause error) error {
		return terminationFailure(storage.TerminateServiceStagePrepare, cause)
	}
	submit := func(cause error) error {
		return terminationFailure(storage.TerminateServiceStageSubmit, cause)
	}
	rpcErr, hookErr := errors.New("rpc unavailable"), errors.New("checkpoint unavailable")
	for _, tc := range []struct {
		name          string
		chain         *stubDataSetStateReader
		submitErr     error
		direct        bool
		cancel        bool
		hookErr       error
		wantCalls     int
		wantHook      bool
		wantNotSent   bool
		wantTxNotSent bool
		wantIs        error
	}{
		{name: "chain unreadable before sending", chain: &stubDataSetStateReader{err: rpcErr}, wantNotSent: true, wantIs: rpcErr},
		{name: "paid by another wallet", chain: &stubDataSetStateReader{payer: common.HexToAddress("0xc3")}, wantNotSent: true, wantIs: ErrServicePaidByAnother},
		{name: "payment debt", submitErr: prepare(&storage.TerminateServiceDebtError{Shortfall: big.NewInt(1)}), wantCalls: 1, wantNotSent: true},
		{name: "cancelled before relay", cancel: true, submitErr: prepare(context.Canceled), wantCalls: 1, wantNotSent: true, wantIs: context.Canceled},
		{name: "relay unknown and chain unreadable", chain: &stubDataSetStateReader{payer: ours, err: rpcErr, errFrom: 1}, submitErr: submit(errors.New("relay reset")), wantCalls: 1, wantTxNotSent: true, wantIs: rpcErr},
		{name: "relay preparation failed", submitErr: prepare(rpcErr), wantCalls: 1, wantNotSent: true, wantIs: rpcErr},
		{name: "registry changed during preparation", submitErr: prepare(spregistry.ErrNotFound), wantCalls: 1, wantNotSent: true, wantIs: spregistry.ErrNotFound},
		{name: "relay unknown", submitErr: submit(errors.New("relay reset")), wantCalls: 1, wantTxNotSent: true},
		{name: "direct only prepared", direct: true, submitErr: prepare(errors.New("gas estimate failed")), wantCalls: 1, wantHook: true, wantNotSent: true},
		{name: "direct only unknown", direct: true, submitErr: submit(errors.New("broadcast reset")), wantCalls: 1, wantHook: true},
		{name: "direct only hook refuses", direct: true, hookErr: hookErr, wantHook: true, wantNotSent: true, wantIs: hookErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chain := tc.chain
			if chain == nil {
				chain = &stubDataSetStateReader{payer: ours}
			}
			stub := &stubStorageServiceTerminator{submitErr: tc.submitErr}
			adapter := terminationAdapter(stub, chain)
			adapter.identity.Payer = ours
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancel {
				cancel()
			}
			hooks, sendsBeforeHook := 0, -1
			terminate := adapter.TerminateService
			if tc.direct {
				terminate = adapter.TerminateServiceDirect
			}
			_, err := terminate(ctx, testTerminationTarget(), TerminationHooks{BeforeDirect: func() error {
				hooks++
				sendsBeforeHook = len(stub.calls)
				return tc.hookErr
			}})
			if err == nil || len(stub.calls) != tc.wantCalls || errors.Is(err, ErrTerminationRelayUnavailable) || errors.Is(err, ErrTerminationNotSent) != tc.wantNotSent ||
				errors.Is(err, ErrTerminationTransactionNotSent) != tc.wantTxNotSent || (tc.wantIs != nil && !errors.Is(err, tc.wantIs)) {
				t.Fatalf("err=%v calls=%d; want calls=%d notSent=%t txNotSent=%t", err, len(stub.calls), tc.wantCalls, tc.wantNotSent, tc.wantTxNotSent)
			}
			if tc.wantNotSent && !strings.Contains(err.Error(), "this termination request was not sent") {
				t.Fatalf("diagnostic does not identify the unsent request: %v", err)
			}
			if tc.wantTxNotSent && (!strings.Contains(err.Error(), "the payer wallet sent no termination transaction") ||
				!strings.Contains(err.Error(), "the provider may still terminate the data set")) {
				t.Fatalf("diagnostic does not distinguish the wallet from the unresolved provider request: %v", err)
			}
			if (hooks == 1) != tc.wantHook || hooks > 1 || (tc.wantHook && sendsBeforeHook != 0) {
				t.Fatalf("BeforeDirect calls=%d after %d requests, want called=%t before submission", hooks, sendsBeforeHook, tc.wantHook)
			}
			for _, call := range stub.calls {
				if call.SkipProvider != tc.direct {
					t.Fatalf("SkipProvider = %t, want %t", call.SkipProvider, tc.direct)
				}
			}
		})
	}
}

// A service the chain already shows terminated is never sent another request,
// which is what makes repeating termination after an unobserved outcome safe.
func TestStorageServiceAdapterTerminationReadsTheChainBeforeSending(t *testing.T) {
	tests := []struct {
		name      string
		endEpochs []int64
		submitErr error
		wantEpoch int64
		direct    bool
		wantCalls int
	}{
		{name: "already terminated", endEpochs: []int64{77}, wantEpoch: 77},
		{name: "relay landed despite its error", endEpochs: []int64{0, 77}, submitErr: errors.New("provider relay failed"), wantEpoch: 77, wantCalls: 1},
		{name: "already terminated before direct", direct: true, endEpochs: []int64{88}, wantEpoch: 88},
		{name: "direct landed despite its error", direct: true, endEpochs: []int64{0, 88}, submitErr: errors.New("already terminated"), wantEpoch: 88, wantCalls: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stub := &stubStorageServiceTerminator{submitErr: tt.submitErr}
			adapter := terminationAdapter(stub, &stubDataSetStateReader{endEpochs: tt.endEpochs})
			terminate := adapter.TerminateService
			if tt.direct {
				terminate = adapter.TerminateServiceDirect
			}
			got, err := terminate(t.Context(), testTerminationTarget(), TerminationHooks{})
			if err != nil || got == nil || got.AlreadyEnded != (tt.wantCalls == 0) || got.EndEpoch == nil || *got.EndEpoch != tt.wantEpoch {
				t.Fatalf("result = %#v err=%v, want recorded end epoch %d", got, err, tt.wantEpoch)
			}
			if len(stub.calls) != tt.wantCalls {
				t.Fatalf("termination requests = %d, want %d", len(stub.calls), tt.wantCalls)
			}
		})
	}
}

func TestStorageServiceAdapterTerminationRefusesToSendWhileStateIsUnknown(t *testing.T) {
	stub := &stubStorageServiceTerminator{}
	adapter := terminationAdapter(stub, &stubDataSetStateReader{err: errors.New("rpc unavailable")})
	if _, err := adapter.TerminateService(context.Background(), testTerminationTarget(), TerminationHooks{}); err == nil {
		t.Fatal("termination succeeded without knowing the service state")
	}
	if len(stub.calls) != 0 {
		t.Fatalf("termination requests = %d, want none while the service state is unknown", len(stub.calls))
	}
}

func TestTerminationChecksTheOriginalBindingBeforeAcceptingServiceState(t *testing.T) {
	target := testTerminationTarget()
	target.ClientDataSetID = sdktypes.NewBigInt(0)
	for _, tc := range []struct {
		name    string
		change  func(*warmstorage.DataSetInfo)
		wantErr error
	}{
		{"recorded client ID zero", func(*warmstorage.DataSetInfo) {}, nil},
		{"payer", func(info *warmstorage.DataSetInfo) { info.Payer = common.HexToAddress("0xc3") }, ErrServicePaidByAnother},
		{"data set ID", func(info *warmstorage.DataSetInfo) { info.DataSetID = sdktypes.NewBigInt(43) }, ErrTerminationTargetMismatch},
		{"provider ID", func(info *warmstorage.DataSetInfo) { info.ProviderID = sdktypes.NewBigInt(102) }, ErrTerminationTargetMismatch},
		{"client ID", func(info *warmstorage.DataSetInfo) { info.ClientDataSetID = sdktypes.NewBigInt(1) }, ErrTerminationTargetMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &warmstorage.DataSetInfo{
				Payer: common.HexToAddress("0x1001"), ProviderID: target.ProviderID,
				DataSetID: target.DataSetID, ClientDataSetID: target.ClientDataSetID, PDPEndEpoch: 84,
			}
			tc.change(info)
			stub := &stubStorageServiceTerminator{}
			adapter := terminationAdapter(stub, &removalStorageStub{info: info})
			ended, err := adapter.VerifyTerminationTarget(t.Context(), target)
			if !errors.Is(err, tc.wantErr) || (tc.wantErr != nil && ended != nil) ||
				(tc.wantErr == nil && (ended == nil || ended.EndEpoch == nil || *ended.EndEpoch != 84)) {
				t.Fatalf("verification result = %+v, error = %v, want %v", ended, err, tc.wantErr)
			}
			for _, observe := range []func(context.Context, TerminationTarget, TerminationResult) (*TerminationResult, bool, error){
				adapter.ObserveTermination, adapter.ObserveTerminationDirect,
			} {
				result, pending, err := observe(t.Context(), target, TerminationResult{})
				if pending || !errors.Is(err, tc.wantErr) || (result != nil) != (tc.wantErr == nil) {
					t.Fatalf("observation = %+v, pending=%t, error=%v", result, pending, err)
				}
			}
			if tc.wantErr != nil {
				info.PDPEndEpoch = 0
			}
			for _, terminate := range []func(context.Context, TerminationTarget, TerminationHooks) (*TerminationResult, error){
				adapter.TerminateService, adapter.TerminateServiceDirect,
			} {
				result, err := terminate(t.Context(), target, TerminationHooks{})
				if !errors.Is(err, tc.wantErr) || errors.Is(err, ErrTerminationNotSent) != (tc.wantErr != nil) || len(stub.calls) != 0 {
					t.Fatalf("termination = %+v, requests=%d, error=%v", result, len(stub.calls), err)
				}
			}
		})
	}
}

type terminationContextResolver struct {
	target *storage.DataSetContext
}

func (r terminationContextResolver) ResolveProvider(_ context.Context, id sdktypes.BigInt) (storage.Provider, error) {
	if !id.Equal(r.target.ProviderID()) {
		return storage.Provider{}, errors.New("unexpected provider ID")
	}
	return storage.Provider{ID: id, ServiceURL: r.target.ServiceURL()}, nil
}

func (r terminationContextResolver) ResolveProviderContext(context.Context, sdktypes.BigInt, storage.NewProviderContextOptions) (*storage.ProviderContext, error) {
	return nil, errors.New("provider context was not requested")
}

func (r terminationContextResolver) ResolveDataSetContext(context.Context, sdktypes.BigInt, storage.NewDataSetContextOptions) (*storage.DataSetContext, error) {
	return r.target, nil
}

type terminationStatusTransport func(*http.Request) (*http.Response, error)

func (f terminationStatusTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func terminationObserver(t *testing.T, transport terminationStatusTransport, chain dataSetStateReader) *StorageServiceAdapter {
	t.Helper()
	payer := common.HexToAddress("0x1001")
	recordKeeper := common.HexToAddress("0x2002")
	chainID := sdktypes.ChainID(314159)
	binding := testTerminationTarget()
	ref, err := storage.NewDataSetRef(binding.ProviderID, binding.DataSetID, binding.ClientDataSetID)
	if err != nil {
		t.Fatal(err)
	}
	provider := storage.Provider{ID: ref.ProviderID(), ServiceURL: "https://provider.example"}
	reader := testDataSetReader(ref, payer)
	target, err := storage.NewDataSetContext(provider, testPDPClient(t, provider.ServiceURL), nil, ref,
		storage.WithFWSSDataSetReader(reader),
		storage.WithPayer(payer), storage.WithChainID(chainID), storage.WithRecordKeeper(recordKeeper))
	if err != nil {
		t.Fatal(err)
	}
	sg, err := signer.NewSecp256k1SignerFromBytes(common.LeftPadBytes([]byte{1}, 32))
	if err != nil {
		t.Fatal(err)
	}
	resolver := terminationContextResolver{target: target}
	client := &http.Client{Transport: transport}
	service, err := storage.New(storage.Options{
		Signer: sg, ChainID: chainID, PayerAddress: payer, RecordKeeper: recordKeeper,
		FWSSDataSetReader: reader, ContextResolver: resolver, ProviderResolver: resolver, PaymentStateReader: newMockWalletPayments(),
		PaymentToken: common.HexToAddress("0x4004"), EpochReader: stubBlockNumberSource{height: 42}, HTTPClient: client,
	})
	if err != nil {
		t.Fatal(err)
	}
	adapter := &StorageServiceAdapter{service: service, terminator: service, dataSets: chain, identity: storage.ContextIdentity{Payer: payer, ChainID: chainID, RecordKeeper: recordKeeper}, providerHTTP: client}
	adapter.ConfigureTerminationChain(&terminationChainStub{}, newMockWalletPayments(), common.HexToAddress("0x4004"))
	adapter.ConfigureTerminationRelay(sg, reader)
	return adapter
}

func TestTerminationObservationSeparatesProviderOutagesFromBackpressure(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		status       int
		body         string
		transportErr error
		cancel       bool
		wantOutage   bool
		wantError    bool
		wantPending  bool
		wantAbsent   bool
	}{
		{name: "provider server error", status: 500, wantOutage: true, wantError: true},
		{name: "provider unavailable", status: 503, wantOutage: true, wantError: true},
		{name: "provider timeout", transportErr: context.DeadlineExceeded, wantOutage: true, wantError: true},
		{name: "provider network failure", transportErr: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}, wantOutage: true, wantError: true},
		{name: "rate limited", status: 429, wantError: true},
		{name: "unauthorized", status: 401, wantError: true},
		{name: "invalid response", status: 200, body: `{"terminationTxHash":"invalid"}`, wantError: true},
		{name: "caller cancelled", cancel: true, transportErr: context.Canceled, wantError: true},
		{name: "no request", status: 404, wantError: true, wantAbsent: true},
		{name: "pending relay", status: 200, body: `{}`, wantPending: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			adapter := terminationObserver(t, func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodGet || r.URL.Path != "/pdp/data-sets/42/terminate" {
					t.Fatalf("unexpected termination observation %s %s", r.Method, r.URL.Path)
				}
				if tt.transportErr != nil {
					return nil, tt.transportErr
				}
				return &http.Response{StatusCode: tt.status, Body: io.NopCloser(strings.NewReader(tt.body)), Header: http.Header{}, Request: r}, nil
			}, &stubDataSetStateReader{payer: common.HexToAddress("0x1001")})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tt.cancel {
				cancel()
			}
			ended, pending, err := adapter.ObserveTermination(ctx, testTerminationTarget(), TerminationResult{})
			if ended != nil || pending != tt.wantPending || (err != nil) != tt.wantError || errors.Is(err, ErrTerminationObservationUnavailable) != tt.wantOutage ||
				errors.Is(err, ErrTerminationRequestAbsent) != tt.wantAbsent || errors.Is(err, ErrTerminationRelayUnavailable) {
				t.Fatalf("observation = %#v, pending=%t, err=%v; want pending=%t, error=%t, outage=%t, absent=%t", ended, pending, err, tt.wantPending, tt.wantError, tt.wantOutage, tt.wantAbsent)
			}
		})
	}
}

func TestTerminationObservationKeepsChainAndPayerFailuresOutOfFallback(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		chain     *stubDataSetStateReader
		wantError bool
		wantEnded bool
	}{
		{name: "chain unavailable", chain: &stubDataSetStateReader{err: &ProviderUnavailableError{Cause: errors.New("RPC unavailable")}}, wantError: true},
		{name: "payer mismatch", chain: &stubDataSetStateReader{payer: common.HexToAddress("0x2002")}, wantError: true},
		{name: "already terminated", chain: &stubDataSetStateReader{payer: common.HexToAddress("0x1001"), endEpochs: []int64{84}}, wantEnded: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			adapter := terminationObserver(t, func(*http.Request) (*http.Response, error) {
				t.Fatal("provider read must follow a live payer-checked chain record")
				return nil, errors.New("unexpected provider read")
			}, tt.chain)
			ended, pending, err := adapter.ObserveTermination(t.Context(), testTerminationTarget(), TerminationResult{})
			if pending || (ended != nil) != tt.wantEnded || (err != nil) != tt.wantError || errors.Is(err, ErrTerminationObservationUnavailable) || errors.Is(err, ErrTerminationRelayUnavailable) {
				t.Fatalf("observation = %#v, pending=%t, err=%v", ended, pending, err)
			}
		})
	}
}

// Outstanding debt is a decision for the operator, not something to retry, so
// it must never look like a transient provider problem.
func TestNormalizeTerminationErrorReportsPaymentDebtAsBlocked(t *testing.T) {
	t.Parallel()

	shortfall := big.NewInt(4200)
	got := normalizeTerminationError(context.Background(), fmt.Errorf(
		"storage.Service.TerminateService: %w",
		&storage.TerminateServiceDebtError{Shortfall: shortfall},
	))
	if !IsTerminationBlocked(got) {
		t.Fatalf("error = %T %v, want a blocked termination", got, got)
	}
	var blocked *TerminationBlockedError
	if !errors.As(got, &blocked) {
		t.Fatalf("error = %T, want *TerminationBlockedError", got)
	}
	if blocked.Reason != "payment_debt" || blocked.Shortfall.Cmp(shortfall) != 0 {
		t.Fatalf("blocked = %+v, want the payment shortfall preserved", blocked)
	}
	if IsProviderUnavailable(got) {
		t.Fatal("payment debt reported as provider unavailability, which would retry forever")
	}
}

// A termination the provider has accepted but not yet published resolves on its
// own, so it must wait rather than raise operator attention.
func TestNormalizeTerminationErrorTreatsPendingPublicationAsRetryable(t *testing.T) {
	t.Parallel()

	got := normalizeTerminationError(context.Background(), fmt.Errorf(
		"storage.Service.TerminateService: %w",
		&pdp.TerminateServicePendingError{Message: "queued"},
	))
	if !IsProviderUnavailable(got) {
		t.Fatalf("error = %T %v, want provider unavailability", got, got)
	}
	if IsTerminationBlocked(got) {
		t.Fatal("pending publication reported as blocked, which would need operator action")
	}
}

func TestNormalizeTerminationErrorPassesThroughUnknownFailures(t *testing.T) {
	t.Parallel()

	if got := normalizeTerminationError(context.Background(), nil); got != nil {
		t.Fatalf("nil error = %v, want nil", got)
	}
	unknown := errors.New("provider exploded")
	got := normalizeTerminationError(context.Background(), unknown)
	if IsTerminationBlocked(got) {
		t.Fatalf("unknown error = %T, want it left retryable", got)
	}
	if !errors.Is(got, unknown) {
		t.Fatalf("unknown error = %v, want the cause preserved", got)
	}
}

type stubBlockNumberSource struct {
	height uint64
	err    error
}

func (s stubBlockNumberSource) BlockNumber(context.Context) (uint64, error) {
	return s.height, s.err
}

func TestChainEpochReaderReportsChainHead(t *testing.T) {
	t.Parallel()

	epoch, err := NewChainEpochReader(stubBlockNumberSource{height: 4096}).CurrentEpoch(context.Background())
	if err != nil {
		t.Fatalf("CurrentEpoch: %v", err)
	}
	if epoch != 4096 {
		t.Fatalf("epoch = %d, want the observed block number", epoch)
	}
}

// Retirement must never treat an unreadable chain as "the epoch was reached".
func TestChainEpochReaderRefusesToGuess(t *testing.T) {
	t.Parallel()

	cases := map[string]ChainEpochReader{
		"rpc failure":  NewChainEpochReader(stubBlockNumberSource{err: errors.New("rpc down")}),
		"out of range": NewChainEpochReader(stubBlockNumberSource{height: math.MaxUint64}),
		"unconfigured": NewChainEpochReader(nil),
	}
	for name, reader := range cases {
		t.Run(name, func(t *testing.T) {
			epoch, err := reader.CurrentEpoch(context.Background())
			if err == nil {
				t.Fatalf("CurrentEpoch = %d, want an error", epoch)
			}
			if epoch != 0 {
				t.Fatalf("epoch = %d on failure, want 0", epoch)
			}
		})
	}
}

func TestStorageServiceAdapterTerminationRetainsSubmittedEvidence(t *testing.T) {
	target := testTerminationTarget()
	original, confirmed := common.HexToHash("0x123"), common.HexToHash("0x456")
	writeErr := errors.New("could not record submitted transaction")
	for _, tc := range []struct {
		name             string
		direct           bool
		failedSubmission bool
		callbackErr      error
		waitErr          error
		wantErr          error
		wantConfirmed    bool
	}{
		{name: "relay callback"},
		{name: "relay error carries a hash", failedSubmission: true, wantErr: context.DeadlineExceeded},
		{name: "relay persistence failure", callbackErr: writeErr, wantErr: writeErr},
		{name: "direct receipt timeout", direct: true, waitErr: context.DeadlineExceeded, wantErr: context.DeadlineExceeded},
		{name: "direct persistence failure", direct: true, callbackErr: writeErr, wantErr: writeErr},
		{name: "direct confirmed", direct: true, wantConfirmed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &stubStorageServiceTerminator{submittedHash: original}
			if tc.failedSubmission {
				stub.submitErr = &storage.TerminateServiceError{
					Stage: storage.TerminateServiceStageSubmit, Cause: context.DeadlineExceeded,
					Submission: &storage.TerminateServiceSubmission{DataSetID: target.DataSetID, ProviderID: target.ProviderID, TransactionID: original.Hex()},
				}
			}
			if tc.waitErr != nil {
				stub.waitErr = &storage.TerminateServiceError{
					Stage: storage.TerminateServiceStageWait, Cause: tc.waitErr,
					Submission: &storage.TerminateServiceSubmission{DataSetID: target.DataSetID, Direct: true, TransactionID: original.Hex()},
				}
			}
			if tc.wantConfirmed {
				stub.waitResult = &storage.TerminateServiceResult{DataSetID: target.DataSetID, TxHash: &original, ConfirmedTxHash: &confirmed, EndEpoch: 84}
			}
			state := &stubDataSetStateReader{err: errors.New("unexpected service state read"), errFrom: 1}
			adapter := terminationAdapter(stub, state)
			terminate := adapter.TerminateService
			if tc.direct {
				terminate = adapter.TerminateServiceDirect
			}
			calls := 0
			got, err := terminate(t.Context(), target, TerminationHooks{OnSubmitted: func(hash string) error {
				calls++
				if hash != original.Hex() || stub.waitCalls != 0 {
					t.Fatalf("submitted hash=%s after %d waits", hash, stub.waitCalls)
				}
				return tc.callbackErr
			}})
			wantWaits := 0
			if tc.direct && tc.callbackErr == nil {
				wantWaits = 1
			}
			if calls != 1 || len(stub.calls) != 1 || stub.calls[0].SkipProvider != tc.direct ||
				stub.waitCalls != wantWaits || state.reads != 1 ||
				!errors.Is(err, tc.wantErr) || errors.Is(err, ErrTerminationNotSent) || errors.Is(err, ErrTerminationTransactionNotSent) ||
				got == nil || got.TxHash != original.Hex() {
				t.Fatalf("result=%+v err=%v callbacks=%d requests=%d waits=%d", got, err, calls, len(stub.calls), stub.waitCalls)
			}
			if tc.wantConfirmed {
				if got.ConfirmedTxHash != confirmed.Hex() || got.EndEpoch == nil || *got.EndEpoch != 84 ||
					got.ReceiptStatus == nil || *got.ReceiptStatus != ethtypes.ReceiptStatusSuccessful {
					t.Fatalf("confirmed evidence = %+v", got)
				}
			} else if got.EndEpoch != nil || got.ReceiptStatus != nil {
				t.Fatalf("pending evidence = %+v", got)
			}
		})
	}
}

func TestStorageServiceAdapterRejectsConflictingTerminationEvidence(t *testing.T) {
	target := testTerminationTarget()
	original, other := common.HexToHash("0x123"), common.HexToHash("0x456")
	for _, tc := range []struct {
		name   string
		result storage.TerminateServiceResult
	}{
		{"different hash", storage.TerminateServiceResult{DataSetID: target.DataSetID, TxHash: &other}},
		{"different data set", storage.TerminateServiceResult{DataSetID: sdktypes.NewBigInt(43), TxHash: &original}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &stubStorageServiceTerminator{submittedHash: original, waitResult: &tc.result}
			got, err := terminationAdapter(stub, runningService()).TerminateServiceDirect(t.Context(), target, TerminationHooks{})
			if !errors.Is(err, ErrTerminationEvidenceConflict) || got == nil || got.TxHash != original.Hex() || got.EndEpoch != nil {
				t.Fatalf("conflicting evidence = %+v err=%v", got, err)
			}
		})
	}
}

func TestStorageServiceAdapterTerminationRequiresDirectConfirmationEvidence(t *testing.T) {
	original := common.HexToHash("0x123")
	for _, tc := range []struct {
		name      string
		confirmed *common.Hash
		epoch     sdktypes.Epoch
	}{
		{name: "missing confirmation hash", epoch: 84},
		{name: "zero confirmation hash", confirmed: new(common.Hash), epoch: 84},
		{name: "zero termination epoch", confirmed: &original},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &stubStorageServiceTerminator{
				submittedHash: original,
				waitResult:    &storage.TerminateServiceResult{DataSetID: testTerminationTarget().DataSetID, TxHash: &original, ConfirmedTxHash: tc.confirmed, EndEpoch: tc.epoch},
			}
			state := &stubDataSetStateReader{err: errors.New("unexpected service state read"), errFrom: 1}
			adapter := terminationAdapter(stub, state)
			got, err := adapter.TerminateServiceDirect(t.Context(), testTerminationTarget(), TerminationHooks{})
			confirmed := ""
			if tc.confirmed != nil && *tc.confirmed != (common.Hash{}) {
				confirmed = tc.confirmed.Hex()
			}
			if err != nil || got == nil || got.TxHash != original.Hex() || got.ConfirmedTxHash != confirmed || got.EndEpoch != nil || got.ReceiptStatus != nil {
				t.Fatalf("incomplete direct confirmation=%#v, error=%v", got, err)
			}
			if len(stub.calls) != 1 || !stub.calls[0].SkipProvider || state.reads != 1 {
				t.Fatalf("requests=%#v, chain reads=%d", stub.calls, state.reads)
			}
		})
	}
}

func TestTerminationAfterRelayEndsBeforeFirstObservation(t *testing.T) {
	original, confirmed := common.HexToHash("0x123"), common.HexToHash("0x456")
	for _, tc := range []struct {
		name            string
		providerOffline bool
		receipt         *ethtypes.Receipt
		wantReceipt     bool
	}{
		{name: "published transaction", receipt: &ethtypes.Receipt{TxHash: confirmed, Status: ethtypes.ReceiptStatusSuccessful}, wantReceipt: true},
		{name: "provider unavailable", providerOffline: true},
		{name: "receipt unavailable"},
		{name: "receipt does not match", receipt: &ethtypes.Receipt{TxHash: original, Status: ethtypes.ReceiptStatusSuccessful}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			posts, gets := 0, 0
			state := runningService()
			adapter := terminationObserver(t, func(req *http.Request) (*http.Response, error) {
				status, body := http.StatusAccepted, ""
				if req.Method == http.MethodPost {
					posts++
				} else {
					gets++
					if tc.providerOffline {
						return nil, errors.New("unavailable")
					}
					status = http.StatusOK
					body = fmt.Sprintf(`{"terminationTxHash":%q,"confirmedTxHash":%q,"fwssTerminated":true,"serviceTerminationEpoch":91}`, original.Hex(), confirmed.Hex())
				}
				return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
			}, state)
			chain := &terminationChainStub{receipt: tc.receipt}
			adapter.terminationChain = chain
			target := testTerminationTarget()
			submitted, err := adapter.TerminateService(t.Context(), target, TerminationHooks{})
			if err != nil || submitted == nil || submitted.TxHash != "" || posts != 1 || gets != 0 {
				t.Fatalf("submit=%+v err=%v", submitted, err)
			}
			state.endEpochs = []int64{84}
			result, pending, err := adapter.ObserveTermination(t.Context(), target, *submitted)
			if err != nil || pending || result == nil || result.EndEpoch == nil || *result.EndEpoch != 84 || posts != 1 || gets != 1 {
				t.Fatalf("completion=%+v err=%v posts=%d gets=%d", result, err, posts, gets)
			}
			if tc.providerOffline {
				if result.TxHash != "" || result.ConfirmedTxHash != "" || result.ReceiptStatus != nil || len(chain.queried) != 0 {
					t.Fatalf("invented evidence: %+v", result)
				}
				return
			}
			if result.TxHash != original.Hex() || result.ConfirmedTxHash != confirmed.Hex() || len(chain.queried) != 1 || chain.queried[0] != confirmed ||
				(result.ReceiptStatus != nil) != tc.wantReceipt || (tc.wantReceipt && *result.ReceiptStatus != ethtypes.ReceiptStatusSuccessful) {
				t.Fatalf("saved evidence=%+v queries=%v", result, chain.queried)
			}
		})
	}
}

func TestTerminationSDKRecoversLateRelayHashesAndUsesTheChainEndEpoch(t *testing.T) {
	original, confirmed := common.HexToHash("0x123"), common.HexToHash("0x456")
	state := runningService()
	posts, gets := 0, 0
	adapter := terminationObserver(t, func(r *http.Request) (*http.Response, error) {
		status, body := http.StatusAccepted, ""
		if r.Method == http.MethodPost {
			posts++
		} else {
			gets++
			hash := original
			if gets > 1 {
				hash = common.HexToHash("0x789")
			}
			status = http.StatusOK
			body = fmt.Sprintf(`{"terminationTxHash":%q,"confirmedTxHash":%q,"fwssTerminated":true,"serviceTerminationEpoch":84}`, hash.Hex(), confirmed.Hex())
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}, Request: r}, nil
	}, state)
	target := testTerminationTarget()
	submitted, err := adapter.TerminateService(t.Context(), target, TerminationHooks{})
	if err != nil || submitted == nil || submitted.TxHash != "" || submitted.EndEpoch != nil || posts != 1 || gets != 0 {
		t.Fatalf("submission=%+v err=%v posts=%d gets=%d", submitted, err, posts, gets)
	}
	known, pending, err := adapter.ObserveTermination(t.Context(), target, *submitted)
	if err != nil || !pending || known == nil || known.TxHash != original.Hex() || known.ConfirmedTxHash != confirmed.Hex() || known.EndEpoch != nil || known.ReceiptStatus != nil {
		t.Fatalf("observation=%+v pending=%t err=%v", known, pending, err)
	}
	got, pending, err := adapter.ObserveTermination(t.Context(), target, *known)
	if !errors.Is(err, ErrTerminationEvidenceConflict) || !pending || got == nil || got.TxHash != original.Hex() || got.ConfirmedTxHash != confirmed.Hex() {
		t.Fatalf("conflicting observation=%+v pending=%t err=%v", got, pending, err)
	}
	state.endEpochs = []int64{91}
	ended, pending, err := adapter.ObserveTermination(t.Context(), target, *known)
	if err != nil || pending || ended == nil || ended.EndEpoch == nil || *ended.EndEpoch != 91 || posts != 1 || gets != 2 {
		t.Fatalf("end=%+v pending=%t err=%v posts=%d gets=%d", ended, pending, err, posts, gets)
	}
}

type terminationChainStub struct {
	stubBlockNumberSource
	receipt    *ethtypes.Receipt
	receiptErr error
	tx         *ethtypes.Transaction
	txErr      error
	pending    bool
	queried    []common.Hash
}

func (c *terminationChainStub) TransactionReceipt(_ context.Context, hash common.Hash) (*ethtypes.Receipt, error) {
	c.queried = append(c.queried, hash)
	return c.receipt, c.receiptErr
}

func (c *terminationChainStub) TransactionByHash(_ context.Context, hash common.Hash) (*ethtypes.Transaction, bool, error) {
	c.queried = append(c.queried, hash)
	return c.tx, c.pending, c.txErr
}

func TestTerminationDoesNotCombineUnrelatedPartialReports(t *testing.T) {
	a, b := common.HexToHash("0x123"), common.HexToHash("0x456")
	for _, tc := range []struct {
		name  string
		known TerminationResult
		body  string
	}{
		{"original first", TerminationResult{TxHash: a.Hex()}, fmt.Sprintf(`{"confirmedTxHash":%q}`, b.Hex())},
		{"confirmed first", TerminationResult{ConfirmedTxHash: b.Hex()}, fmt.Sprintf(`{"terminationTxHash":%q}`, a.Hex())},
	} {
		t.Run(tc.name, func(t *testing.T) {
			adapter := terminationObserver(t, func(req *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(tc.body)), Header: http.Header{}, Request: req}, nil
			}, runningService())
			chain := &terminationChainStub{receipt: &ethtypes.Receipt{TxHash: b, Status: ethtypes.ReceiptStatusFailed}}
			adapter.terminationChain = chain
			got, pending, err := adapter.ObserveTermination(t.Context(), testTerminationTarget(), tc.known)
			if !errors.Is(err, ErrTerminationEvidenceConflict) || !pending || got == nil || *got != tc.known || len(chain.queried) != 0 {
				t.Fatalf("unrelated hashes merged: got=%+v err=%v queried=%v", got, err, chain.queried)
			}
		})
	}
}

func TestTerminationObservationChecksSavedTransactionWithoutInferringAnEpoch(t *testing.T) {
	tx := ethtypes.NewTx(&ethtypes.LegacyTx{Nonce: 7})
	original, replacement := tx.Hash(), common.HexToHash("0x456")
	rpcErr := errors.New("receipt RPC unavailable")
	for _, tc := range []struct {
		name           string
		providerStatus int
		providerBody   string
		chain          terminationChainStub
		epochs         []int64
		wantHash       common.Hash
		wantConfirmed  common.Hash
		wantErr        error
		wantEpoch      bool
		direct         bool
		wantReceipt    *uint64
	}{
		{name: "provider missing and RPC failed", providerStatus: 404, chain: terminationChainStub{receiptErr: rpcErr}, wantHash: original, wantErr: rpcErr},
		{name: "transaction not found", providerStatus: 404, chain: terminationChainStub{receiptErr: ethereum.NotFound, txErr: ethereum.NotFound}, wantHash: original, wantErr: ethereum.NotFound},
		{name: "original pending", providerStatus: 503, chain: terminationChainStub{receiptErr: ethereum.NotFound, tx: tx, pending: true}, wantHash: original},
		{name: "failed receipt", providerStatus: 404, chain: terminationChainStub{receipt: &ethtypes.Receipt{TxHash: original, Status: ethtypes.ReceiptStatusFailed}}, wantHash: original, wantConfirmed: original, wantErr: ErrTerminationTransactionFailed, wantReceipt: new(uint64(0))},
		{name: "wallet reverted as relay ended service", direct: true, chain: terminationChainStub{receipt: &ethtypes.Receipt{TxHash: original, Status: ethtypes.ReceiptStatusFailed}}, epochs: []int64{0, 84}, wantHash: original, wantConfirmed: original, wantReceipt: new(uint64(0)), wantEpoch: true},
		{name: "replacement receipt without epoch", providerStatus: 200, providerBody: fmt.Sprintf(`{"terminationTxHash":%q,"confirmedTxHash":%q}`, original.Hex(), replacement.Hex()), chain: terminationChainStub{receipt: &ethtypes.Receipt{TxHash: replacement, Status: ethtypes.ReceiptStatusSuccessful}}, wantHash: replacement, wantConfirmed: replacement, wantReceipt: new(uint64(1))},
		{name: "replacement receipt and verified epoch", providerStatus: 200, providerBody: fmt.Sprintf(`{"terminationTxHash":%q,"confirmedTxHash":%q}`, original.Hex(), replacement.Hex()), chain: terminationChainStub{receipt: &ethtypes.Receipt{TxHash: replacement, Status: ethtypes.ReceiptStatusSuccessful}}, epochs: []int64{0, 84}, wantHash: replacement, wantConfirmed: replacement, wantEpoch: true, wantReceipt: new(uint64(1))},
		{name: "direct pending ignores preceding provider request", direct: true, providerStatus: 200, providerBody: fmt.Sprintf(`{"terminationTxHash":%q}`, replacement.Hex()), chain: terminationChainStub{receiptErr: ethereum.NotFound, tx: tx, pending: true}, wantHash: original},
		{name: "direct confirmed ignores preceding provider request", direct: true, providerStatus: 200, providerBody: fmt.Sprintf(`{"terminationTxHash":%q}`, replacement.Hex()), chain: terminationChainStub{receipt: &ethtypes.Receipt{TxHash: original, Status: ethtypes.ReceiptStatusSuccessful}}, epochs: []int64{0, 84}, wantHash: original, wantConfirmed: original, wantEpoch: true, wantReceipt: new(uint64(1))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			adapter := terminationObserver(t, func(req *http.Request) (*http.Response, error) {
				if tc.direct {
					t.Fatal("direct attempt consulted the provider's preceding request")
				}
				return &http.Response{StatusCode: tc.providerStatus, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(tc.providerBody)), Request: req}, nil
			}, &stubDataSetStateReader{endEpochs: tc.epochs, payer: common.HexToAddress("0x1001")})
			adapter.ConfigureTerminationChain(&tc.chain, nil, common.Address{})
			observe := adapter.ObserveTermination
			if tc.direct {
				observe = adapter.ObserveTerminationDirect
			}
			got, pending, err := observe(t.Context(), testTerminationTarget(), TerminationResult{TxHash: original.Hex()})
			if got == nil || got.TxHash != original.Hex() || (got.EndEpoch != nil) != tc.wantEpoch || pending == tc.wantEpoch || (tc.wantErr != nil && !errors.Is(err, tc.wantErr)) {
				t.Fatalf("observation=%#v pending=%t error=%v", got, pending, err)
			}
			if tc.wantConfirmed == (common.Hash{}) && got.ConfirmedTxHash != "" || tc.wantConfirmed != (common.Hash{}) && got.ConfirmedTxHash != tc.wantConfirmed.Hex() {
				t.Fatalf("confirmed hash=%q, want %s", got.ConfirmedTxHash, tc.wantConfirmed)
			}
			if tc.wantReceipt == nil {
				if got.ReceiptStatus != nil {
					t.Fatalf("receipt status = %d, want unknown", *got.ReceiptStatus)
				}
			} else if got.ReceiptStatus == nil || *got.ReceiptStatus != *tc.wantReceipt {
				t.Fatalf("receipt status = %v, want %d", got.ReceiptStatus, *tc.wantReceipt)
			}
			if len(tc.chain.queried) == 0 || tc.chain.queried[0] != tc.wantHash {
				t.Fatalf("queried hashes=%v, want %s", tc.chain.queried, tc.wantHash)
			}
			if tc.wantEpoch && (*got.EndEpoch != 84 || err != nil) {
				t.Fatalf("confirmed result=%#v error=%v", got, err)
			}
			if !tc.wantEpoch && !tc.direct {
				if httpErr, ok := errors.AsType[*pdp.HTTPError](err); (tc.providerStatus >= 400) && (!ok || httpErr.StatusCode != tc.providerStatus) {
					t.Fatalf("provider diagnostic missing from error: %v", err)
				}
			}
		})
	}
}
