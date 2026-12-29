package synapse

import (
	"context"
	"errors"
	"io"
	"math/big"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/strahe/synapse-go/payments"
	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/spregistry"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
	"github.com/strahe/synapse-go/warmstorage"
)

type terminationRegistryRPC struct {
	spregistry.EthClient
	err error
}

func (r terminationRegistryRPC) CallContract(_ context.Context, msg ethereum.CallMsg, _ *big.Int) ([]byte, error) {
	if len(msg.Data) != 68 || new(big.Int).SetBytes(msg.Data[4:36]).Cmp(testTerminationTarget().ProviderID.Big()) != 0 {
		return nil, errors.New("unexpected registry query")
	}
	return nil, r.err
}

type terminationCatalog struct {
	storage.DataSetCatalog
	storage.DataSetSnapshotReader
}

func TestTerminationObservationRequiresDefinitiveRegistryAbsence(t *testing.T) {
	target := testTerminationTarget()
	payer := common.HexToAddress("0x1001")
	ref, err := storage.NewDataSetRef(target.ProviderID, target.DataSetID, target.ClientDataSetID)
	if err != nil {
		t.Fatal(err)
	}
	rpcErr := errors.New("registry RPC unavailable")
	for _, tc := range []struct {
		name           string
		registryErr    error
		missingDataSet bool
		wantErr        error
	}{
		{"provider unregistered", errors.New("execution reverted: Provider does not exist"), false, ErrTerminationRelayUnavailable},
		{"registry RPC failure", rpcErr, false, rpcErr},
		{"unrelated missing record", nil, true, warmstorage.ErrNotFound},
		{"partial registry failure", errors.Join(spregistry.ErrNotFound, rpcErr), false, rpcErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry, err := spregistry.New(spregistry.Options{
				Client: terminationRegistryRPC{err: tc.registryErr}, Address: common.HexToAddress("0x3003"),
			})
			if err != nil {
				t.Fatal(err)
			}
			reader := testDataSetReader(ref, payer)
			if tc.missingDataSet {
				reader.record.DataSetID = sdktypes.NewBigInt(43)
			}
			resolver, err := storage.NewServiceResolver(storage.ServiceResolverOptions{
				Payer: payer, SPRegistry: registry, WarmStorage: terminationCatalog{DataSetSnapshotReader: reader},
				NewContext: func(storage.Provider, storage.ContextFactoryOptions) (*storage.ProviderContext, error) {
					return nil, errors.New("unexpected provider context")
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			service, err := storage.New(storage.Options{ContextResolver: resolver, PayerAddress: payer})
			if err != nil {
				t.Fatal(err)
			}
			adapter := terminationAdapter(service, runningService())
			adapter.service = service
			got, pending, err := adapter.ObserveTermination(t.Context(), target, TerminationResult{})
			if got != nil || pending || !errors.Is(err, tc.wantErr) || errors.Is(err, ErrTerminationRelayUnavailable) != (tc.wantErr == ErrTerminationRelayUnavailable) ||
				errors.Is(err, ErrTerminationObservationUnavailable) {
				t.Fatalf("unexpected registry classification: result=%+v pending=%t err=%v", got, pending, err)
			}
			hash := common.HexToHash("0x123")
			chain := &terminationChainStub{receipt: &ethtypes.Receipt{TxHash: hash, Status: ethtypes.ReceiptStatusFailed}}
			adapter.terminationChain = chain
			got, pending, err = adapter.ObserveTermination(t.Context(), target, TerminationResult{TxHash: hash.Hex()})
			if !pending || got == nil || got.ReceiptStatus == nil || *got.ReceiptStatus != ethtypes.ReceiptStatusFailed ||
				!errors.Is(err, ErrTerminationTransactionFailed) || !errors.Is(err, tc.wantErr) || TerminationRecheckComplete(err) != (tc.wantErr == ErrTerminationRelayUnavailable) {
				t.Fatalf("unexpected receipt and registry result: result=%+v pending=%t err=%v", got, pending, err)
			}
			if TerminationRecheckComplete(errors.Join(err, rpcErr)) {
				t.Fatal("a mixed RPC failure permitted another transaction")
			}
		})
	}
}

func TestTerminationSDKLeavesStatusPollingAndRetryAfterToRecovery(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		delay  string
		wait   time.Duration
	}{
		{"accepted", http.StatusAccepted, "", "", 0},
		{"already queued", http.StatusConflict, `{"code":1,"message":"queued"}`, "", 0},
		{"limited without deadline", http.StatusTooManyRequests, "", "", 0},
		{"limited beyond submission timeout", http.StatusTooManyRequests, "", "300", 5 * time.Minute},
		{"unavailable with deadline", http.StatusServiceUnavailable, "", "300", 5 * time.Minute},
		{"unavailable with HTTP date", http.StatusServiceUnavailable, "", "date", 5 * time.Minute},
		{"malformed deadline", http.StatusServiceUnavailable, "", "invalid", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				posts, gets := 0, 0
				adapter := terminationObserver(t, func(r *http.Request) (*http.Response, error) {
					if r.URL.Path != "/pdp/data-sets/42/terminate" {
						t.Fatalf("unexpected termination URL: %s", r.URL)
					}
					status, body, header := tc.status, tc.body, tc.delay
					switch r.Method {
					case http.MethodPost:
						posts++
						if header == "date" {
							header = start.Add(tc.wait).UTC().Format(http.TimeFormat)
						}
					case http.MethodGet:
						gets++
						status, body, header = http.StatusTooManyRequests, "", "60"
					default:
						t.Fatalf("unexpected method %s", r.Method)
					}
					headers := http.Header{}
					if header != "" {
						headers.Set("Retry-After", header)
					}
					return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: headers, Request: r}, nil
				}, runningService())
				target := testTerminationTarget()
				result, err := adapter.TerminateService(t.Context(), target, TerminationHooks{BeforeDirect: func() error {
					t.Fatal("unexpected wallet submission")
					return nil
				}})
				wantErr := tc.status == http.StatusTooManyRequests || tc.status == http.StatusServiceUnavailable
				if posts != 1 || gets != 0 || result == nil || !result.RelayRequested || result.TxHash != "" || result.EndEpoch != nil ||
					!time.Now().Equal(start) || (err != nil) != wantErr || errors.Is(err, ErrTerminationNotSent) || errors.Is(err, ErrTerminationTransactionNotSent) != wantErr {
					t.Fatalf("submission posts=%d gets=%d result=%+v err=%v", posts, gets, result, err)
				}
				if tc.status == http.StatusServiceUnavailable {
					if _, ok := errors.AsType[*pdp.TerminateServiceNotSupportedError](err); !ok {
						t.Fatalf("lost SDK error: %v", err)
					}
				}
				until := TerminationRetryAt(err)
				if (tc.wait == 0 && !until.IsZero()) || (tc.wait > 0 && !until.Equal(start.Add(tc.wait))) {
					t.Fatalf("POST deadline = %v, expected delay %v", until, tc.wait)
				}
				if wantErr {
					return
				}
				got, pending, err := adapter.ObserveTermination(t.Context(), target, *result)
				if posts != 1 || gets != 1 || pending || got != nil || !TerminationRetryAt(err).Equal(start.Add(time.Minute)) {
					t.Fatalf("status posts=%d gets=%d pending=%t got=%+v err=%v", posts, gets, pending, got, err)
				}
			})
		})
	}
}

func TestTerminationSDKRejectsChangedClientBindingBeforePolling(t *testing.T) {
	target := testTerminationTarget()
	target.ClientDataSetID = sdktypes.NewBigInt(0)
	reader := &removalStorageStub{info: &warmstorage.DataSetInfo{
		DataSetID: target.DataSetID, ProviderID: target.ProviderID, ClientDataSetID: target.ClientDataSetID, Payer: common.HexToAddress("0x1001"),
	}}
	adapter := terminationObserver(t, func(*http.Request) (*http.Response, error) {
		t.Fatal("queried a different data set binding")
		return nil, errors.New("unexpected request")
	}, reader)
	_, _, err := adapter.ObserveTermination(t.Context(), target, TerminationResult{})
	if !errors.Is(err, ErrTerminationTargetMismatch) {
		t.Fatalf("changed SDK client ID: %v", err)
	}
	if _, err := adapter.TerminateService(t.Context(), target, TerminationHooks{}); !errors.Is(err, ErrTerminationTargetMismatch) || !errors.Is(err, ErrTerminationNotSent) {
		t.Fatalf("sent a termination for a changed binding: %v", err)
	}
}

type terminationWallet struct {
	calls   int
	err     error
	receipt *ethtypes.Receipt
	waitErr error
}

func (w *terminationWallet) TerminateDataSet(_ context.Context, id sdktypes.BigInt, _ storage.FWSSTerminationOptions) (*sdktypes.WriteResult, error) {
	w.calls++
	if !id.Equal(testTerminationTarget().DataSetID) {
		return nil, errors.New("unexpected wallet target")
	}
	if w.err != nil {
		return nil, w.err
	}
	return &sdktypes.WriteResult{Hash: common.HexToHash("0x123")}, nil
}

func (w *terminationWallet) WaitForTermination(_ context.Context, _ sdktypes.BigInt, hash common.Hash, _ time.Duration, _ []warmstorage.WriteOption) (*sdktypes.WriteResult, sdktypes.Epoch, error) {
	if w.waitErr != nil {
		return &sdktypes.WriteResult{Receipt: w.receipt}, 0, w.waitErr
	}
	return &sdktypes.WriteResult{Receipt: &ethtypes.Receipt{TxHash: hash, Status: ethtypes.ReceiptStatusSuccessful}}, 101, nil
}

func TestDirectTerminationPreservesReceiptWhenAnotherRequestEndsService(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status uint64
	}{
		{"reverted", ethtypes.ReceiptStatusFailed},
		{"successful without matching event", ethtypes.ReceiptStatusSuccessful},
	} {
		t.Run(tc.name, func(t *testing.T) {
			confirmed := common.HexToHash("0x456")
			wallet := &terminationWallet{receipt: &ethtypes.Receipt{TxHash: confirmed, Status: tc.status}, waitErr: errors.New("no termination event")}
			service, err := storage.New(storage.Options{DataSetTerminator: wallet})
			if err != nil {
				t.Fatal(err)
			}
			state := runningService()
			adapter := terminationAdapter(service, state)
			target := testTerminationTarget()
			result, err := adapter.TerminateServiceDirect(t.Context(), target, TerminationHooks{})
			if !errors.Is(err, wallet.waitErr) || result == nil || result.TxHash != common.HexToHash("0x123").Hex() || result.ConfirmedTxHash != confirmed.Hex() ||
				result.ReceiptStatus == nil || *result.ReceiptStatus != tc.status || result.EndEpoch != nil {
				t.Fatalf("direct evidence=%+v err=%v", result, err)
			}
			state.endEpochs = []int64{84}
			ended, pending, err := adapter.ObserveTerminationDirect(t.Context(), target, *result)
			if err != nil || pending || ended == nil || ended.EndEpoch == nil || *ended.EndEpoch != 84 || ended.ReceiptStatus == nil || *ended.ReceiptStatus != tc.status || wallet.calls != 1 {
				t.Fatalf("ended=%+v err=%v calls=%d", ended, err, wallet.calls)
			}
		})
	}
}

func TestDirectTerminationSDKChecksPaymentDebtAndClassifiesBroadcasts(t *testing.T) {
	rpcErr := errors.New("RPC unavailable")
	prepareErr := errors.New("gas estimate failed")
	broadcastErr := &sdktypes.BroadcastError{Cause: rpcErr}
	for _, tc := range []struct {
		name                            string
		account                         *payments.AccountState
		accountErr, epochErr, walletErr error
		wantDebt, wantWallet            bool
	}{
		{name: "at settlement boundary", account: accountStateWithRate(30, 10, 2), wantWallet: true},
		{name: "debt", account: accountStateWithRate(29, 10, 2), wantDebt: true},
		{name: "missing balance", account: &payments.AccountState{LockupRate: big.NewInt(1)}},
		{name: "missing account"},
		{name: "account RPC failed", accountErr: rpcErr},
		{name: "epoch RPC failed", account: accountState(30), epochErr: rpcErr},
		{name: "wallet preparation failed", account: accountState(30), walletErr: prepareErr, wantWallet: true},
		{name: "wallet broadcast uncertain", account: accountState(30), walletErr: broadcastErr, wantWallet: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wallet := &terminationWallet{err: tc.walletErr}
			service, err := storage.New(storage.Options{DataSetTerminator: wallet})
			if err != nil {
				t.Fatal(err)
			}
			adapter := terminationAdapter(service, runningService())
			chain := &terminationChainStub{stubBlockNumberSource: stubBlockNumberSource{height: 10, err: tc.epochErr}}
			pay := newMockWalletPayments()
			pay.accountInfoFunc = func(_ context.Context, token, payer common.Address) (*payments.AccountState, error) {
				if token != common.HexToAddress("0x4004") || payer != adapter.identity.Payer {
					t.Fatalf("checking wrong payment account: %s / %s", token, payer)
				}
				return tc.account, tc.accountErr
			}
			adapter.ConfigureTerminationChain(chain, pay, common.HexToAddress("0x4004"))
			var admitted bool
			result, err := adapter.TerminateServiceDirect(t.Context(), testTerminationTarget(), TerminationHooks{
				BeforeDirect: func() error {
					if wallet.calls != 0 {
						t.Fatal("wallet called before authorization")
					}
					admitted = true
					return nil
				},
			})
			if admitted != tc.wantWallet || (wallet.calls == 1) != tc.wantWallet || wallet.calls > 1 || IsTerminationBlocked(err) != tc.wantDebt {
				t.Fatalf("wallet admitted=%t calls=%d err=%v", admitted, wallet.calls, err)
			}
			if tc.wantWallet && tc.walletErr == nil {
				if err != nil || result == nil || result.EndEpoch == nil || *result.EndEpoch != 101 {
					t.Fatalf("direct result=%+v err=%v", result, err)
				}
				return
			}
			if err == nil || errors.Is(err, ErrTerminationNotSent) != (tc.walletErr != broadcastErr) || errors.Is(err, ErrTerminationTransactionNotSent) ||
				(tc.walletErr != nil && !errors.Is(err, tc.walletErr)) {
				t.Fatalf("wrong wallet submission evidence: %v", err)
			}
		})
	}
}
