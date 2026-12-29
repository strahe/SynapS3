package synapse

import (
	"context"
	"errors"
	"io"
	"math/big"
	"net"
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
			if tc.wantErr != ErrTerminationRelayUnavailable {
				return
			}
			hash := common.HexToHash("0x123")
			chain := &terminationChainStub{receipt: &ethtypes.Receipt{TxHash: hash, Status: ethtypes.ReceiptStatusFailed}}
			adapter.terminationChain = chain
			got, pending, err = adapter.ObserveTermination(t.Context(), target, TerminationResult{TxHash: hash.Hex()})
			if !pending || got == nil || got.ReceiptStatus == nil || *got.ReceiptStatus != ethtypes.ReceiptStatusFailed || !errors.Is(err, ErrTerminationTransactionFailed) {
				t.Fatalf("saved transaction not checked after registry removal: result=%+v pending=%t err=%v", got, pending, err)
			}
		})
	}
}

func TestTerminationSDKLeavesStatusPollingAndRetryAfterToRecovery(t *testing.T) {
	for _, tc := range []struct {
		name         string
		submitStatus int
		responseBody string
		wantPosts    int
	}{
		{"accepted relay then rate limited", http.StatusAccepted, "", 1},
		{"already queued then rate limited", http.StatusConflict, `{"code":1,"message":"queued"}`, 1},
		{"rate limited then dial fails and status is absent", http.StatusTooManyRequests, "", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				posts, gets := 0, 0
				dialErr := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
				adapter := terminationObserver(t, func(r *http.Request) (*http.Response, error) {
					if r.URL.Path != "/pdp/data-sets/42/terminate" {
						t.Fatalf("unexpected termination URL: %s", r.URL)
					}
					status, body, headers := tc.submitStatus, tc.responseBody, http.Header{}
					switch r.Method {
					case http.MethodPost:
						posts++
						if posts > 1 {
							return nil, dialErr
						}
					case http.MethodGet:
						gets++
						status, body = http.StatusNotFound, ""
						if tc.wantPosts == 1 {
							status = http.StatusTooManyRequests
							headers.Set("Retry-After", "60")
						}
					default:
						t.Fatalf("unexpected method %s", r.Method)
					}
					return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: headers, Request: r}, nil
				}, runningService())
				target := testTerminationTarget()
				result, err := adapter.TerminateService(t.Context(), target, TerminationHooks{BeforeDirect: func() error {
					t.Fatal("unexpected wallet submission")
					return nil
				}})
				if posts != tc.wantPosts || gets != 0 || result == nil || result.TxHash != "" || result.EndEpoch != nil || errors.Is(err, ErrTerminationNotSent) {
					t.Fatalf("submission posts=%d gets=%d result=%+v err=%v", posts, gets, result, err)
				}
				if tc.wantPosts == 1 && err != nil || tc.wantPosts == 2 && (!errors.Is(err, dialErr) || !errors.Is(err, ErrTerminationTransactionNotSent)) {
					t.Fatalf("unexpected relay evidence: %v", err)
				}
				started := time.Now()
				got, pending, err := adapter.ObserveTermination(t.Context(), target, *result)
				if posts != tc.wantPosts || gets != 1 || pending || got != nil || !time.Now().Equal(started) {
					t.Fatalf("status posts=%d gets=%d pending=%t got=%+v err=%v", posts, gets, pending, got, err)
				}
				if tc.wantPosts == 2 {
					if !errors.Is(err, ErrTerminationRequestAbsent) || errors.Is(err, ErrTerminationNotSent) || errors.Is(err, ErrTerminationRelayUnavailable) {
						t.Fatalf("unexpected missing-status evidence: %v", err)
					}
				} else if rateLimit, ok := errors.AsType[*pdp.HTTPError](err); !ok || rateLimit.StatusCode != http.StatusTooManyRequests || rateLimit.RetryAfter != time.Minute {
					t.Fatalf("lost Retry-After: %v", err)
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
}

type terminationWallet struct {
	calls int
	err   error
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

func (*terminationWallet) WaitForTermination(_ context.Context, _ sdktypes.BigInt, hash common.Hash, _ time.Duration, _ []warmstorage.WriteOption) (*sdktypes.WriteResult, sdktypes.Epoch, error) {
	return &sdktypes.WriteResult{Receipt: &ethtypes.Receipt{TxHash: hash, Status: ethtypes.ReceiptStatusSuccessful}}, 101, nil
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
