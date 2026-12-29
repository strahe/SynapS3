package task_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storageremoval"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/strahe/synapse-go/costs"
	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/piece"
	"github.com/strahe/synapse-go/signer"
	"github.com/strahe/synapse-go/spregistry"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
	"github.com/strahe/synapse-go/warmstorage"
)

type legacyDataSetChain struct {
	storage.DataSetCatalog
	storage.FWSSDataSetReader
	storage.PDPProviderSource
	url      string
	record   warmstorage.DataSetInfo
	metadata map[string]string
	err      error
}

func (c *legacyDataSetChain) GetDataSet(context.Context, sdktypes.BigInt) (*warmstorage.DataSetInfo, error) {
	return &c.record, c.err
}

func (c *legacyDataSetChain) GetDataSetWithMetadata(context.Context, sdktypes.BigInt) (*warmstorage.DataSetInfo, map[string]string, error) {
	return &c.record, c.metadata, c.err
}

func (c *legacyDataSetChain) GetPDPProvider(_ context.Context, id sdktypes.BigInt) (*spregistry.PDPProvider, error) {
	return &spregistry.PDPProvider{
		Info: spregistry.ProviderInfo{ID: id}, Offering: spregistry.PDPOffering{ServiceURL: c.url},
	}, nil
}

func (chain *legacyDataSetChain) adapter(t *testing.T) *synapse.StorageServiceAdapter {
	t.Helper()
	path := "/pdp/data-sets/" + chain.record.DataSetID.String() + "/pieces"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != path {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Location", path+"/added/"+replayHash)
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(server.Close)
	chain.url = server.URL
	identity := testutil.DefaultContextIdentity
	client, err := pdp.New(server.URL, pdp.WithHTTPClient(server.Client()), pdp.WithMaxRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	wallet, err := signer.NewSecp256k1SignerFromBytes(common.FromHex(testutil.WalletPrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	resolver, err := storage.NewServiceResolver(storage.ServiceResolverOptions{
		Payer: identity.Payer, SPRegistry: chain, WarmStorage: chain,
		NewContext: func(provider storage.Provider, _ storage.ContextFactoryOptions) (*storage.ProviderContext, error) {
			return storage.NewProviderContext(provider, client, wallet, storage.WithFWSSDataSetReader(chain),
				storage.WithPayer(identity.Payer), storage.WithChainID(identity.ChainID), storage.WithRecordKeeper(identity.RecordKeeper))
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	service, err := storage.New(storage.Options{
		ContextResolver: resolver, PayerAddress: identity.Payer, ChainID: identity.ChainID, RecordKeeper: identity.RecordKeeper,
	})
	if err != nil {
		t.Fatal(err)
	}
	return synapse.AdaptStorageService(service, nil, identity)
}

func TestUploadPlanReopensLegacyPublicDataSet(t *testing.T) {
	ctx := t.Context()
	f := newRegistrationFixture(t, 1, nil, 0)
	bucket, err := f.runtime.repos.Buckets.GetByID(ctx, f.dataSet.BucketID)
	if err != nil {
		t.Fatal(err)
	}
	input := fmt.Sprintf(`{%s, "data_set_id":%d}`, synapseV080Identity, f.dataSet.ID)
	if _, err := f.runtime.db.NewRaw(`UPDATE tasks SET input_json = ? WHERE id =
		(SELECT ensure_task_id FROM storage_data_sets WHERE id = ?)`, json.RawMessage(input), f.dataSet.ID).Exec(ctx); err != nil {
		t.Fatal(err)
	}
	identity := testutil.DefaultContextIdentity
	record := warmstorage.DataSetInfo{
		DataSetID: f.dataSet.DataSetID.SDK(), ClientDataSetID: f.dataSet.ClientDataSetID.SDK(),
		ProviderID: f.dataSet.ProviderID.SDK(), Payer: identity.Payer, StorageTermsID: new(common.Hash),
	}
	metadata := map[string]string{"source": "synaps3", "bucket": bucket.Name}
	chain := &legacyDataSetChain{record: record, metadata: metadata}
	f.runtime.storage.OpenDataSetTargetFunc = chain.adapter(t).OpenDataSetTarget
	f.runtime.storage.OpenProviderTargetFunc = func(context.Context, sdktypes.BigInt, storage.NewProviderContextOptions) (synapse.ProviderTarget, error) {
		t.Error("attempted to create a new data set")
		return nil, errors.New("unexpected provider target")
	}
	var target synapse.DataSetTarget
	f.runtime.storage.PrepareUploadFunc = func(_ context.Context, _ uint64, targets []synapse.StorageTarget) (*costs.MultiContextCosts, error) {
		if len(targets) != 1 {
			return nil, fmt.Errorf("expected one bound target, got %d", len(targets))
		}
		target, _ = targets[0].(synapse.DataSetTarget)
		return &costs.MultiContextCosts{Ready: true}, nil
	}
	row := providerSelectionWork(t, f.runtime, bucket, model.TaskTypeUploadPlan)
	for _, tc := range []struct {
		name   string
		change func()
	}{
		{"RPC failure", func() { chain.err = errors.New("snapshot unavailable") }},
		{"missing metadata", func() { chain.metadata = nil }},
		{"different provider", func() { chain.record.ProviderID = sdktypes.NewBigInt(42) }},
		{"different client ID", func() { chain.record.ClientDataSetID = sdktypes.NewBigInt(42) }},
	} {
		tc.change()
		row = runOneStorageTask(t, f.runtime, row, model.TaskStatusPending)
		bindings, err := f.runtime.repos.Contents.ListDataSetBindings(ctx, bucket.ID)
		if err != nil || target != nil || len(bindings) != 1 || bindings[0].ID != f.dataSet.ID || !bindings[0].IsCurrent ||
			bindings[0].Status != model.StorageDataSetStatusReady || !bindings[0].ProviderID.Equal(f.dataSet.ProviderID) ||
			bindings[0].DataSetID == nil || bindings[0].ClientDataSetID == nil ||
			!bindings[0].DataSetID.Equal(*f.dataSet.DataSetID) || !bindings[0].ClientDataSetID.Equal(*f.dataSet.ClientDataSetID) {
			t.Fatalf("%s: target=%v bindings=%v err=%v", tc.name, target, bindings, err)
		}
		chain.record, chain.metadata, chain.err = record, metadata, nil
		wakeTask(t, f.runtime, row.ID)
	}
	runOneStorageTask(t, f.runtime, row, model.TaskStatusCompleted)
	info, err := piece.CalculateFromBytes(make([]byte, 128))
	if err != nil {
		t.Fatal(err)
	}
	if target == nil || target.ContextIdentity() != identity || target.PieceURL(info.CIDv2) != chain.url+"/public/"+info.CIDv2.String() {
		t.Fatalf("expected public access under the original identity, got %v", target)
	}
	sub, err := target.SubmitCommit(ctx, storage.CommitRequest{Pieces: []storage.PieceInput{{PieceCID: info.CIDv2}}})
	if err != nil || sub == nil || sub.Kind != storage.CommitKindAddPieces || sub.TransactionID != replayHash ||
		sub.DataSet == nil || !sub.DataSet.DataSetID().Equal(record.DataSetID) || !sub.DataSet.ClientDataSetID().Equal(record.ClientDataSetID) {
		t.Fatalf("append to reopened data set = %+v, err=%v", sub, err)
	}
}

func TestRemovalWaitsForDataSetReadBeforeFirstSend(t *testing.T) {
	var sends atomic.Int32
	var restored atomic.Bool
	rpcErr := errors.New("data set RPC unavailable")
	f := newRemovalFixture(t, 1, func(options *handlerRuntimeOptions) {
		options.removalChain = testRemovalChain{preflight: func(context.Context, sdktypes.BigInt) (synapse.RemovalPreflight, error) {
			if !restored.Load() {
				return synapse.RemovalPreflight{}, rpcErr
			}
			return synapse.RemovalPreflight{}, nil
		}}
		options.storage.OpenCleanupContextFunc = func(context.Context, sdktypes.BigInt, storage.NewDataSetContextOptions) (synapse.CleanupContext, error) {
			return testCleanupContext{deletePieces: func(context.Context, []sdktypes.BigInt) (*sdktypes.WriteResult, error) {
				sends.Add(1)
				return &sdktypes.WriteResult{Hash: common.HexToHash("0x1")}, nil
			}}, nil
		}
	})
	for range 3 {
		f.step(t, model.TaskStatusPending)
	}
	if f.request.Status != storageremoval.RequestStatusReady || f.row.LastError == nil || !strings.Contains(*f.row.LastError, rpcErr.Error()) ||
		f.row.RetryCount != 0 || sends.Load() != 0 || len(f.sends(t)) != 0 {
		t.Fatalf("failed lookup: %s, sends=%d", describeTask(f.row), sends.Load())
	}
	restored.Store(true)
	f.send(t)
	if sends.Load() != 1 || len(f.sends(t)) != 1 {
		t.Fatalf("restored lookup: %s, sends=%d", describeTask(f.row), sends.Load())
	}
}
