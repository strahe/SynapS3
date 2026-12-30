package synapse

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/strahe/synaps3/internal/observability"
	sdkcosts "github.com/strahe/synapse-go/costs"
	"github.com/strahe/synapse-go/payments"
	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/piece"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
	"github.com/strahe/synapse-go/warmstorage"
)

func TestStorageServiceAdapterDownloadCountsConsumedPayload(t *testing.T) {
	t.Parallel()
	payload := bytes.Repeat([]byte{0xab}, 512)
	info, err := piece.CalculateFromBytes(payload)
	if err != nil {
		t.Fatal(err)
	}
	wrongInfo, err := piece.CalculateFromBytes(bytes.Repeat([]byte{0xcd}, len(payload)))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name        string
		corrupt     bool
		truncated   bool
		oversized   bool
		chunked     bool
		maximum     int64
		readBytes   int64
		wantBytes   uint64
		wantReadErr bool
		wantOpenErr bool
	}{
		{name: "complete", wantBytes: 512},
		{name: "CID mismatch", corrupt: true, wantBytes: 512, wantReadErr: true},
		{name: "truncated", truncated: true, wantBytes: 256, wantReadErr: true},
		{name: "declared CID limit", oversized: true, wantOpenErr: true},
		{name: "streamed limit", chunked: true, maximum: 256, wantBytes: 256, wantReadErr: true},
		{name: "declared limit", maximum: 256, wantOpenErr: true},
		{name: "early close", readBytes: 64, wantBytes: 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.chunked {
					w.(http.Flusher).Flush()
				} else {
					length := len(payload)
					if tc.oversized {
						length++
					}
					w.Header().Set("Content-Length", strconv.Itoa(length))
				}
				body := payload
				if tc.truncated {
					body = body[:len(body)/2]
				}
				_, _ = w.Write(body)
			}))
			defer server.Close()
			service, err := storage.New(storage.Options{HTTPClient: server.Client(), DownloadMaxBytes: tc.maximum})
			if err != nil {
				t.Fatal(err)
			}
			adapter := AdaptStorageService(service, nil, storage.ContextIdentity{})
			counters := observability.NewTransferCounters()
			adapter.SetTransferCounters(counters)
			expected := info.CIDv2
			if tc.corrupt {
				expected = wrongInfo.CIDv2
			}
			body, err := adapter.Download(t.Context(), expected, &storage.DownloadOptions{URL: server.URL})
			if (err != nil) != tc.wantOpenErr {
				t.Fatalf("Download error = %v, want error %t", err, tc.wantOpenErr)
			}
			if body != nil {
				if got := counters.Totals().Storage.DownloadBytes; got != 0 {
					t.Fatalf("unread download bytes = %d, want 0", got)
				}
				if tc.readBytes > 0 {
					_, err = io.CopyN(io.Discard, body, tc.readBytes)
				} else {
					_, err = io.Copy(io.Discard, body)
				}
				_ = body.Close()
				if (err != nil) != tc.wantReadErr {
					t.Errorf("download read error = %v, want error %t", err, tc.wantReadErr)
				}
			}
			if got := counters.Totals().Storage.DownloadBytes; got != tc.wantBytes {
				t.Errorf("storage download bytes = %d, want %d", got, tc.wantBytes)
			}
		})
	}
}

func TestStorageServiceAdapterSharesTransferCountersWithDataSetTargets(t *testing.T) {
	t.Parallel()
	payload := bytes.Repeat([]byte{0xab}, 512)
	info, err := piece.CalculateFromBytes(payload)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	payer := common.HexToAddress("0x1001")
	recordKeeper := common.HexToAddress("0x2002")
	chainID := sdktypes.ChainID(314159)
	ref, err := storage.NewDataSetRef(sdktypes.NewBigInt(101), sdktypes.NewBigInt(202), sdktypes.NewBigInt(303))
	if err != nil {
		t.Fatal(err)
	}
	dataSet, err := storage.NewDataSetContext(storage.Provider{ID: ref.ProviderID(), ServiceURL: server.URL}, testPDPClient(t, server.URL), nil, ref,
		storage.WithFWSSDataSetReader(testDataSetReader(ref, payer)),
		storage.WithPayer(payer), storage.WithChainID(chainID), storage.WithRecordKeeper(recordKeeper))
	if err != nil {
		t.Fatal(err)
	}
	selector := &recordingContextSelector{selectUpload: func(opts storage.SelectUploadContextsOptions) (*storage.UploadContextSelection, error) {
		return &storage.UploadContextSelection{Contexts: []storage.StorageContext{dataSet}, RequestedCopies: 1, Complete: true}, nil
	}}
	service, err := storage.New(storage.Options{
		ContextSelector: selector,
		ContextResolver: &staticDataSetContextResolver{dataSet: dataSet},
		PayerAddress:    payer,
		ChainID:         chainID,
		RecordKeeper:    recordKeeper,
	})
	if err != nil {
		t.Fatal(err)
	}
	adapter := AdaptStorageService(service, nil, storage.ContextIdentity{})
	adapter.providerHTTP = server.Client()
	counters := observability.NewTransferCounters()
	adapter.SetTransferCounters(counters)
	selected, err := adapter.SelectUploadTargets(t.Context(), storage.SelectUploadContextsOptions{Copies: 1})
	if err != nil {
		t.Fatal(err)
	}
	opened, err := adapter.OpenDataSetTarget(t.Context(), ref.DataSetID(), storage.NewDataSetContextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []DataSetTarget{selected[0].(DataSetTarget), opened} {
		if _, err := target.UploadStoreSession(t.Context(), server.URL, "12345678-1234-4234-8234-123456789abc", bytes.NewReader(payload), &storage.StoreOptions{PieceCID: info.CIDv2}); err != nil {
			t.Fatal(err)
		}
	}
	if got := counters.Totals().Storage.UploadBytes; got != uint64(2*len(payload)) {
		t.Errorf("storage upload bytes = %d, want %d", got, 2*len(payload))
	}
}

type staticDataSetContextResolver struct {
	storage.ContextResolver
	dataSet *storage.DataSetContext
}

func (r *staticDataSetContextResolver) ResolveDataSetContext(context.Context, sdktypes.BigInt, storage.NewDataSetContextOptions) (*storage.DataSetContext, error) {
	return r.dataSet, nil
}

func TestStorageServiceAdapterSelectUploadTargetsPreservesPartialSelection(t *testing.T) {
	t.Parallel()

	payer := common.HexToAddress("0x1001")
	recordKeeper := common.HexToAddress("0x2002")
	chainID := sdktypes.ChainID(314159)
	provider := storage.Provider{ID: sdktypes.NewBigInt(101), ServiceURL: "https://provider.example"}
	providerContext, err := storage.NewProviderContext(
		provider, testPDPClient(t, provider.ServiceURL), nil,
		storage.WithPayer(payer), storage.WithChainID(chainID), storage.WithRecordKeeper(recordKeeper),
	)
	if err != nil {
		t.Fatalf("NewProviderContext: %v", err)
	}
	selector := &recordingContextSelector{selectUpload: func(opts storage.SelectUploadContextsOptions) (*storage.UploadContextSelection, error) {
		return &storage.UploadContextSelection{
			Contexts:        []storage.StorageContext{providerContext},
			RequestedCopies: opts.Copies,
			Complete:        false,
		}, &storage.InsufficientUploadContextsError{Requested: opts.Copies, Available: 1}
	}}
	service, err := storage.New(storage.Options{
		ContextSelector: selector,
		PayerAddress:    payer,
		ChainID:         chainID,
		RecordKeeper:    recordKeeper,
	})
	if err != nil {
		t.Fatalf("storage.New: %v", err)
	}

	targets, err := AdaptStorageService(service, nil, storage.ContextIdentity{}).SelectUploadTargets(t.Context(), storage.SelectUploadContextsOptions{Copies: 2})
	if !IsNoProviderCandidates(err) || len(targets) != 1 {
		t.Fatalf("targets = %#v, error = %T %v; want one usable target and NoProviderCandidatesError", targets, err, err)
	}
	if !selector.got.AllowUnendorsedPrimary {
		t.Fatal("AllowUnendorsedPrimary = false, want compatibility override")
	}
	if _, ok := targets[0].(ProviderTarget); !ok {
		t.Fatalf("selected target %T is not a ProviderTarget", targets[0])
	}
	if _, bound := targets[0].DataSetRef(); bound {
		t.Fatal("selected provider target unexpectedly has a data set")
	}
}

func TestStorageServiceAdapterFindMatchingDataSetUsesExactMetadataAndStablePreference(t *testing.T) {
	t.Parallel()

	payer := common.HexToAddress("0x1001")
	providerID := sdktypes.NewBigInt(202)
	finder := &staticDataSetFinder{dataSets: []*storage.DataSetDetails{
		dataSetDetails(20, 1020, 202, true, true, false, 0, map[string]string{"source": dataSetSource, "bucket": "photos"}),
		dataSetDetails(40, 1040, 202, true, true, true, 0, map[string]string{"source": dataSetSource, "bucket": "other"}),
		dataSetDetails(30, 1030, 202, true, true, true, 0, map[string]string{"source": dataSetSource, "bucket": "photos"}),
		dataSetDetails(25, 1025, 202, true, true, true, 0, map[string]string{"source": dataSetSource, "bucket": "photos"}),
		dataSetDetails(15, 1015, 202, true, true, true, 99, map[string]string{"source": dataSetSource, "bucket": "photos"}),
		dataSetDetails(10, 1010, 303, true, true, true, 0, map[string]string{"source": dataSetSource, "bucket": "photos"}),
	}}
	service, err := storage.New(storage.Options{DataSetFinder: finder, PayerAddress: payer})
	if err != nil {
		t.Fatalf("storage.New: %v", err)
	}

	ref, err := AdaptStorageService(service, nil, storage.ContextIdentity{}).FindMatchingDataSet(t.Context(), providerID, map[string]string{
		"source":  "caller-value-must-not-override-synaps3",
		"bucket":  "photos",
		"withCDN": "caller-value-must-not-enable-cdn",
	}, false)
	if err != nil {
		t.Fatalf("FindMatchingDataSet: %v", err)
	}
	if ref == nil || ref.ProviderID().String() != "202" || ref.DataSetID().String() != "25" || ref.ClientDataSetID().String() != "1025" {
		t.Fatalf("matching ref = %#v, want active lowest data set 25 with complete identity", ref)
	}
	if !finder.onlyManaged || finder.payer != payer {
		t.Fatalf("FindDataSets inputs = payer:%s onlyManaged:%t", finder.payer, finder.onlyManaged)
	}
}

func TestStorageServiceAdapterFindMatchingDataSetRequiresEmptyMetadataKey(t *testing.T) {
	t.Parallel()

	payer := common.HexToAddress("0x1001")
	providerID := sdktypes.NewBigInt(202)
	finder := &staticDataSetFinder{dataSets: []*storage.DataSetDetails{
		dataSetDetails(10, 1010, 202, true, true, true, 0, map[string]string{
			"source": dataSetSource,
			"bucket": "photos",
			"extra":  "",
		}),
		dataSetDetails(20, 1020, 202, true, true, true, 0, map[string]string{
			"source":  dataSetSource,
			"bucket":  "photos",
			"withCDN": "",
		}),
	}}
	service, err := storage.New(storage.Options{DataSetFinder: finder, PayerAddress: payer})
	if err != nil {
		t.Fatalf("storage.New: %v", err)
	}

	ref, err := AdaptStorageService(service, nil, storage.ContextIdentity{}).FindMatchingDataSet(
		t.Context(),
		providerID,
		map[string]string{"bucket": "photos"},
		true,
	)
	if err != nil {
		t.Fatalf("FindMatchingDataSet: %v", err)
	}
	if ref == nil || ref.DataSetID().String() != "20" {
		t.Fatalf("matching ref = %#v, want data set 20 with an explicit withCDN key", ref)
	}
}

func TestStorageServiceAdapterPrepareUploadReturnsCostsWithoutFunding(t *testing.T) {
	t.Parallel()

	payer := common.HexToAddress("0x1001")
	recordKeeper := common.HexToAddress("0x2002")
	chainID := sdktypes.ChainID(314159)
	provider := storage.Provider{ID: sdktypes.NewBigInt(101), ServiceURL: "https://provider.example", Payee: common.HexToAddress("0x3003")}
	providerContext, err := storage.NewProviderContext(provider, testPDPClient(t, provider.ServiceURL), nil,
		storage.WithPayer(payer), storage.WithChainID(chainID), storage.WithRecordKeeper(recordKeeper),
		storage.WithFWSSDataSetReader(staticDataSetRecordReader{}))
	if err != nil {
		t.Fatalf("NewProviderContext: %v", err)
	}
	want := &sdkcosts.MultiContextCosts{DepositNeeded: big.NewInt(123), NeedsFWSSMaxApproval: true, RequiredLockupPeriod: big.NewInt(86400)}
	costs := &staticCostCalculator{costs: want}
	funder := &recordingPaymentsFunder{}
	service, err := storage.New(storage.Options{
		CostCalculator: costs,
		PaymentsFunder: funder,
		PayerAddress:   payer,
		ChainID:        chainID,
		RecordKeeper:   recordKeeper,
	})
	if err != nil {
		t.Fatalf("storage.New: %v", err)
	}
	adapter := AdaptStorageService(service, nil, storage.ContextIdentity{})
	target := newProviderTargetAdapter(providerContext)

	got, err := adapter.PrepareUpload(t.Context(), 4096, []StorageTarget{target})
	if err != nil {
		t.Fatalf("PrepareUpload: %v", err)
	}
	if got != want || len(costs.pieceSizes) != 1 || costs.pieceSizes[0] != 4096 || len(costs.refs) != 1 {
		t.Fatalf("costs = %#v, calculator piece sizes = %v refs = %#v", got, costs.pieceSizes, costs.refs)
	}
	if !costs.refs[0].IsNewDataSet {
		t.Fatalf("calculator ref = %#v, want a new data set", costs.refs[0])
	}
	if costs.bufferEpochs != nil {
		t.Fatal("upload overrides the SDK deposit buffer")
	}
	if funder.calls != 0 {
		t.Fatalf("funding calls = %d, want none", funder.calls)
	}
}

func TestStorageServiceAdapterPrepareUploadPricesExistingDataSet(t *testing.T) {
	t.Parallel()
	payer := common.HexToAddress("0x1001")
	recordKeeper := common.HexToAddress("0x2002")
	token := common.HexToAddress("0x3003")
	ref, err := storage.NewDataSetRef(sdktypes.NewBigInt(101), sdktypes.NewBigInt(202), sdktypes.NewBigInt(303))
	if err != nil {
		t.Fatal(err)
	}
	snapshot := testDataSetReader(ref, payer)
	reader := &uploadCostReader{
		record: snapshot.record,
		block:  789,
		leaves: big.NewInt(16),
		rail: payments.RailView{
			From: payer, Token: token, Operator: recordKeeper, EndEpoch: new(big.Int),
			PaymentRate: big.NewInt(13), LockupPeriod: big.NewInt(7200),
		},
	}
	reader.record.PDPRailID = sdktypes.NewBigInt(404)
	reader.record.LifecycleReserveBalance = big.NewInt(33)
	reader.record.PendingOneTimePayments = big.NewInt(7)
	opts := []storage.ContextOption{
		storage.WithPayer(payer), storage.WithChainID(314159), storage.WithRecordKeeper(recordKeeper),
		storage.WithFWSSDataSetReader(snapshot),
	}
	provider := storage.Provider{ID: ref.ProviderID(), ServiceURL: "https://provider.example"}
	dataSet, err := storage.NewDataSetContext(provider, testPDPClient(t, provider.ServiceURL), nil, ref, opts...)
	if err != nil {
		t.Fatal(err)
	}
	second := storage.Provider{ID: sdktypes.NewBigInt(102), ServiceURL: "https://second.example", Payee: common.HexToAddress("0x4004")}
	fresh, err := storage.NewProviderContext(second, testPDPClient(t, second.ServiceURL), nil, opts...)
	if err != nil {
		t.Fatal(err)
	}
	wantCosts := &sdkcosts.MultiContextCosts{DepositNeeded: big.NewInt(123)}
	costs := &staticCostCalculator{costs: wantCosts}
	funder := &recordingPaymentsFunder{}
	service, err := storage.New(storage.Options{
		ChainID: 314159, PayerAddress: payer, RecordKeeper: recordKeeper, PaymentToken: token,
		ContextResolver:   &staticDataSetContextResolver{dataSet: dataSet},
		DataSetCostReader: reader, CostCalculator: costs, PaymentsFunder: funder,
	})
	if err != nil {
		t.Fatal(err)
	}
	adapter := AdaptStorageService(service, nil, storage.ContextIdentity{})
	existing, err := adapter.OpenDataSetTarget(t.Context(), ref.DataSetID(), storage.NewDataSetContextOptions{})
	if err != nil {
		t.Fatal(err)
	}
	targets := []StorageTarget{existing, newProviderTargetAdapter(fresh)}
	got, err := adapter.PrepareUpload(t.Context(), 4096, targets)
	if err != nil || got != wantCosts {
		t.Fatalf("PrepareUpload = %#v, %v, want the calculated costs", got, err)
	}
	wantRefs := []sdkcosts.MultiContextRef{
		{
			CurrentDataSetLeafCount:        big.NewInt(16),
			CurrentLifecycleReserveBalance: big.NewInt(33),
			PendingOneTimePayments:         big.NewInt(7),
			PDPEndEpoch:                    new(sdktypes.Epoch),
			Pricing: &sdkcosts.DataSetPricing{
				StorageTermsID: new(common.Hash), PaymentRate: big.NewInt(13), LockupPeriod: big.NewInt(7200),
			},
		},
		{IsNewDataSet: true},
	}
	if !reflect.DeepEqual(costs.refs, wantRefs) || costs.bufferEpochs != nil {
		t.Fatalf("calculator refs = %+v, buffer = %v, want %+v with SDK defaults", costs.refs, costs.bufferEpochs, wantRefs)
	}

	sizes := []uint64{127, 1024, 127}
	got, err = adapter.PrepareBatch(t.Context(), sizes, existing)
	if err != nil || got != wantCosts || !reflect.DeepEqual(costs.pieceSizes, sizes) ||
		!reflect.DeepEqual(costs.refs, wantRefs[:1]) || costs.bufferEpochs != nil {
		t.Fatalf("PrepareBatch = %#v, %v, sizes = %v, refs = %+v, buffer = %v", got, err, costs.pieceSizes, costs.refs, costs.bufferEpochs)
	}
	original := *reader
	for _, tc := range []struct {
		name   string
		change func()
	}{
		{"missing leaf count", func() { reader.leaves = nil }},
		{"missing reserve", func() { reader.record.LifecycleReserveBalance = nil }},
		{"missing pending payments", func() { reader.record.PendingOneTimePayments = nil }},
		{"missing rail rate", func() { reader.rail.PaymentRate = nil }},
		{"changed payer", func() { reader.record.Payer = common.HexToAddress("0x5005") }},
		{"terminated payments", func() { reader.record.PDPEndEpoch = 100 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			*reader = original
			tc.change()
			costs.refs = nil
			got, err := adapter.PrepareBatch(t.Context(), sizes, existing)
			if err == nil || got != nil || costs.refs != nil || IsDataSetWriteBlocked(err) != (reader.record.PDPEndEpoch != 0) {
				t.Fatalf("PrepareBatch = %#v, %v, refs = %+v", got, err, costs.refs)
			}
		})
	}
	*reader = original
	reader.railErr = errors.New("rail unavailable")
	costs.refs = nil
	got, err = adapter.PrepareUpload(t.Context(), 4096, targets)
	if !errors.Is(err, reader.railErr) || got != nil || costs.refs != nil {
		t.Fatalf("rail failure returned costs = %#v, error = %v, calculator refs = %+v", got, err, costs.refs)
	}
	if funder.calls != 0 {
		t.Fatalf("funding calls = %d, want none", funder.calls)
	}
}

func TestProviderTargetDataSetCorrelationAfterWorkerRotation(t *testing.T) {
	t.Parallel()

	payer := common.HexToAddress("0x1001")
	providerID := sdktypes.NewBigInt(101)
	dataSetID := sdktypes.NewBigInt(42)
	clientDataSetID := sdktypes.NewBigInt(7)
	currentWorker := common.HexToAddress("0x3003")
	for _, tc := range []struct {
		name     string
		mutate   func(*warmstorage.DataSetInfo)
		conflict bool
	}{
		{name: "created by a former worker", mutate: func(info *warmstorage.DataSetInfo) {
			info.ServiceProvider = common.HexToAddress("0x3004")
		}},
		{name: "other provider", conflict: true, mutate: func(info *warmstorage.DataSetInfo) {
			info.ProviderID = sdktypes.NewBigInt(102)
		}},
		{name: "other payer", conflict: true, mutate: func(info *warmstorage.DataSetInfo) {
			info.Payer = common.HexToAddress("0x1002")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			record := warmstorage.DataSetInfo{
				DataSetID: dataSetID, Payer: payer, ServiceProvider: currentWorker,
				ClientDataSetID: clientDataSetID, ProviderID: providerID,
			}
			tc.mutate(&record)
			provider := storage.Provider{ID: providerID, ServiceURL: "https://provider.example", ServiceProvider: currentWorker}
			providerContext, err := storage.NewProviderContext(
				provider, testPDPClient(t, provider.ServiceURL), nil,
				storage.WithPayer(payer), storage.WithChainID(314159), storage.WithRecordKeeper(common.HexToAddress("0x2002")),
				storage.WithFWSSDataSetReader(staticDataSetRecordReader{record: record}),
			)
			if err != nil {
				t.Fatalf("NewProviderContext: %v", err)
			}

			ref, found, err := newProviderTargetAdapter(providerContext).FindDataSetByClientDataSetID(t.Context(), clientDataSetID)
			if tc.conflict {
				if !errors.Is(err, storage.ErrDataSetCorrelationConflict) || found {
					t.Fatalf("Find = (%t, %v), want a correlation conflict", found, err)
				}
				return
			}
			if err != nil || !found || !ref.DataSetID().Equal(dataSetID) || !ref.ProviderID().Equal(providerID) || !ref.ClientDataSetID().Equal(clientDataSetID) {
				t.Fatalf("Find = (%+v, %t, %v), want data set %s", ref, found, err, dataSetID)
			}
		})
	}
}

func testPDPClient(t *testing.T, serviceURL string) *pdp.Client {
	t.Helper()
	client, err := pdp.New(serviceURL, pdp.WithHTTPClient(http.DefaultClient), pdp.WithMaxRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func testDataSetReader(ref storage.DataSetRef, payer common.Address) staticDataSetRecordReader {
	return staticDataSetRecordReader{record: warmstorage.DataSetInfo{
		DataSetID: ref.DataSetID(), ClientDataSetID: ref.ClientDataSetID(), ProviderID: ref.ProviderID(),
		Payer: payer, StorageTermsID: new(common.Hash),
	}}
}

type staticDataSetRecordReader struct {
	storage.FWSSDataSetReader
	record warmstorage.DataSetInfo
}

func (r staticDataSetRecordReader) GetDataSet(_ context.Context, id sdktypes.BigInt) (*warmstorage.DataSetInfo, error) {
	if !id.Equal(r.record.DataSetID) {
		return nil, warmstorage.ErrNotFound
	}
	return &r.record, nil
}

func (r staticDataSetRecordReader) GetDataSetWithMetadata(ctx context.Context, id sdktypes.BigInt) (*warmstorage.DataSetInfo, map[string]string, error) {
	record, err := r.GetDataSet(ctx, id)
	return record, map[string]string{}, err
}

// The SDK confirms a client ID conflict on a second matching read.
func (r staticDataSetRecordReader) FindDataSetByClientDataSetID(context.Context, common.Address, sdktypes.BigInt) (*warmstorage.DataSetInfo, error) {
	record := r.record
	return &record, nil
}

type recordingContextSelector struct {
	got          storage.SelectUploadContextsOptions
	selectUpload func(storage.SelectUploadContextsOptions) (*storage.UploadContextSelection, error)
}

func (*recordingContextSelector) SelectProviderContext(context.Context, storage.SelectProviderContextOptions) (*storage.ProviderContext, error) {
	return nil, errors.New("unexpected provider selection")
}

func (s *recordingContextSelector) SelectUploadContexts(_ context.Context, opts storage.SelectUploadContextsOptions) (*storage.UploadContextSelection, error) {
	s.got = opts
	return s.selectUpload(opts)
}

type staticDataSetFinder struct {
	dataSets    []*storage.DataSetDetails
	payer       common.Address
	onlyManaged bool
}

func (f *staticDataSetFinder) FindDataSets(_ context.Context, payer common.Address, onlyManaged bool) ([]*storage.DataSetDetails, error) {
	f.payer = payer
	f.onlyManaged = onlyManaged
	return f.dataSets, nil
}

func dataSetDetails(dataSetID, clientDataSetID, providerID uint64, live, managed, active bool, endEpoch sdktypes.Epoch, metadata map[string]string) *storage.DataSetDetails {
	return &storage.DataSetDetails{
		DataSetID:       sdktypes.NewBigInt(dataSetID),
		ClientDataSetID: sdktypes.NewBigInt(clientDataSetID),
		ProviderID:      sdktypes.NewBigInt(providerID),
		PDPEndEpoch:     endEpoch,
		IsLive:          live,
		IsManaged:       managed,
		HasActivePieces: active,
		Metadata:        metadata,
	}
}

type staticCostCalculator struct {
	costs        *sdkcosts.MultiContextCosts
	pieceSizes   []uint64
	refs         []sdkcosts.MultiContextRef
	bufferEpochs *int64
}

func (c *staticCostCalculator) CalculateMultiContextCosts(_ context.Context, _ common.Address, pieceSizes []uint64, refs []sdkcosts.MultiContextRef, opts *sdkcosts.UploadCostOptions) (*sdkcosts.MultiContextCosts, error) {
	c.pieceSizes = append([]uint64(nil), pieceSizes...)
	c.refs = append([]sdkcosts.MultiContextRef(nil), refs...)
	c.bufferEpochs = opts.BufferEpochs
	return c.costs, nil
}

type uploadCostReader struct {
	record  warmstorage.DataSetInfo
	block   uint64
	leaves  *big.Int
	rail    payments.RailView
	railErr error
}

func (r *uploadCostReader) BlockNumber(context.Context) (uint64, error) {
	return r.block, nil
}

func (r *uploadCostReader) GetDataSetAt(_ context.Context, id sdktypes.BigInt, block uint64) (*warmstorage.DataSetInfo, error) {
	if block != r.block || !id.Equal(r.record.DataSetID) {
		return nil, errors.New("unexpected data set query")
	}
	return &r.record, nil
}

func (r *uploadCostReader) GetDataSetLeafCountAt(_ context.Context, id sdktypes.BigInt, block uint64) (*big.Int, error) {
	if block != r.block || !id.Equal(r.record.DataSetID) {
		return nil, errors.New("unexpected leaf count query")
	}
	return r.leaves, nil
}

func (r *uploadCostReader) GetRailAt(_ context.Context, id sdktypes.BigInt, block uint64) (*payments.RailView, error) {
	if block != r.block || !id.Equal(r.record.PDPRailID) {
		return nil, errors.New("unexpected rail query")
	}
	if r.railErr != nil {
		return nil, r.railErr
	}
	return &r.rail, nil
}

type recordingPaymentsFunder struct{ calls int }

func (f *recordingPaymentsFunder) FundSync(context.Context, *big.Int, ...payments.WriteOption) (*sdktypes.WriteResult, error) {
	f.calls++
	return nil, errors.New("unexpected funding")
}

type dataSetWriteStub struct {
	info        *warmstorage.DataSetInfo
	readErr     error
	validateErr error
}

func (s dataSetWriteStub) GetDataSet(context.Context, sdktypes.BigInt) (*warmstorage.DataSetInfo, error) {
	return s.info, s.readErr
}

func (s dataSetWriteStub) ValidateDataSet(context.Context, sdktypes.BigInt) error {
	return s.validateErr
}

// The write check refuses a data set that has ended the way SubmitCommit
// would, and reports any other failure as an error to retry.
func TestCheckDataSetWritable(t *testing.T) {
	rpcErr := errors.New("chain RPC unavailable")
	for _, tt := range []struct {
		name    string
		reader  dataSetWriteStub
		refused bool
		wantErr error
	}{
		{name: "writable", reader: dataSetWriteStub{info: &warmstorage.DataSetInfo{}}},
		{name: "payment ended", reader: dataSetWriteStub{info: &warmstorage.DataSetInfo{PDPEndEpoch: 42}}, refused: true},
		{name: "service gone", reader: dataSetWriteStub{readErr: warmstorage.ErrNotFound}, refused: true},
		{name: "chain unreadable", reader: dataSetWriteStub{readErr: rpcErr}, wantErr: rpcErr},
		{name: "validation failed", reader: dataSetWriteStub{info: &warmstorage.DataSetInfo{}, validateErr: rpcErr}, wantErr: rpcErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := checkDataSetWritable(t.Context(), tt.reader, sdktypes.NewBigInt(1001))
			refused := IsDataSetWriteBlocked(err) || IsDataSetServiceEnded(err) || errors.Is(err, storage.ErrDataSetUnavailable)
			if refused != tt.refused || (tt.wantErr != nil && !errors.Is(err, tt.wantErr)) || (!tt.refused && tt.wantErr == nil && err != nil) {
				t.Fatalf("checkDataSetWritable = %v, want refused=%v err=%v", err, tt.refused, tt.wantErr)
			}
		})
	}
}
