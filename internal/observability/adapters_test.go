package observability

import (
	"context"
	"errors"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
	"github.com/strahe/synapse-go/warmstorage"
)

func TestStorageDataSetScannerMapsDataSetDetails(t *testing.T) {
	t.Parallel()

	finder := &dataSetDetailsFinder{dataSets: []*storage.DataSetDetails{
		nil,
		{
			DataSetInfo: warmstorage.DataSetInfo{
				DataSetID:       sdktypes.NewBigInt(1001),
				ClientDataSetID: sdktypes.NewBigInt(9001),
				ProviderID:      sdktypes.NewBigInt(101),
			},
			IsLive:          true,
			IsManaged:       true,
			HasActivePieces: true,
			Metadata:        map[string]string{"source": "synaps3", "bucket": "photos"},
		},
		{
			DataSetInfo: warmstorage.DataSetInfo{
				DataSetID:       sdktypes.NewBigInt(1002),
				ClientDataSetID: sdktypes.NewBigInt(9002),
				ProviderID:      sdktypes.NewBigInt(102),
			},
			IsLive:          true,
			IsManaged:       true,
			HasActivePieces: false,
			Metadata:        map[string]string{"source": "synaps3", "bucket": "empty"},
		},
		{
			DataSetInfo: warmstorage.DataSetInfo{
				DataSetID:       sdktypes.NewBigInt(1003),
				ClientDataSetID: sdktypes.NewBigInt(9003),
				ProviderID:      sdktypes.NewBigInt(103),
			},
			IsLive:          false,
			IsManaged:       true,
			HasActivePieces: false,
			Metadata:        map[string]string{"source": "synaps3", "bucket": "ended"},
		},
	}}

	got, err := finder.scanner(t).ScanWalletDataSets(t.Context())
	if err != nil {
		t.Fatalf("ScanWalletDataSets: %v", err)
	}
	if len(got) != 3 || got[0].DataSetID.String() != "1001" || got[0].ProviderID.String() != "101" ||
		got[0].ClientDataSetID == nil || got[0].ClientDataSetID.String() != "9001" || !got[0].IsLive || !got[0].IsManaged {
		t.Fatalf("wallet data sets = %#v, want mapped DataSetDetails identity and state", got)
	}
	if got[0].HasActivePieces == nil || !*got[0].HasActivePieces || got[0].ActivePieceCount != nil {
		t.Fatalf("active data set facts = count:%v presence:%v, want true presence with unknown exact count", got[0].ActivePieceCount, got[0].HasActivePieces)
	}
	if got[1].HasActivePieces == nil || *got[1].HasActivePieces || got[1].ActivePieceCount == nil || *got[1].ActivePieceCount != 0 {
		t.Fatalf("empty data set facts = count:%v presence:%v, want false presence with exact zero count", got[1].ActivePieceCount, got[1].HasActivePieces)
	}
	if got[2].HasActivePieces == nil || *got[2].HasActivePieces || got[2].ActivePieceCount != nil {
		t.Fatalf("ended data set facts = count:%v presence:%v, want false presence with unknown exact count", got[2].ActivePieceCount, got[2].HasActivePieces)
	}
}

func TestStorageDataSetScannerRequiresCompleteWalletInventory(t *testing.T) {
	t.Parallel()
	finder := &dataSetDetailsFinder{}
	for id := uint64(1); id <= 101; id++ {
		finder.dataSets = append(finder.dataSets, &storage.DataSetDetails{
			DataSetInfo: warmstorage.DataSetInfo{DataSetID: sdktypes.NewBigInt(id)},
		})
	}
	finder.dataSets[100].Metadata = map[string]string{"bucket": "last"}
	scanner := finder.scanner(t)
	got, err := scanner.ScanWalletDataSets(t.Context())
	if err != nil || len(got) != 101 || got[100].DataSetID.String() != "101" || got[100].Metadata["bucket"] != "last" {
		t.Fatalf("wallet inventory has %d entries, err=%v, want the final data set and its metadata", len(got), err)
	}
	if finder.payer != common.HexToAddress("0xabc") || finder.onlyManaged {
		t.Fatalf("wallet scan payer=%s onlyManaged=%v", finder.payer, finder.onlyManaged)
	}
	finder.err = errors.New("wallet page unavailable")
	for _, count := range []int{100, 0} {
		finder.dataSets = finder.dataSets[:count]
		if got, err := scanner.ScanWalletDataSets(t.Context()); !errors.Is(err, finder.err) || got != nil {
			t.Fatalf("failed scan after %d records = %v, err=%v", count, got, err)
		}
	}
}

type dataSetDetailsFinder struct {
	dataSets    []*storage.DataSetDetails
	onlyManaged bool
	payer       common.Address
	err         error
}

func (f *dataSetDetailsFinder) scanner(t *testing.T) *StorageDataSetScanner {
	t.Helper()
	service, err := storage.New(storage.Options{PayerAddress: common.HexToAddress("0xabc"), DataSetFinder: f})
	if err != nil {
		t.Fatal(err)
	}
	return NewStorageDataSetScanner(service)
}

func (f *dataSetDetailsFinder) FindDataSets(_ context.Context, payer common.Address, onlyManaged bool) ([]*storage.DataSetDetails, error) {
	f.payer, f.onlyManaged = payer, onlyManaged
	return f.dataSets, f.err
}
