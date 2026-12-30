package testutil

import (
	"context"
	"encoding/hex"
	"fmt"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagecommit"
	"github.com/strahe/synaps3/internal/synapse"
	idtypes "github.com/strahe/synaps3/internal/types"
	sdktypes "github.com/strahe/synapse-go/types"
	"github.com/strahe/synapse-go/warmstorage"
	"github.com/uptrace/bun"
)

// CommitCopyInput names a copy to commit and the evidence it ends with.
type CommitCopyInput struct {
	StorageCopyID int64
	ContentID     int64
	CopyIndex     int
	PieceCID      string
	PieceID       *idtypes.OnChainID
	RetrievalURL  string
	TransactionID string
}

// CommitStorageCopy commits one copy the way a confirmed registration leaves
// it: a confirmed single-piece request is recorded first, and the copy then
// names it. A committed copy without a confirmed request is refused by the
// schema, so tests cannot shortcut this.
func CommitStorageCopy(t *testing.T, db bun.IDB, _ *repository.Repositories, input CommitCopyInput) {
	t.Helper()
	ctx := context.Background()
	copyRow := new(model.StorageCopy)
	q := db.NewSelect().Model(copyRow)
	if input.StorageCopyID != 0 {
		q = q.Where("id = ?", input.StorageCopyID)
	} else {
		q = q.Where("content_id = ? AND copy_index = ?", input.ContentID, input.CopyIndex)
	}
	if err := q.Scan(ctx); err != nil {
		t.Fatalf("loading copy for content %d slot %d: %v", input.ContentID, input.CopyIndex, err)
	}
	content := new(model.StorageContent)
	if err := db.NewSelect().Model(content).Where("id = ?", copyRow.ContentID).Scan(ctx); err != nil {
		t.Fatalf("loading content %d: %v", copyRow.ContentID, err)
	}
	pieceCID := input.PieceCID
	if pieceCID == "" && content.PieceCID != nil {
		pieceCID = *content.PieceCID
	}
	if pieceCID == "" {
		t.Fatalf("committing copy %d needs a piece CID", copyRow.ID)
	}
	pieceID := idtypes.NewOnChainID(uint64(copyRow.ID))
	if input.PieceID != nil {
		pieceID = *input.PieceID
	} else if copyRow.PieceID != nil {
		pieceID = *copyRow.PieceID
	}
	retrievalURL := input.RetrievalURL
	if retrievalURL == "" && copyRow.RetrievalURL != nil {
		retrievalURL = *copyRow.RetrievalURL
	}
	if retrievalURL == "" {
		retrievalURL = "https://provider.example/piece/" + pieceCID
	}
	transactionID := input.TransactionID
	if transactionID == "" {
		transactionID = fmt.Sprintf("tx-%d", copyRow.ID)
	}
	now := time.Now()
	requestID := fmt.Sprintf("request-%d-%d", copyRow.ContentID, copyRow.ID)
	extra := CommitExtraDataHex(uint64(copyRow.ID))
	statusURL := "https://provider.example/status/" + transactionID
	request := &storagecommit.Request{
		RequestID: requestID, StorageDataSetID: copyRow.StorageDataSetID, Status: storagecommit.RequestStatusConfirmed,
		PieceCount: 1, ExtraDataHex: &extra, SealedAt: &now, FirstSentAt: &now, Sends: 1,
		SubmittedAt: &now, LastSentAt: &now, TxHash: &transactionID, StatusURL: &statusURL,
		FirstPieceID: &pieceID, ConfirmedTxHash: &transactionID, ConfirmedAt: &now,
		CreatedAt: now, UpdatedAt: now,
	}
	if _, err := db.NewInsert().Model(request).Exec(ctx); err != nil {
		t.Fatalf("seeding commit request for copy %d: %v", copyRow.ID, err)
	}
	piece := &storagecommit.RequestPiece{
		RequestID: requestID, Position: 0, ContentID: copyRow.ContentID,
		StorageDataSetID: copyRow.StorageDataSetID, PieceCID: pieceCID, CreatedAt: now,
	}
	if _, err := db.NewInsert().Model(piece).Exec(ctx); err != nil {
		t.Fatalf("seeding commit request piece for copy %d: %v", copyRow.ID, err)
	}
	if _, err := db.NewUpdate().
		Model((*model.StorageContent)(nil)).
		Set("piece_cid = COALESCE(piece_cid, ?)", pieceCID).
		Set("error_message = NULL").
		Set("updated_at = ?", now).
		Where("id = ?", copyRow.ContentID).
		Exec(ctx); err != nil {
		t.Fatalf("recording piece CID for content %d: %v", copyRow.ContentID, err)
	}
	if _, err := db.NewUpdate().
		Model((*model.StorageCopy)(nil)).
		Set("status = ?", model.StorageCopyStatusCommitted).
		Set("piece_id = ?", &pieceID).
		Set("retrieval_url = ?", retrievalURL).
		Set("commit_request_id = ?", requestID).
		Set("commit_position = 0").
		Set("commit_request_status = ?", string(storagecommit.RequestStatusConfirmed)).
		Set("commit_ready_at = NULL").
		Set("active_task_id = NULL").
		Set("last_error = NULL").
		Set("updated_at = ?", now).
		Where("id = ?", copyRow.ID).
		Exec(ctx); err != nil {
		t.Fatalf("committing copy %d: %v", copyRow.ID, err)
	}
}

var addPiecesExtraDataArguments = func() abi.Arguments {
	var arguments abi.Arguments
	for _, typeName := range []string{"uint256", "string[][]", "string[][]", "bytes"} {
		argumentType, err := abi.NewType(typeName, "", nil)
		if err != nil {
			panic(err)
		}
		arguments = append(arguments, abi.Argument{Type: argumentType})
	}
	return arguments
}()

// CommitExtraData encodes add-pieces extra data signed with nonce, the shape a
// storage commit reads its nonce from.
func CommitExtraData(nonce uint64) []byte {
	extraData, err := addPiecesExtraDataArguments.Pack(new(big.Int).SetUint64(nonce), [][]string{}, [][]string{}, []byte{0x5a})
	if err != nil {
		panic(err)
	}
	return extraData
}

// CommitExtraDataHex is CommitExtraData as the lowercase hex a copy stores.
func CommitExtraDataHex(nonce uint64) string {
	return hex.EncodeToString(CommitExtraData(nonce))
}

// MockCommitNonces records assignments for signed test batches.
type MockCommitNonces struct {
	mu     sync.Mutex
	nonces map[string]warmstorage.AddedPieces
	Err    error
	reads  int
}

var _ synapse.CommitNonceReader = (*MockCommitNonces)(nil)

func (m *MockCommitNonces) ConsumeRequest(extraData []byte, dataSetID sdktypes.BigInt, firstPieceID uint64, pieceCount int) {
	nonce, err := storagecommit.ExtraDataNonce(extraData)
	if err != nil {
		panic(err)
	}
	ids := make([]sdktypes.BigInt, pieceCount)
	for i := range ids {
		ids[i] = sdktypes.NewBigInt(firstPieceID + uint64(i))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.nonces == nil {
		m.nonces = make(map[string]warmstorage.AddedPieces)
	}
	m.nonces[nonce.String()] = warmstorage.AddedPieces{DataSetID: dataSetID, PieceIDs: ids}
}

func (m *MockCommitNonces) Reads() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.reads
}

func (m *MockCommitNonces) FindAddedPiecesByNonce(ctx context.Context, payer common.Address, nonce sdktypes.BigInt, pieceCount int) (*warmstorage.AddedPieces, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reads++
	if m.Err != nil {
		return nil, m.Err
	}
	record, ok := m.nonces[nonce.String()]
	if !ok || payer != DefaultContextIdentity.Payer {
		return nil, warmstorage.ErrNotFound
	}
	if len(record.PieceIDs) != pieceCount {
		return nil, fmt.Errorf("queried %d pieces for a batch of %d", pieceCount, len(record.PieceIDs))
	}
	return &record, nil
}
