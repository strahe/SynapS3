package synapse

import (
	"context"
	"io"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ipfs/go-cid"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/walletoperation"
	sdkcosts "github.com/strahe/synapse-go/costs"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
	"github.com/strahe/synapse-go/warmstorage"
)

// StorageTarget abstracts the immutable identity shared by provider and data
// set targets returned by synapse-go.
type StorageTarget interface {
	ProviderID() sdktypes.BigInt
	DataSetRef() (storage.DataSetRef, bool)
	GetProviderInfo() storage.Provider
	CDNEnabled() bool
	PieceURL(cid.Cid) string
	ServiceURL() string
}

// ProviderTarget is an unbound provider used to create or resume creation of
// a data set. Creating a data set does not mutate the target into a bound one.
type ProviderTarget interface {
	StorageTarget
	CreateDataSet(context.Context, *storage.CreateDataSetOptions) (*storage.CreateDataSetResult, error)
	WaitForDataSetCreated(context.Context, string, sdktypes.BigInt) (*storage.CreateDataSetResult, error)
	// ContextIdentity is the payer, chain, and record keeper the target signs
	// for. Client data set IDs are only unique within it.
	ContextIdentity() storage.ContextIdentity
	// FindDataSetByClientDataSetID reads the chain for the data set a create
	// request with this ID produced. Not found only means none is visible yet.
	FindDataSetByClientDataSetID(context.Context, sdktypes.BigInt) (storage.DataSetRef, bool, error)
}

// DataSetTarget is an immutable existing data set used for piece operations.
type DataSetTarget interface {
	StorageTarget
	ContextIdentity() storage.ContextIdentity
	CreateStoreSession(ctx context.Context) (string, error)
	UploadStoreSession(ctx context.Context, serviceURL, sessionID string, reader io.Reader, opts *storage.StoreOptions) (*storage.StoreResult, error)
	FinalizeStoreSession(ctx context.Context, serviceURL, sessionID string, pieceCID cid.Cid) error
	PresignForCommit(context.Context, []storage.PieceInput) ([]byte, error)
	SubmitPull(context.Context, storage.PullRequest) (*storage.PullResult, error)
	SubmitCommit(context.Context, storage.CommitRequest) (*storage.CommitSubmission, error)
	GetCommitStatus(context.Context, string) (*storage.CommitStatus, error)
	PieceStatus(context.Context, cid.Cid) (*storage.PieceStatus, error)
	// CheckWritable reads the data set's chain state and reports whether it
	// still accepts new pieces. It contacts no provider.
	CheckWritable(context.Context) error
}

// CommitNonceReader resolves an add-pieces nonce for the entire signed batch.
type CommitNonceReader interface {
	FindAddedPiecesByNonce(ctx context.Context, payer common.Address, nonce sdktypes.BigInt, pieceCount int) (*warmstorage.AddedPieces, error)
}

// CleanupContext abstracts the SDK operations needed to remove PDP pieces.
type CleanupContext interface {
	DeletePiecesByID(context.Context, []sdktypes.BigInt) (*sdktypes.WriteResult, error)
}

// StorageClient abstracts the synapse-go storage service for download plus
// staged provider operations.
type StorageClient interface {
	ContextIdentity() storage.ContextIdentity
	PDPVerifierAddress() common.Address
	Download(ctx context.Context, pieceCID cid.Cid, opts *storage.DownloadOptions) (io.ReadCloser, error)
	PrepareUpload(ctx context.Context, dataSize uint64, targets []StorageTarget) (*sdkcosts.MultiContextCosts, error)
	PrepareBatch(ctx context.Context, pieceSizes []uint64, target StorageTarget) (*sdkcosts.MultiContextCosts, error)
	SelectUploadTargets(ctx context.Context, opts storage.SelectUploadContextsOptions) ([]StorageTarget, error)
	OpenProviderTarget(ctx context.Context, providerID sdktypes.BigInt, opts storage.NewProviderContextOptions) (ProviderTarget, error)
	OpenDataSetTarget(ctx context.Context, dataSetID sdktypes.BigInt, opts storage.NewDataSetContextOptions) (DataSetTarget, error)
	FindMatchingDataSet(ctx context.Context, providerID sdktypes.BigInt, metadata map[string]string, withCDN bool) (*storage.DataSetRef, error)
	OpenCleanupContext(ctx context.Context, dataSetID sdktypes.BigInt, opts storage.NewDataSetContextOptions) (CleanupContext, error)
	// DeletionStates reads exact piece or data-set cleanup evidence at one block.
	// Removed data sets require the caller's recorded creation identity.
	DeletionStates(ctx context.Context, dataSetID sdktypes.BigInt, pieceIDs []sdktypes.BigInt) (CleanupPiecesState, error)
	ProviderPiecesKnown(ctx context.Context, serviceURL string, dataSetID sdktypes.BigInt, pieceIDs []sdktypes.BigInt) (ProviderPiecesState, error)
}

// ParkedPieceState describes the provider-local state of a content-addressed
// piece before it has been committed on chain.
type ParkedPieceState string

const (
	ParkedPieceMissing    ParkedPieceState = "missing"
	ParkedPieceProcessing ParkedPieceState = "processing"
	ParkedPieceReady      ParkedPieceState = "parked"
)

// ParkedPieceChecker observes the provider's parked-piece endpoint without
// treating an on-chain lookup as evidence that an upload did not happen.
type ParkedPieceChecker interface {
	FindParkedPiece(context.Context, string, cid.Cid) (ParkedPieceState, error)
}

// ServiceTerminator is the destructive service-lifecycle boundary. It is used
// only after replacement cleanup authorization and the retirement safety gate
// have both passed.
type ServiceTerminator interface {
	PDPVerifierAddress() common.Address
	// TerminateService wraps its error with ErrTerminationNotSent when nothing
	// left the process, and with ErrTerminationTransactionNotSent when only a
	// provider relay request may have.
	TerminateService(ctx context.Context, target TerminationTarget, hooks TerminationHooks) (*TerminationResult, error)
	VerifyTerminationTarget(ctx context.Context, target TerminationTarget) (*TerminationResult, error)
	// ContextIdentity reports the payer, chain, and record keeper this
	// terminator signs for, so a caller can tell that a recorded request was
	// made under another one.
	ContextIdentity() storage.ContextIdentity
}

// TerminationTarget identifies the original binding, including a client ID of zero.
type TerminationTarget struct {
	DataSetID, ProviderID, ClientDataSetID sdktypes.BigInt
}

// TerminationResult retains submission evidence and the verified service end,
// when known. A submitted transaction does not establish its end epoch.
type TerminationResult struct {
	// AlreadyEnded means the final preflight skipped submission altogether.
	AlreadyEnded bool
	// RelayRequested permits a final provider lookup for a known relay.
	RelayRequested  bool
	TxHash          string
	ConfirmedTxHash string
	ReceiptStatus   *uint64
	EndEpoch        *int64
}

// ChainEpochReader observes the chain head. Replacement uses it to decide when
// a terminated service has genuinely ended.
type ChainEpochReader interface {
	CurrentEpoch(ctx context.Context) (int64, error)
}

// WalletQuerier provides on-chain wallet state for the admin dashboard.
type WalletQuerier interface {
	WalletIdentity() walletoperation.ExecutionIdentity
	GetWalletInfo(ctx context.Context) (*WalletInfo, error)
}

// WalletOperator broadcasts wallet payment transactions.
type WalletOperator interface {
	WalletIdentity() walletoperation.ExecutionIdentity
	FundUSDFC(ctx context.Context, amount *big.Int) (WalletSubmission, error)
	WithdrawUSDFC(ctx context.Context, amount *big.Int) (WalletSubmission, error)
	ApproveFWSS(ctx context.Context) (WalletSubmission, error)
	RebroadcastSignedTransaction(ctx context.Context, operationType model.WalletOperationType, amount *big.Int, submission WalletSubmission, observationTimeout time.Duration) error
}

// WalletSubmission identifies one signed transaction, including when sending fails.
type WalletSubmission struct {
	TxHash            string
	SignedTransaction []byte
	// NotSent reports SDK proof that this invocation did not send a transaction.
	NotSent bool
}

// WalletInfo holds a snapshot of the wallet's on-chain state.
// Fields are nil when the corresponding RPC call failed; see Errors for details.
type WalletInfo struct {
	Address              string
	Network              string
	ChainID              int64
	Nonce                *uint64
	CurrentEpoch         *big.Int
	EpochDurationSeconds int64
	PaymentsAddress      string
	USDFCAddress         string
	USDFCDecimals        uint8
	FILGasBalance        *big.Int
	USDFCWalletBalance   *big.Int
	PaymentAccount       *PaymentAccountInfo
	Errors               map[string]string
}

// PaymentAccountInfo holds USDFC payment contract account state.
type PaymentAccountInfo struct {
	Funds          *big.Int
	AvailableFunds *big.Int
	// WithdrawableFunds is what can be withdrawn while leaving 30 days of runway.
	// Nil means unknown.
	WithdrawableFunds   *big.Int
	LockupCurrent       *big.Int
	LockupRate          *big.Int
	LockupLastSettledAt *big.Int
	FundedUntilEpoch    *big.Int
	FundedUntilTime     *time.Time
	RunwaySeconds       *int64
	LockupRatePerDay    *big.Int
	LockupRatePerMonth  *big.Int
	NoActiveSpend       bool
}
