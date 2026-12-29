package synapse

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"

	"github.com/strahe/synapse-go/pdp"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ipfs/go-cid"
	"github.com/strahe/synaps3/internal/observability"
	sdkcosts "github.com/strahe/synapse-go/costs"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
	"github.com/strahe/synapse-go/warmstorage"
)

// dataSetWriteReader reads the FWSS state that decides whether a data set
// still accepts new pieces.
type dataSetWriteReader interface {
	GetDataSet(context.Context, sdktypes.BigInt) (*warmstorage.DataSetInfo, error)
	ValidateDataSet(context.Context, sdktypes.BigInt) error
}

// StorageServiceAdapter adapts synapse-go's concrete immutable storage
// contexts to SynapS3's testable staged storage interface.
type StorageServiceAdapter struct {
	service          *storage.Service
	terminator       storageServiceTerminator
	submitRelay      relaySubmitter
	terminationChain terminationTransactionReader
	payments         storage.PaymentStateReader
	paymentToken     common.Address
	dataSets         dataSetStateReader
	writable         dataSetWriteReader
	identity         storage.ContextIdentity
	verifier         common.Address
	cleanup          *cleanupPieceReader
	providerHTTP     *http.Client
	transferCounters *observability.TransferCounters
}

// AdaptStorageService wraps the SDK storage service. dataSets reads the FWSS
// service state that termination checks before every request, and identity is
// what this service signs for: destructive requests refuse a record that
// belongs to another payer.
func AdaptStorageService(service *storage.Service, dataSets *warmstorage.Service, identity storage.ContextIdentity) *StorageServiceAdapter {
	adapter := &StorageServiceAdapter{service: service, terminator: service, identity: identity}
	if dataSets != nil {
		adapter.dataSets = dataSets
		adapter.writable = dataSets
		adapter.verifier = dataSets.PDPVerifierAddress()
	}
	return adapter
}

// ConfigureCleanupChain uses the existing chain connection for exact piece
// and scheduled-removal reads during cleanup.
func (s *StorageServiceAdapter) ConfigureCleanupChain(chain cleanupChainCaller) error {
	reader, err := newCleanupPieceReader(chain, s.verifier)
	if err != nil {
		return err
	}
	s.cleanup = reader
	return nil
}

func (s *StorageServiceAdapter) DeletionStates(ctx context.Context, dataSetID sdktypes.BigInt, pieceIDs []sdktypes.BigInt) (CleanupPiecesState, error) {
	if s.cleanup == nil {
		return CleanupPiecesState{}, errors.New("cleanup chain reader is unavailable")
	}
	return s.cleanup.ObserveCleanupPieces(ctx, dataSetID, pieceIDs)
}

// ContextIdentity reports the payer, chain, and record keeper this service
// signs for.
func (s *StorageServiceAdapter) ContextIdentity() storage.ContextIdentity {
	return s.identity
}

func (s *StorageServiceAdapter) Download(ctx context.Context, pieceCID cid.Cid, opts *storage.DownloadOptions) (io.ReadCloser, error) {
	body, err := s.service.Download(ctx, pieceCID, opts)
	return s.transferCounters.WrapReadCloser(observability.StorageDownload, body), err
}

func (s *StorageServiceAdapter) SetTransferCounters(counters *observability.TransferCounters) {
	s.transferCounters = counters
}

func (s *StorageServiceAdapter) PrepareUpload(ctx context.Context, dataSize uint64, targets []StorageTarget) (*sdkcosts.MultiContextCosts, error) {
	return s.prepare(ctx, []uint64{dataSize}, targets)
}

func (s *StorageServiceAdapter) PrepareBatch(ctx context.Context, pieceSizes []uint64, target StorageTarget) (*sdkcosts.MultiContextCosts, error) {
	return s.prepare(ctx, pieceSizes, []StorageTarget{target})
}

func (s *StorageServiceAdapter) prepare(ctx context.Context, pieceSizes []uint64, targets []StorageTarget) (*sdkcosts.MultiContextCosts, error) {
	contexts := make([]storage.StorageContext, 0, len(targets))
	for i, target := range targets {
		adapter, ok := target.(interface{ sdkStorageContext() storage.StorageContext })
		if !ok || adapter.sdkStorageContext() == nil {
			return nil, fmt.Errorf("preparing upload: target %d was not created by the storage adapter", i)
		}
		contexts = append(contexts, adapter.sdkStorageContext())
	}
	prepared, err := s.service.Prepare(ctx, &storage.PrepareOptions{
		PieceSizes: pieceSizes,
		Contexts:   contexts,
	})
	if err != nil {
		return nil, normalizeResolutionOperationError(err)
	}
	if prepared == nil {
		return nil, nil
	}
	return prepared.Costs, nil
}

func (s *StorageServiceAdapter) SelectUploadTargets(ctx context.Context, opts storage.SelectUploadContextsOptions) ([]StorageTarget, error) {
	opts.AllowUnendorsedPrimary = true
	selection, selectErr := s.service.SelectUploadContexts(ctx, opts)
	if selection == nil {
		if selectErr == nil {
			selectErr = errors.New("storage target selection returned no result")
		}
		return nil, normalizeSelectUploadTargetsError(selectErr)
	}
	out := make([]StorageTarget, 0, len(selection.Contexts))
	for _, storageCtx := range selection.Contexts {
		target, err := wrapStorageTarget(storageCtx, s.writable)
		if err != nil {
			return nil, err
		}
		if dataSet, ok := target.(*dataSetTargetAdapter); ok {
			dataSet.providerHTTP = s.providerHTTP
			dataSet.transferCounters = s.transferCounters
		}
		out = append(out, target)
	}
	return out, normalizeSelectUploadTargetsError(selectErr)
}

func (s *StorageServiceAdapter) OpenProviderTarget(ctx context.Context, providerID sdktypes.BigInt, opts storage.NewProviderContextOptions) (ProviderTarget, error) {
	storageCtx, err := s.service.NewProviderContext(ctx, providerID, opts)
	if err != nil {
		return nil, normalizeOpenProviderTargetError(ctx, err)
	}
	if storageCtx == nil {
		return nil, errors.New("opening provider target returned no context")
	}
	target := newProviderTargetAdapter(storageCtx)
	target.providerHTTP = s.providerHTTP
	return target, nil
}

func (s *StorageServiceAdapter) OpenDataSetTarget(ctx context.Context, dataSetID sdktypes.BigInt, opts storage.NewDataSetContextOptions) (DataSetTarget, error) {
	storageCtx, err := s.service.NewDataSetContext(ctx, dataSetID, opts)
	if err != nil {
		return nil, normalizeOpenDataSetTargetError(ctx, err)
	}
	if storageCtx == nil {
		return nil, errors.New("opening data set target returned no context")
	}
	target := newDataSetTargetAdapter(storageCtx, s.writable)
	target.providerHTTP = s.providerHTTP
	target.transferCounters = s.transferCounters
	return target, nil
}

func (s *StorageServiceAdapter) OpenCleanupContext(ctx context.Context, dataSetID sdktypes.BigInt, opts storage.NewDataSetContextOptions) (CleanupContext, error) {
	storageCtx, err := s.service.NewDataSetContext(ctx, dataSetID, opts)
	if err != nil {
		return nil, normalizeOpenDataSetTargetError(ctx, err)
	}
	if storageCtx == nil {
		return nil, errors.New("opening cleanup context returned no context")
	}
	return storageCtx, nil
}

func (s *StorageServiceAdapter) FindMatchingDataSet(
	ctx context.Context,
	providerID sdktypes.BigInt,
	metadata map[string]string,
	withCDN bool,
) (*storage.DataSetRef, error) {
	dataSets, err := s.service.FindDataSets(ctx, &storage.FindDataSetsOptions{OnlyManaged: true})
	if err != nil {
		return nil, normalizeResolutionOperationError(err)
	}
	wanted := cloneDataSetMetadata(metadata)
	wanted["source"] = dataSetSource
	if withCDN {
		wanted["withCDN"] = ""
	} else {
		delete(wanted, "withCDN")
	}
	var best *storage.DataSetDetails
	for _, dataSet := range dataSets {
		if dataSet == nil || dataSet.DataSetID.IsZero() ||
			!dataSet.ProviderID.Equal(providerID) || dataSet.PDPEndEpoch != 0 ||
			!dataSet.IsLive || !dataSet.IsManaged || !maps.Equal(dataSet.Metadata, wanted) {
			continue
		}
		if best == nil ||
			(dataSet.HasActivePieces && !best.HasActivePieces) ||
			(dataSet.HasActivePieces == best.HasActivePieces && dataSet.DataSetID.Cmp(best.DataSetID) < 0) {
			best = dataSet
		}
	}
	if best == nil {
		return nil, nil
	}
	ref, err := storage.NewDataSetRef(best.ProviderID, best.DataSetID, best.ClientDataSetID)
	if err != nil {
		return nil, fmt.Errorf("building matching data set reference: %w", err)
	}
	return &ref, nil
}

func cloneDataSetMetadata(metadata map[string]string) map[string]string {
	out := make(map[string]string, len(metadata)+2)
	maps.Copy(out, metadata)
	return out
}

func wrapStorageTarget(storageCtx storage.StorageContext, writable dataSetWriteReader) (StorageTarget, error) {
	switch concrete := storageCtx.(type) {
	case *storage.ProviderContext:
		if concrete == nil {
			return nil, errors.New("storage selection returned a nil provider context")
		}
		return newProviderTargetAdapter(concrete), nil
	case *storage.DataSetContext:
		if concrete == nil {
			return nil, errors.New("storage selection returned a nil data set context")
		}
		return newDataSetTargetAdapter(concrete, writable), nil
	default:
		return nil, fmt.Errorf("storage selection returned unsupported context %T", storageCtx)
	}
}

type storageTargetAdapter struct {
	inner storage.StorageContext
}

func (c storageTargetAdapter) sdkStorageContext() storage.StorageContext { return c.inner }

func (c storageTargetAdapter) ProviderID() sdktypes.BigInt { return c.inner.ProviderID() }

func (c storageTargetAdapter) DataSetRef() (storage.DataSetRef, bool) { return c.inner.DataSetRef() }

func (c storageTargetAdapter) GetProviderInfo() storage.Provider {
	return c.inner.GetProviderInfo()
}

func (c storageTargetAdapter) CDNEnabled() bool { return c.inner.CDNEnabled() }

func (c storageTargetAdapter) PieceURL(pieceCID cid.Cid) string {
	return c.inner.PieceURL(pieceCID)
}

func (c storageTargetAdapter) ServiceURL() string { return c.inner.ServiceURL() }

type providerTargetAdapter struct {
	storageTargetAdapter
	provider     *storage.ProviderContext
	providerHTTP *http.Client
}

func newProviderTargetAdapter(provider *storage.ProviderContext) *providerTargetAdapter {
	if provider == nil {
		return nil
	}
	return &providerTargetAdapter{inner: provider, provider: provider}
}

func (c *providerTargetAdapter) CreateDataSet(ctx context.Context, opts *storage.CreateDataSetOptions) (*storage.CreateDataSetResult, error) {
	result, err := c.provider.CreateDataSet(ctx, opts)
	return result, NormalizeProviderOperationError(ctx, err)
}

func (c *providerTargetAdapter) WaitForDataSetCreated(ctx context.Context, statusURL string, clientDataSetID sdktypes.BigInt) (*storage.CreateDataSetResult, error) {
	client := c.providerHTTP
	if client == nil {
		client = NewProviderHTTPClient(defaultPDPStatusTimeout, false)
	}
	provider, err := pdp.New(c.ServiceURL(), pdp.WithHTTPClient(client), pdp.WithMaxRetries(0))
	if err != nil {
		return nil, err
	}
	pollCtx, cancel := context.WithTimeout(ctx, defaultPDPStatusTimeout)
	defer cancel()
	status, err := provider.GetDataSetCreationStatus(pollCtx, statusURL)
	if errors.Is(err, pdp.ErrTxRejected) {
		var result *storage.CreateDataSetResult
		if status != nil {
			result = &storage.CreateDataSetResult{}
			if status.CreateMessageHash != (common.Hash{}) {
				result.TransactionID = status.CreateMessageHash.Hex()
			}
			if status.ConfirmedTxHash != (common.Hash{}) {
				result.ConfirmedTransactionID = status.ConfirmedTxHash.Hex()
			}
		}
		return result, dataSetCreationRejection(status, err)
	}
	if err != nil {
		return nil, NormalizeProviderOperationError(ctx, err)
	}
	if status == nil {
		return nil, errors.New("data set observation returned no status")
	}
	if status.TxStatus != "confirmed" || !status.DataSetCreated {
		return nil, nil
	}
	if status.DataSetID == nil || status.DataSetID.IsZero() {
		return nil, errors.New("confirmed data set has no identity")
	}
	ref, err := storage.NewDataSetRef(c.ProviderID(), *status.DataSetID, clientDataSetID)
	if err != nil {
		return nil, err
	}
	result := &storage.CreateDataSetResult{TransactionID: status.CreateMessageHash.Hex(), DataSet: ref}
	if status.ConfirmedTxHash != (common.Hash{}) {
		result.ConfirmedTransactionID = status.ConfirmedTxHash.Hex()
	}
	return result, nil
}

func (c *providerTargetAdapter) ContextIdentity() storage.ContextIdentity {
	return c.provider.ContextIdentity()
}

// FindDataSetByClientDataSetID reads the chain rather than the provider, so its
// errors are not classified as provider failures.
func (c *providerTargetAdapter) FindDataSetByClientDataSetID(
	ctx context.Context,
	clientDataSetID sdktypes.BigInt,
) (storage.DataSetRef, bool, error) {
	return c.provider.FindDataSetByClientDataSetID(ctx, clientDataSetID)
}

type dataSetTargetAdapter struct {
	storageTargetAdapter
	dataSet          *storage.DataSetContext
	writable         dataSetWriteReader
	providerHTTP     *http.Client
	transferCounters *observability.TransferCounters
}

func newDataSetTargetAdapter(dataSet *storage.DataSetContext, writable dataSetWriteReader) *dataSetTargetAdapter {
	if dataSet == nil {
		return nil
	}
	return &dataSetTargetAdapter{inner: dataSet, dataSet: dataSet, writable: writable}
}

func (c *dataSetTargetAdapter) PresignForCommit(ctx context.Context, pieces []storage.PieceInput) ([]byte, error) {
	result, err := c.dataSet.PresignForCommit(ctx, pieces)
	return result, NormalizeProviderOperationError(ctx, err)
}

func (c *dataSetTargetAdapter) SubmitPull(ctx context.Context, request storage.PullRequest) (*storage.PullResult, error) {
	result, err := c.dataSet.SubmitPull(ctx, request)
	return result, NormalizeProviderOperationError(ctx, err)
}

func (c *dataSetTargetAdapter) SubmitCommit(ctx context.Context, request storage.CommitRequest) (*storage.CommitSubmission, error) {
	result, err := c.dataSet.SubmitCommit(ctx, request)
	return result, NormalizeProviderOperationError(ctx, err)
}

func (c *dataSetTargetAdapter) GetCommitStatus(ctx context.Context, statusURL string) (*storage.CommitStatus, error) {
	result, err := c.dataSet.GetCommitStatus(ctx, statusURL)
	return result, NormalizeProviderOperationError(ctx, err)
}

func (c *dataSetTargetAdapter) PieceStatus(ctx context.Context, pieceCID cid.Cid) (*storage.PieceStatus, error) {
	result, err := c.dataSet.PieceStatus(ctx, pieceCID)
	return result, NormalizeProviderOperationError(ctx, err)
}

// CheckWritable repeats the chain checks SubmitCommit makes before it contacts
// the provider.
func (c *dataSetTargetAdapter) CheckWritable(ctx context.Context) error {
	if c.writable == nil {
		return errors.New("data set state reader is unavailable")
	}
	ref, ok := c.dataSet.DataSetRef()
	if !ok {
		return errors.New("data set target has no data set")
	}
	return checkDataSetWritable(ctx, c.writable, ref.DataSetID())
}

func checkDataSetWritable(ctx context.Context, reader dataSetWriteReader, dataSetID sdktypes.BigInt) error {
	info, err := reader.GetDataSet(ctx, dataSetID)
	if err != nil {
		return normalizeDataSetLifecycleError(err)
	}
	if info == nil {
		return fmt.Errorf("FWSS returned no data set %s", dataSetID.String())
	}
	if info.PDPEndEpoch != 0 {
		return &storage.DataSetPDPPaymentTerminatedError{DataSetID: dataSetID.Copy(), PDPEndEpoch: info.PDPEndEpoch}
	}
	return normalizeDataSetLifecycleError(reader.ValidateDataSet(ctx, dataSetID))
}

var (
	_ StorageTarget  = (*storageTargetAdapter)(nil)
	_ ProviderTarget = (*providerTargetAdapter)(nil)
	_ DataSetTarget  = (*dataSetTargetAdapter)(nil)
	_ CleanupContext = (*storage.DataSetContext)(nil)
)

// ConfigureProviderHTTPClient preserves the deployment URL policy for uploads.
func (s *StorageServiceAdapter) ConfigureProviderHTTPClient(allowPrivate bool) {
	s.providerHTTP = NewProviderHTTPClient(0, allowPrivate)
}

func (s *StorageServiceAdapter) PDPVerifierAddress() common.Address { return s.verifier }

func (c *dataSetTargetAdapter) ContextIdentity() storage.ContextIdentity {
	return c.dataSet.ContextIdentity()
}

func dataSetCreationRejection(status *pdp.CreateDataSetStatus, cause error) error {
	if !errors.Is(cause, ErrProviderTransactionRejected) {
		cause = errors.Join(ErrProviderTransactionRejected, cause)
	}
	if status == nil {
		return cause
	}
	ok, dataSetID, confirmedHash := "unknown", "unknown", "unknown"
	if status.OK != nil {
		ok = fmt.Sprint(*status.OK)
	}
	if status.DataSetID != nil {
		dataSetID = status.DataSetID.String()
	}
	if status.ConfirmedTxHash != (common.Hash{}) {
		confirmedHash = status.ConfirmedTxHash.Hex()
	}
	return fmt.Errorf("data set creation tx_hash=%s confirmed_tx_hash=%s service=%q tx_status=%q data_set_created=%t ok=%s data_set_id=%s: %w",
		status.CreateMessageHash.Hex(), confirmedHash, status.Service, status.TxStatus, status.DataSetCreated, ok, dataSetID, cause)
}
