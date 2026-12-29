//go:build systemtest

package systemtest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/big"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ipfs/go-cid"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/observability"
	"github.com/strahe/synaps3/internal/providerbenchmark"
	"github.com/strahe/synaps3/internal/storagecommit"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/testutil"
	appTypes "github.com/strahe/synaps3/internal/types"
	"github.com/strahe/synaps3/internal/walletoperation"
	sdkcosts "github.com/strahe/synapse-go/costs"
	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/piece"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
)

var errInvalidFilecoinSequence = errors.New("memory filecoin: invalid operation sequence")

type memoryDataSet struct {
	id               sdktypes.BigInt
	clientID         sdktypes.BigInt
	provider         sdktypes.BigInt
	metadata         map[string]string
	withCDN          bool
	pieces           map[string]cid.Cid
	removals         map[string]struct{}
	removalsObserved bool
	cleanup          bool
}

type memoryAuthorization struct {
	dataSetID string
	pieces    []string
}

type memoryPiece struct {
	content           []byte
	storedProviders   map[string]struct{}
	committedDataSets map[string]struct{}
}

// StorageFunding controls the two quotes independently. Zero means fully funded.
type StorageFunding struct {
	UploadDeposit      uint64
	BatchDeposit       uint64
	BatchNeedsApproval bool
}

type FilecoinCalls struct {
	LastUploadSize      uint64
	LastUploadProviders []string
	LastBatchDataSet    string
	LastBatchSizes      []uint64
	Creates             int
	Commits             int
	TerminationChecks   int
	RelayTerminations   int
	DirectTerminations  int
}

// MemoryFilecoin is a concurrent, stateful Filecoin boundary for system tests.
type MemoryFilecoin struct {
	mu                  sync.RWMutex
	funding             StorageFunding
	calls               FilecoinCalls
	terminationMismatch string

	providers              []sdktypes.BigInt
	dataSets               map[string]*memoryDataSet
	pendingDataSets        map[string]sdktypes.BigInt
	submissions            map[string]sdktypes.BigInt
	commitSubmissions      map[string]storage.CommitSubmission
	commitPieceIDs         map[string][]sdktypes.BigInt
	authorizations         map[string]memoryAuthorization
	commitsByAuthorization map[string]storage.CommitSubmission
	// clientNonces records, by add-pieces nonce, what FWSS would: the data set
	// the pieces joined and the piece ID it assigns next.
	clientNonces     map[string]synapse.ClientNonceState
	pieces           map[string]*memoryPiece
	storeSessions    map[string]*memoryStoreSession
	nextStoreSession uint64
	nextDataSet      map[string]uint64
	nextPiece        uint64
	nextRemoval      uint64
	removalFees      uint64
	removalReceipts  map[common.Hash]*ethtypes.Receipt
	// terminated records the epoch at which each data set's service ends, and
	// epoch is the observed chain head. Tests advance the head to prove that
	// retirement waits for the chain rather than for the call returning.
	terminated map[string]int64
	epoch      int64
	// terminationDelay is how far ahead of the chain head a terminated service
	// ends. Zero means the end of term is already reached.
	terminationDelay int64
}

// MemoryFilecoinProviders is how many providers the fake offers. One more than
// a bucket's default replica count, so an approved replacement always has an
// unused provider to move to.
const MemoryFilecoinProviders = 4

// NewMemoryFilecoin creates deterministic active storage providers.
func NewMemoryFilecoin() *MemoryFilecoin {
	return &MemoryFilecoin{
		// The fourth provider is never used by a fresh bucket, so an approved
		// replacement always has somewhere to move to.
		providers: []sdktypes.BigInt{
			sdktypes.NewBigInt(101),
			sdktypes.NewBigInt(102),
			sdktypes.NewBigInt(103),
			sdktypes.NewBigInt(104),
		},
		dataSets:               make(map[string]*memoryDataSet),
		pendingDataSets:        make(map[string]sdktypes.BigInt),
		submissions:            make(map[string]sdktypes.BigInt),
		commitSubmissions:      make(map[string]storage.CommitSubmission),
		commitPieceIDs:         make(map[string][]sdktypes.BigInt),
		authorizations:         make(map[string]memoryAuthorization),
		commitsByAuthorization: make(map[string]storage.CommitSubmission),
		clientNonces:           make(map[string]synapse.ClientNonceState),
		pieces:                 make(map[string]*memoryPiece),
		storeSessions:          make(map[string]*memoryStoreSession),
		nextStoreSession:       1,
		nextDataSet:            make(map[string]uint64),
		nextPiece:              1,
		nextRemoval:            1,
		removalReceipts:        make(map[common.Hash]*ethtypes.Receipt),
		terminated:             make(map[string]int64),
		epoch:                  1000,
	}
}

// Probe returns stable relative upload durations without leaving the in-memory boundary.
func (m *MemoryFilecoin) Probe(ctx context.Context, serviceURL string) (providerbenchmark.Measurement, error) {
	if err := ctx.Err(); err != nil {
		return providerbenchmark.Measurement{}, err
	}
	for index, providerID := range m.providers {
		if serviceURL == fmt.Sprintf("https://provider-%s.system.invalid", providerID.String()) {
			return providerbenchmark.Measurement{Bytes: providerbenchmark.SampleBytes, Duration: time.Duration(len(m.providers)-index) * time.Millisecond}, nil
		}
	}
	return providerbenchmark.Measurement{}, fmt.Errorf("%w: unknown provider service URL", errInvalidFilecoinSequence)
}

func (m *MemoryFilecoin) SetFunding(funding StorageFunding) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.funding = funding
}

func (m *MemoryFilecoin) Calls() FilecoinCalls {
	m.mu.RLock()
	defer m.mu.RUnlock()
	calls := m.calls
	calls.LastUploadProviders = slices.Clone(calls.LastUploadProviders)
	calls.LastBatchSizes = slices.Clone(calls.LastBatchSizes)
	return calls
}

func (m *MemoryFilecoin) PrepareUpload(ctx context.Context, size uint64, targets []synapse.StorageTarget) (*sdkcosts.MultiContextCosts, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("%w: upload has no contexts", errInvalidFilecoinSequence)
	}
	providers := make([]string, len(targets))
	for i, target := range targets {
		providers[i] = target.ProviderID().String()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls.LastUploadSize, m.calls.LastUploadProviders = size, providers
	return &sdkcosts.MultiContextCosts{
		DepositNeeded: new(big.Int).SetUint64(m.funding.UploadDeposit),
		Ready:         m.funding.UploadDeposit == 0,
	}, nil
}

func (m *MemoryFilecoin) PrepareBatch(ctx context.Context, sizes []uint64, target synapse.StorageTarget) (*sdkcosts.MultiContextCosts, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ref, bound := target.DataSetRef()
	if !bound || len(sizes) == 0 {
		return nil, fmt.Errorf("%w: batch quote requires a dataset and pieces", errInvalidFilecoinSequence)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls.LastBatchDataSet, m.calls.LastBatchSizes = ref.DataSetID().String(), slices.Clone(sizes)
	return &sdkcosts.MultiContextCosts{
		DepositNeeded:        new(big.Int).SetUint64(m.funding.BatchDeposit),
		NeedsFWSSMaxApproval: m.funding.BatchNeedsApproval,
		Ready:                m.funding.BatchDeposit == 0 && !m.funding.BatchNeedsApproval,
	}, nil
}

func (m *MemoryFilecoin) SelectUploadTargets(ctx context.Context, opts storage.SelectUploadContextsOptions) ([]synapse.StorageTarget, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if opts.Copies <= 0 {
		return nil, fmt.Errorf("memory filecoin: positive copy count is required")
	}
	excluded := make(map[string]struct{}, len(opts.ExcludeProviderIDs))
	for _, providerID := range opts.ExcludeProviderIDs {
		excluded[providerID.String()] = struct{}{}
	}
	selected := make([]sdktypes.BigInt, 0, opts.Copies)
	for _, providerID := range m.providers {
		if _, skip := excluded[providerID.String()]; skip {
			continue
		}
		selected = append(selected, providerID.Copy())
		if len(selected) == opts.Copies {
			break
		}
	}
	if len(selected) != opts.Copies {
		return nil, fmt.Errorf("memory filecoin: requested %d copies, only %d providers available", opts.Copies, len(selected))
	}
	targets := make([]synapse.StorageTarget, 0, len(selected))
	for _, providerID := range selected {
		ref, err := m.FindMatchingDataSet(ctx, providerID, opts.DataSetMetadata, optionBool(opts.WithCDN))
		if err != nil {
			return nil, err
		}
		if ref != nil {
			targets = append(targets, m.newDataSetTarget(*ref, optionBool(opts.WithCDN)))
		} else {
			targets = append(targets, m.newProviderTarget(providerID, opts.DataSetMetadata, optionBool(opts.WithCDN)))
		}
	}
	return targets, nil
}

func (m *MemoryFilecoin) OpenProviderTarget(ctx context.Context, providerID sdktypes.BigInt, opts storage.NewProviderContextOptions) (synapse.ProviderTarget, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !m.hasProvider(providerID) {
		return nil, fmt.Errorf("memory filecoin: unknown provider %s", providerID.String())
	}
	return m.newProviderTarget(providerID, opts.DataSetMetadata, optionBool(opts.WithCDN)), nil
}

func (m *MemoryFilecoin) OpenDataSetTarget(ctx context.Context, dataSetID sdktypes.BigInt, opts storage.NewDataSetContextOptions) (synapse.DataSetTarget, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	dataSet := m.dataSets[dataSetID.String()]
	m.mu.RUnlock()
	if dataSet == nil {
		return nil, fmt.Errorf("memory filecoin: unknown dataset %s", dataSetID.String())
	}
	if opts.ProviderID != nil && !dataSet.provider.Equal(*opts.ProviderID) {
		return nil, fmt.Errorf("memory filecoin: dataset %s belongs to provider %s, not %s", dataSetID.String(), dataSet.provider.String(), opts.ProviderID.String())
	}
	ref, err := storage.NewDataSetRef(dataSet.provider, dataSet.id, dataSet.clientID)
	if err != nil {
		return nil, err
	}
	withCDN := dataSet.withCDN
	if opts.WithCDN != nil {
		withCDN = *opts.WithCDN
	}
	return m.newDataSetTarget(ref, withCDN), nil
}

func (m *MemoryFilecoin) OpenCleanupContext(ctx context.Context, dataSetID sdktypes.BigInt, opts storage.NewDataSetContextOptions) (synapse.CleanupContext, error) {
	target, err := m.OpenDataSetTarget(ctx, dataSetID, opts)
	if err != nil {
		return nil, err
	}
	return target.(*memoryDataSetTarget), nil
}

func (m *MemoryFilecoin) Download(ctx context.Context, pieceCID cid.Cid, _ *storage.DownloadOptions) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	piece := m.pieces[pieceCID.String()]
	if piece == nil {
		m.mu.RUnlock()
		return nil, fmt.Errorf("memory filecoin: unknown CID %s", pieceCID)
	}
	if len(piece.committedDataSets) == 0 {
		m.mu.RUnlock()
		return nil, fmt.Errorf("%w: CID %s has not been committed", errInvalidFilecoinSequence, pieceCID)
	}
	content := bytes.Clone(piece.content)
	m.mu.RUnlock()
	return io.NopCloser(bytes.NewReader(content)), nil
}

// StoredPiece returns the bytes the providers hold for a piece.
func (m *MemoryFilecoin) StoredPiece(pieceCID string) ([]byte, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	piece := m.pieces[pieceCID]
	if piece == nil {
		return nil, false
	}
	return bytes.Clone(piece.content), true
}

// DamagePiece changes the byte at offset in the piece the providers hold.
func (m *MemoryFilecoin) DamagePiece(pieceCID string, offset int) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	piece := m.pieces[pieceCID]
	if piece == nil || offset < 0 || offset >= len(piece.content) {
		return false
	}
	piece.content[offset] ^= 0xff
	return true
}

// DataSetMetadata returns the metadata of every data set by data set ID.
func (m *MemoryFilecoin) DataSetMetadata() map[string]map[string]string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]map[string]string, len(m.dataSets))
	for id, dataSet := range m.dataSets {
		out[id] = cloneMemoryMetadata(dataSet.metadata)
	}
	return out
}

func (m *MemoryFilecoin) hasProvider(id sdktypes.BigInt) bool {
	return slices.ContainsFunc(m.providers, func(provider sdktypes.BigInt) bool { return provider.Equal(id) })
}

func (m *MemoryFilecoin) FindMatchingDataSet(
	ctx context.Context,
	providerID sdktypes.BigInt,
	metadata map[string]string,
	withCDN bool,
) (*storage.DataSetRef, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	wantedMetadata := canonicalMemoryDataSetMetadata(metadata, withCDN)
	var best *memoryDataSet
	for _, dataSet := range m.dataSets {
		if !dataSet.provider.Equal(providerID) || dataSet.withCDN != withCDN ||
			!maps.Equal(dataSet.metadata, wantedMetadata) {
			continue
		}
		if _, terminated := m.terminated[dataSet.id.String()]; terminated {
			continue
		}
		if best == nil ||
			(len(dataSet.pieces) > 0 && len(best.pieces) == 0) ||
			((len(dataSet.pieces) > 0) == (len(best.pieces) > 0) && dataSet.id.Cmp(best.id) < 0) {
			best = dataSet
		}
	}
	if best == nil {
		return nil, nil
	}
	ref, err := storage.NewDataSetRef(best.provider, best.id, best.clientID)
	if err != nil {
		return nil, err
	}
	return &ref, nil
}

func cloneMemoryMetadata(metadata map[string]string) map[string]string {
	out := make(map[string]string, len(metadata))
	maps.Copy(out, metadata)
	return out
}

func canonicalMemoryDataSetMetadata(metadata map[string]string, withCDN bool) map[string]string {
	out := cloneMemoryMetadata(metadata)
	out["source"] = "synaps3"
	if withCDN {
		out["withCDN"] = ""
	} else {
		delete(out, "withCDN")
	}
	return out
}

func (m *MemoryFilecoin) newProviderTarget(providerID sdktypes.BigInt, metadata map[string]string, withCDN bool) *memoryProviderTarget {
	return &memoryProviderTarget{
		filecoin: m, provider: providerID.Copy(), withCDN: withCDN,
		metadata: canonicalMemoryDataSetMetadata(metadata, withCDN),
	}
}

func (m *MemoryFilecoin) newDataSetTarget(ref storage.DataSetRef, withCDN bool) *memoryDataSetTarget {
	return &memoryDataSetTarget{
		filecoin: m, provider: ref.ProviderID(), withCDN: withCDN,
		ref: ref,
	}
}

func optionBool(value *bool) bool { return value != nil && *value }

type memoryTarget struct {
	filecoin *MemoryFilecoin
	provider sdktypes.BigInt
	withCDN  bool
}

func (c *memoryTarget) ProviderID() sdktypes.BigInt { return c.provider.Copy() }

func (c *memoryTarget) GetProviderInfo() storage.Provider {
	return storage.Provider{ID: c.ProviderID(), ServiceURL: c.ServiceURL()}
}

func (c *memoryTarget) CDNEnabled() bool { return c.withCDN }

func (c *memoryTarget) ServiceURL() string {
	return fmt.Sprintf("https://provider-%s.system.invalid", c.provider.String())
}

func (c *memoryTarget) PieceURL(pieceCID cid.Cid) string {
	return c.ServiceURL() + "/public/" + pieceCID.String()
}

// FindParkedPiece observes provider-local bytes independently of registration.
func (m *MemoryFilecoin) FindParkedPiece(ctx context.Context, serviceURL string, pieceCID cid.Cid) (synapse.ParkedPieceState, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, provider := range m.providers {
		if strings.TrimSuffix(serviceURL, "/") != fmt.Sprintf("https://provider-%s.system.invalid", provider.String()) {
			continue
		}
		if piece := m.pieces[pieceCID.String()]; piece != nil {
			if _, exists := piece.storedProviders[provider.String()]; exists {
				return synapse.ParkedPieceReady, nil
			}
		}
		return synapse.ParkedPieceMissing, nil
	}
	return "", fmt.Errorf("%w: unknown provider service URL", errInvalidFilecoinSequence)
}

type memoryProviderTarget struct {
	memoryTarget
	metadata map[string]string
}

func (c *memoryProviderTarget) DataSetRef() (storage.DataSetRef, bool) {
	return storage.DataSetRef{}, false
}

type memoryDataSetTarget struct {
	memoryTarget
	ref storage.DataSetRef
}

type memoryStoreSession struct {
	provider string
	claimed  bool
	complete bool
	pieceCID cid.Cid
	content  []byte
}

func (c *memoryDataSetTarget) DataSetRef() (storage.DataSetRef, bool) { return c.ref, true }

func (c *memoryDataSetTarget) DataSetID() *sdktypes.BigInt {
	id := c.ref.DataSetID()
	return &id
}

func (c *memoryProviderTarget) CreateDataSet(ctx context.Context, opts *storage.CreateDataSetOptions) (*storage.CreateDataSetResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m := c.filecoin
	m.mu.Lock()
	m.calls.Creates++
	providerKey := c.provider.String()
	id, ok := m.pendingDataSets[providerKey]
	if !ok {
		m.nextDataSet[providerKey]++
		providerNumber, _ := c.provider.Uint64()
		id = sdktypes.NewBigInt(providerNumber*1000 + m.nextDataSet[providerKey])
		m.pendingDataSets[providerKey] = id.Copy()
	}
	clientIDValue, _ := id.Uint64()
	clientID := sdktypes.NewBigInt(clientIDValue + 500000)
	if opts != nil && opts.ClientDataSetID != nil {
		clientID = opts.ClientDataSetID.Copy()
	}
	txID := "create-" + id.String()
	m.submissions[txID] = id.Copy()
	dataSet := &memoryDataSet{
		id: id.Copy(), clientID: clientID.Copy(), provider: c.provider.Copy(),
		metadata: cloneMemoryMetadata(c.metadata), withCDN: c.withCDN,
		pieces: make(map[string]cid.Cid),
	}
	m.dataSets[id.String()] = dataSet
	delete(m.pendingDataSets, providerKey)
	m.mu.Unlock()

	submission := storage.CreateDataSetSubmission{
		ProviderID: c.provider.Copy(), TransactionID: txID,
		StatusURL: c.ServiceURL() + "/status/" + txID, ClientDataSetID: clientID.Copy(),
	}
	if opts != nil && opts.OnSubmitted != nil {
		opts.OnSubmitted(submission)
	}
	ref, err := storage.NewDataSetRef(c.provider, id, clientID)
	if err != nil {
		return nil, err
	}
	return &storage.CreateDataSetResult{TransactionID: txID, DataSet: ref}, nil
}

func (c *memoryProviderTarget) ContextIdentity() storage.ContextIdentity {
	return storage.ContextIdentity{
		Payer:        testutil.ObjectCrypt().Owner(),
		ChainID:      314159,
		RecordKeeper: common.HexToAddress("0x00000000000000000000000000000000000000b2"),
	}
}

func (c *memoryProviderTarget) FindDataSetByClientDataSetID(ctx context.Context, clientID sdktypes.BigInt) (storage.DataSetRef, bool, error) {
	if err := ctx.Err(); err != nil {
		return storage.DataSetRef{}, false, err
	}
	c.filecoin.mu.RLock()
	defer c.filecoin.mu.RUnlock()
	for _, dataSet := range c.filecoin.dataSets {
		if dataSet.provider.Equal(c.provider) && dataSet.clientID.Equal(clientID) {
			ref, err := storage.NewDataSetRef(c.provider, dataSet.id, dataSet.clientID)
			return ref, err == nil, err
		}
	}
	return storage.DataSetRef{}, false, nil
}

func (c *memoryProviderTarget) WaitForDataSetCreated(ctx context.Context, statusURL string, clientDataSetID sdktypes.BigInt) (*storage.CreateDataSetResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	txID, ok := strings.CutPrefix(statusURL, c.ServiceURL()+"/status/")
	if !ok || txID == "" {
		return nil, fmt.Errorf("%w: invalid dataset status URL %q", errInvalidFilecoinSequence, statusURL)
	}
	c.filecoin.mu.RLock()
	id, ok := c.filecoin.submissions[txID]
	dataSet := c.filecoin.dataSets[id.String()]
	c.filecoin.mu.RUnlock()
	if !ok || dataSet == nil || !dataSet.provider.Equal(c.provider) || !dataSet.clientID.Equal(clientDataSetID) {
		return nil, fmt.Errorf("%w: unknown dataset submission %q", errInvalidFilecoinSequence, txID)
	}
	ref, err := storage.NewDataSetRef(c.provider, id, dataSet.clientID)
	if err != nil {
		return nil, err
	}
	return &storage.CreateDataSetResult{TransactionID: txID, DataSet: ref}, nil
}

func (c *memoryDataSetTarget) CreateStoreSession(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if c.DataSetID() == nil {
		return "", fmt.Errorf("%w: store requires a dataset", errInvalidFilecoinSequence)
	}
	c.filecoin.mu.Lock()
	defer c.filecoin.mu.Unlock()
	id := fmt.Sprintf("00000000-0000-4000-8000-%012x", c.filecoin.nextStoreSession)
	c.filecoin.nextStoreSession++
	c.filecoin.storeSessions[id] = &memoryStoreSession{provider: c.provider.String()}
	return id, nil
}

func (c *memoryDataSetTarget) UploadStoreSession(ctx context.Context, serviceURL, sessionID string, reader io.Reader, opts *storage.StoreOptions) (*storage.StoreResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if opts == nil || !opts.PieceCID.Defined() {
		return nil, errors.New("memory filecoin: upload requires a piece identity")
	}
	c.filecoin.mu.Lock()
	session := c.filecoin.storeSessions[sessionID]
	if session == nil || session.provider != c.provider.String() || serviceURL != c.ServiceURL() {
		c.filecoin.mu.Unlock()
		return nil, synapse.ErrStoreSessionMissing
	}
	if session.claimed {
		c.filecoin.mu.Unlock()
		return nil, synapse.ErrStoreSessionClaimed
	}
	session.claimed = true
	c.filecoin.mu.Unlock()
	complete := false
	defer func() {
		if !complete {
			c.filecoin.mu.Lock()
			session.claimed = false
			c.filecoin.mu.Unlock()
		}
	}()
	content, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	pieceInfo, err := piece.CalculateFromBytes(content)
	if err != nil {
		return nil, fmt.Errorf("memory filecoin: calculating piece identity: %w", err)
	}
	pieceCID := pieceInfo.CIDv2
	if !opts.PieceCID.Equals(pieceCID) {
		return nil, fmt.Errorf("memory filecoin: supplied CID does not match content")
	}
	if opts.OnProgress != nil {
		opts.OnProgress(int64(len(content)))
	}
	c.filecoin.mu.Lock()
	session.pieceCID, session.content, session.complete = pieceCID, bytes.Clone(content), true
	c.filecoin.mu.Unlock()
	complete = true
	return &storage.StoreResult{PieceCID: pieceCID, Size: int64(len(content))}, nil
}

func (c *memoryDataSetTarget) FinalizeStoreSession(ctx context.Context, serviceURL, sessionID string, pieceCID cid.Cid) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.filecoin.mu.Lock()
	defer c.filecoin.mu.Unlock()
	session := c.filecoin.storeSessions[sessionID]
	if session == nil || session.provider != c.provider.String() || serviceURL != c.ServiceURL() {
		return synapse.ErrStoreSessionMissing
	}
	if !session.complete {
		return synapse.ErrStoreSessionIncomplete
	}
	if !session.pieceCID.Equals(pieceCID) {
		return errors.New("memory filecoin: finalized CID does not match uploaded content")
	}
	stored := c.filecoin.pieces[pieceCID.String()]
	if stored == nil {
		stored = &memoryPiece{
			content:           bytes.Clone(session.content),
			storedProviders:   make(map[string]struct{}),
			committedDataSets: make(map[string]struct{}),
		}
		c.filecoin.pieces[pieceCID.String()] = stored
	} else if !bytes.Equal(stored.content, session.content) {
		return errors.New("memory filecoin: CID content mismatch")
	}
	stored.storedProviders[c.provider.String()] = struct{}{}
	delete(c.filecoin.storeSessions, sessionID)
	return nil
}

func (c *memoryDataSetTarget) PresignForCommit(ctx context.Context, pieces []storage.PieceInput) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.DataSetID() == nil || len(pieces) == 0 {
		return nil, fmt.Errorf("%w: presign requires a dataset and pieces", errInvalidFilecoinSequence)
	}
	c.filecoin.mu.RLock()
	for _, input := range pieces {
		piece := c.filecoin.pieces[input.PieceCID.String()]
		if piece == nil {
			c.filecoin.mu.RUnlock()
			return nil, fmt.Errorf("memory filecoin: unknown CID %s", input.PieceCID)
		}
	}
	c.filecoin.mu.RUnlock()
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	extra, err := memoryAddPiecesExtraData.Pack(new(big.Int).SetBytes(nonce[:]), [][]string{}, [][]string{}, []byte("commit-"+c.provider.String()))
	if err != nil {
		return nil, err
	}
	ordered := make([]string, len(pieces))
	for i, input := range pieces {
		ordered[i] = input.PieceCID.String()
	}
	c.filecoin.mu.Lock()
	c.filecoin.authorizations[string(extra)] = memoryAuthorization{dataSetID: c.DataSetID().String(), pieces: ordered}
	c.filecoin.mu.Unlock()
	return extra, nil
}

// validateAuthorization runs with the Filecoin lock held and checks the signed
// target and ordered CID list for both transfer and registration.
func (c *memoryDataSetTarget) validateAuthorization(extra []byte, pieces []cid.Cid) error {
	authorization, ok := c.filecoin.authorizations[string(extra)]
	if !ok || authorization.dataSetID != c.DataSetID().String() || len(authorization.pieces) != len(pieces) {
		return fmt.Errorf("%w: authorization does not match target and pieces", errInvalidFilecoinSequence)
	}
	for i, pieceCID := range pieces {
		if authorization.pieces[i] != pieceCID.String() {
			return fmt.Errorf("%w: authorization does not match ordered pieces", errInvalidFilecoinSequence)
		}
	}
	return nil
}

// memoryAddPiecesExtraData encodes extra data the way the SDK signs an
// add-pieces request, so the nonce in it can be read back.
var memoryAddPiecesExtraData = func() abi.Arguments {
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

func (c *memoryDataSetTarget) SubmitPull(ctx context.Context, request storage.PullRequest) (*storage.PullResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.DataSetID() == nil || len(request.Pieces) == 0 {
		return nil, fmt.Errorf("%w: pull requires a dataset and pieces", errInvalidFilecoinSequence)
	}
	c.filecoin.mu.RLock()
	err := c.validateAuthorization(request.ExtraData, request.Pieces)
	if err == nil {
		nonce, parseErr := storagecommit.ExtraDataNonce(request.ExtraData)
		err = parseErr
		if err == nil && c.filecoin.clientNonces[nonce.String()].Consumed {
			err = fmt.Errorf("%w: pull authorization nonce was consumed", errInvalidFilecoinSequence)
		}
	}
	c.filecoin.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	results := make([]storage.PullPieceResult, 0, len(request.Pieces))
	for _, pieceCID := range request.Pieces {
		if request.From != nil && request.From(pieceCID) == "" {
			return nil, fmt.Errorf("memory filecoin: empty source URL for %s", pieceCID)
		}
		c.filecoin.mu.Lock()
		piece := c.filecoin.pieces[pieceCID.String()]
		if piece == nil || len(piece.storedProviders) == 0 {
			c.filecoin.mu.Unlock()
			return nil, fmt.Errorf("memory filecoin: unknown CID %s", pieceCID)
		}
		piece.storedProviders[c.provider.String()] = struct{}{}
		c.filecoin.mu.Unlock()
		if request.OnProgress != nil {
			request.OnProgress(pieceCID, storage.PullStatusComplete)
		}
		results = append(results, storage.PullPieceResult{PieceCID: pieceCID, Status: storage.PullStatusComplete})
	}
	return &storage.PullResult{Status: storage.PullStatusComplete, Pieces: results}, nil
}

func (c *memoryDataSetTarget) SubmitCommit(ctx context.Context, request storage.CommitRequest) (*storage.CommitSubmission, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dataSetID := c.DataSetID()
	if dataSetID == nil || len(request.Pieces) == 0 || len(request.ExtraData) == 0 {
		return nil, fmt.Errorf("%w: commit requires a dataset, pieces, and authorization", errInvalidFilecoinSequence)
	}
	nonce, err := storagecommit.ExtraDataNonce(request.ExtraData)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errInvalidFilecoinSequence, err)
	}
	c.filecoin.mu.Lock()
	c.filecoin.calls.Commits++
	if err := c.validateAuthorization(request.ExtraData, pieceCIDs(request.Pieces)); err != nil {
		c.filecoin.mu.Unlock()
		return nil, err
	}
	if previous, ok := c.filecoin.commitsByAuthorization[string(request.ExtraData)]; ok {
		c.filecoin.mu.Unlock()
		if request.OnSubmitted != nil {
			request.OnSubmitted(previous)
		}
		return &previous, nil
	}
	if c.filecoin.clientNonces[nonce.String()].Consumed {
		c.filecoin.mu.Unlock()
		return nil, fmt.Errorf("%w: authorization nonce was consumed", errInvalidFilecoinSequence)
	}
	dataSet := c.filecoin.dataSets[dataSetID.String()]
	if dataSet == nil || !dataSet.provider.Equal(c.provider) {
		c.filecoin.mu.Unlock()
		return nil, fmt.Errorf("%w: dataset %s is unavailable", errInvalidFilecoinSequence, dataSetID.String())
	}
	pieceIDs := make([]sdktypes.BigInt, 0, len(request.Pieces))
	for _, input := range request.Pieces {
		piece := c.filecoin.pieces[input.PieceCID.String()]
		if piece == nil {
			c.filecoin.mu.Unlock()
			return nil, fmt.Errorf("memory filecoin: unknown CID %s", input.PieceCID)
		}
		if _, ok := piece.storedProviders[c.provider.String()]; !ok {
			c.filecoin.mu.Unlock()
			return nil, fmt.Errorf("%w: provider %s has not stored %s", errInvalidFilecoinSequence, c.provider.String(), input.PieceCID)
		}
	}
	for _, input := range request.Pieces {
		piece := c.filecoin.pieces[input.PieceCID.String()]
		pieceID := sdktypes.NewBigInt(c.filecoin.nextPiece)
		c.filecoin.nextPiece++
		dataSet.pieces[pieceID.String()] = input.PieceCID
		pieceIDs = append(pieceIDs, pieceID.Copy())
		piece.committedDataSets[dataSetID.String()] = struct{}{}
	}
	if _, consumed := c.filecoin.clientNonces[nonce.String()]; !consumed {
		next, err := sdktypes.BigIntFromBig(new(big.Int).Add(pieceIDs[len(pieceIDs)-1].Big(), big.NewInt(1)))
		if err != nil {
			c.filecoin.mu.Unlock()
			return nil, err
		}
		c.filecoin.clientNonces[nonce.String()] = synapse.ClientNonceState{
			Consumed: true, DataSetID: dataSetID.Copy(), NextPieceID: next,
		}
	}
	txID := fmt.Sprintf("commit-%s-%s", dataSetID.String(), pieceIDs[0].String())
	submission := storage.CommitSubmission{
		Kind: storage.CommitKindAddPieces, TransactionID: txID,
		StatusURL:  c.ServiceURL() + "/status/" + txID,
		ProviderID: c.provider.Copy(), DataSet: &c.ref,
		PieceCIDs: append([]cid.Cid(nil), pieceCIDs(request.Pieces)...),
	}
	c.filecoin.commitSubmissions[submission.StatusURL] = submission
	c.filecoin.commitPieceIDs[submission.StatusURL] = pieceIDs
	c.filecoin.commitsByAuthorization[string(request.ExtraData)] = submission
	c.filecoin.mu.Unlock()
	if request.OnSubmitted != nil {
		request.OnSubmitted(submission)
	}
	return &submission, nil
}

func (c *memoryDataSetTarget) GetCommitStatus(ctx context.Context, statusURL string) (*storage.CommitStatus, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.filecoin.mu.RLock()
	submission, found := c.filecoin.commitSubmissions[statusURL]
	c.filecoin.mu.RUnlock()
	dataSetID := c.DataSetID()
	if !found || dataSetID == nil || submission.Kind != storage.CommitKindAddPieces || submission.DataSet == nil ||
		!submission.ProviderID.Equal(c.provider) || !submission.DataSet.DataSetID().Equal(*dataSetID) || len(submission.PieceCIDs) == 0 {
		return nil, fmt.Errorf("%w: commit submission does not match target", errInvalidFilecoinSequence)
	}
	c.filecoin.mu.RLock()
	defer c.filecoin.mu.RUnlock()
	dataSet := c.filecoin.dataSets[dataSetID.String()]
	if dataSet == nil || !dataSet.provider.Equal(c.provider) {
		return nil, fmt.Errorf("%w: dataset %s is unavailable", errInvalidFilecoinSequence, dataSetID.String())
	}
	pieceIDs := c.filecoin.commitPieceIDs[statusURL]
	if len(pieceIDs) != len(submission.PieceCIDs) {
		return nil, fmt.Errorf("%w: commit piece IDs are missing", errInvalidFilecoinSequence)
	}
	expectedTxID := fmt.Sprintf("commit-%s-%s", dataSetID.String(), pieceIDs[0].String())
	if submission.TransactionID != expectedTxID {
		return nil, fmt.Errorf("%w: unknown commit transaction %q", errInvalidFilecoinSequence, submission.TransactionID)
	}
	return &storage.CommitStatus{
		Kind: storage.CommitKindAddPieces, State: storage.CommitStateConfirmed,
		TransactionID: submission.TransactionID, DataSet: &c.ref, PieceIDs: pieceIDs,
	}, nil
}

// CheckWritable accepts a data set the fake holds.
func (c *memoryDataSetTarget) CheckWritable(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.filecoin.mu.RLock()
	defer c.filecoin.mu.RUnlock()
	dataSet := c.filecoin.dataSets[c.ref.DataSetID().String()]
	if dataSet == nil || !dataSet.provider.Equal(c.provider) {
		return storage.ErrDataSetUnavailable
	}
	return nil
}

// ClientNonce reports the add-pieces nonces SubmitCommit consumed.
func (m *MemoryFilecoin) ClientNonce(ctx context.Context, nonce sdktypes.BigInt) (synapse.ClientNonceState, error) {
	if err := ctx.Err(); err != nil {
		return synapse.ClientNonceState{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	state := m.clientNonces[nonce.String()]
	return synapse.ClientNonceState{
		Consumed: state.Consumed, DataSetID: state.DataSetID.Copy(), NextPieceID: state.NextPieceID.Copy(),
	}, nil
}

// PieceCIDAt returns the piece a data set holds at a piece ID.
func (m *MemoryFilecoin) PieceCIDAt(ctx context.Context, dataSetID, pieceID sdktypes.BigInt) (cid.Cid, error) {
	if err := ctx.Err(); err != nil {
		return cid.Undef, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	dataSet := m.dataSets[dataSetID.String()]
	if dataSet == nil {
		return cid.Undef, nil
	}
	return dataSet.pieces[pieceID.String()], nil
}

func pieceCIDs(pieces []storage.PieceInput) []cid.Cid {
	out := make([]cid.Cid, len(pieces))
	for i := range pieces {
		out[i] = pieces[i].PieceCID
	}
	return out
}

func (c *memoryDataSetTarget) DeletePiecesByID(ctx context.Context, pieceIDs []sdktypes.BigInt) (*sdktypes.WriteResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dataSetID := c.DataSetID()
	if dataSetID == nil {
		return nil, fmt.Errorf("%w: delete requires a dataset", errInvalidFilecoinSequence)
	}
	c.filecoin.mu.Lock()
	defer c.filecoin.mu.Unlock()
	dataSet := c.filecoin.dataSets[dataSetID.String()]
	if dataSet == nil {
		return nil, fmt.Errorf("memory filecoin: unknown dataset %s", dataSetID.String())
	}
	if _, terminated := c.filecoin.terminated[dataSetID.String()]; terminated || dataSet.cleanup {
		return nil, &pdp.HTTPError{StatusCode: http.StatusInternalServerError, Body: "data set service has ended"}
	}
	requested := make(map[string]struct{}, len(pieceIDs))
	for _, id := range pieceIDs {
		key := id.String()
		if _, found := dataSet.pieces[key]; !found {
			return nil, &pdp.HTTPError{StatusCode: http.StatusInternalServerError, Body: "piece is not live"}
		}
		if _, queued := dataSet.removals[key]; queued {
			return nil, &pdp.HTTPError{StatusCode: http.StatusInternalServerError, Body: "piece is already queued"}
		}
		requested[key] = struct{}{}
	}
	if len(requested) == 0 {
		return nil, &pdp.HTTPError{StatusCode: http.StatusInternalServerError, Body: "empty removal batch"}
	}
	if dataSet.removals == nil {
		dataSet.removals = make(map[string]struct{})
	}
	maps.Copy(dataSet.removals, requested)
	dataSet.removalsObserved = false
	c.filecoin.removalFees++
	hash := common.BigToHash(new(big.Int).SetUint64(c.filecoin.nextRemoval))
	c.filecoin.nextRemoval++
	c.filecoin.epoch++
	c.filecoin.removalReceipts[hash] = &ethtypes.Receipt{
		TxHash: hash, Status: ethtypes.ReceiptStatusSuccessful, BlockNumber: big.NewInt(c.filecoin.epoch),
		BlockHash: common.BigToHash(big.NewInt(c.filecoin.epoch)),
	}
	return &sdktypes.WriteResult{Hash: hash}, nil
}

func (m *MemoryFilecoin) DeletionStates(ctx context.Context, dataSetID sdktypes.BigInt, pieceIDs []sdktypes.BigInt) (synapse.CleanupPiecesState, error) {
	if err := ctx.Err(); err != nil {
		return synapse.CleanupPiecesState{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	dataSet := m.dataSets[dataSetID.String()]
	if dataSet != nil && dataSet.removalsObserved && !dataSet.cleanup {
		for id := range dataSet.removals {
			pieceCID := dataSet.pieces[id]
			delete(dataSet.pieces, id)
			stillRegistered := false
			for _, other := range dataSet.pieces {
				if other.Equals(pieceCID) {
					stillRegistered = true
					break
				}
			}
			if !stillRegistered && m.pieces[pieceCID.String()] != nil {
				delete(m.pieces[pieceCID.String()].committedDataSets, dataSetID.String())
			}
		}
		clear(dataSet.removals)
		dataSet.removalsObserved = false
		m.epoch++
	}
	state := synapse.CleanupPiecesState{Pieces: make(map[string]synapse.CleanupPieceStatus, len(pieceIDs)), BlockNumber: uint64(m.epoch), VerifierVersion: "3.6.0"}
	if dataSet != nil {
		state.QueueLength = len(dataSet.removals)
		dataSet.removalsObserved = len(dataSet.removals) != 0
	}
	for _, id := range pieceIDs {
		status := synapse.CleanupPieceRemoved
		if dataSet != nil {
			if _, found := dataSet.pieces[id.String()]; found {
				status = synapse.CleanupPiecePresent
			}
			if _, queued := dataSet.removals[id.String()]; queued {
				status = synapse.CleanupPieceScheduled
			}
			if dataSet.cleanup {
				status = synapse.CleanupPieceDataSetCleanup
			}
		}
		state.Pieces[id.String()] = status
	}
	return state, nil
}

func (m *MemoryFilecoin) ProviderPiecesKnown(ctx context.Context, serviceURL string, dataSetID sdktypes.BigInt, pieceIDs []sdktypes.BigInt) (synapse.ProviderPiecesState, error) {
	if err := ctx.Err(); err != nil {
		return synapse.ProviderPiecesState{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := synapse.ProviderPiecesState{Errors: make(map[string]error)}
	dataSet := m.dataSets[dataSetID.String()]
	for _, id := range pieceIDs {
		if dataSet != nil && serviceURL == fmt.Sprintf("https://provider-%s.system.invalid", dataSet.provider) {
			if _, found := dataSet.pieces[id.String()]; found {
				result.Known = append(result.Known, id)
				continue
			}
		}
		result.Unknown = append(result.Unknown, id)
	}
	return result, nil
}

func (m *MemoryFilecoin) Preflight(ctx context.Context, dataSetID sdktypes.BigInt) (synapse.RemovalPreflight, error) {
	if err := ctx.Err(); err != nil {
		return synapse.RemovalPreflight{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return synapse.RemovalPreflight{
		DataSetMissing: m.dataSets[dataSetID.String()] == nil,
		EndEpoch:       m.terminated[dataSetID.String()], ReserveTopUp: new(big.Int),
	}, nil
}

func (m *MemoryFilecoin) ProvingConfig(ctx context.Context) (synapse.RemovalProvingConfig, error) {
	return synapse.RemovalProvingConfig{MaxProvingPeriod: 240, ChallengeWindow: 20}, ctx.Err()
}

func (c *memoryDataSetTarget) PieceStatus(ctx context.Context, pieceCID cid.Cid) (*storage.PieceStatus, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dataSetID := c.DataSetID()
	if dataSetID == nil {
		return nil, fmt.Errorf("%w: status requires a dataset", errInvalidFilecoinSequence)
	}
	c.filecoin.mu.RLock()
	defer c.filecoin.mu.RUnlock()
	dataSet := c.filecoin.dataSets[dataSetID.String()]
	if dataSet == nil {
		return nil, fmt.Errorf("memory filecoin: unknown dataset %s", dataSetID.String())
	}
	var pieceID sdktypes.BigInt
	ok := false
	for id, storedCID := range dataSet.pieces {
		if storedCID.Equals(pieceCID) {
			pieceID, _ = sdktypes.ParseBigInt(id)
			ok = true
			break
		}
	}
	if !ok {
		return nil, fmt.Errorf("memory filecoin: unknown CID %s", pieceCID)
	}
	return &storage.PieceStatus{Exists: true, PieceID: pieceID.Copy(), RetrievalURL: c.PieceURL(pieceCID)}, nil
}

// ContextIdentity reports what this fake signs for, matching the identity its
// provider contexts carry.
func (m *MemoryFilecoin) ContextIdentity() storage.ContextIdentity {
	return storage.ContextIdentity{
		Payer:        testutil.ObjectCrypt().Owner(),
		ChainID:      314159,
		RecordKeeper: common.HexToAddress("0x00000000000000000000000000000000000000b2"),
	}
}

// SetTerminationMismatch makes one chain record disagree with its binding.
// An empty ID restores normal checks.
func (m *MemoryFilecoin) SetTerminationMismatch(dataSetID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.terminationMismatch = dataSetID
}

func (m *MemoryFilecoin) VerifyTerminationTarget(ctx context.Context, target synapse.TerminationTarget) (*synapse.TerminationResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls.TerminationChecks++
	id := target.DataSetID.String()
	dataSet := m.dataSets[id]
	if id == m.terminationMismatch || dataSet == nil || !dataSet.provider.Equal(target.ProviderID) || !dataSet.clientID.Equal(target.ClientDataSetID) {
		return nil, synapse.ErrTerminationTargetMismatch
	}
	if epoch, ok := m.terminated[id]; ok {
		return &synapse.TerminationResult{EndEpoch: &epoch}, nil
	}
	return nil, nil
}

func (m *MemoryFilecoin) ObserveTermination(ctx context.Context, target synapse.TerminationTarget, known synapse.TerminationResult) (*synapse.TerminationResult, bool, error) {
	if ended, err := m.VerifyTerminationTarget(ctx, target); err != nil || ended != nil {
		return ended, false, err
	}
	if known.TxHash != "" || known.ConfirmedTxHash != "" {
		return &known, true, nil
	}
	return nil, false, synapse.ErrTerminationRequestAbsent
}

func (m *MemoryFilecoin) TerminateService(ctx context.Context, target synapse.TerminationTarget, hooks synapse.TerminationHooks) (*synapse.TerminationResult, error) {
	return m.terminate(ctx, target, hooks, false)
}

func (m *MemoryFilecoin) TerminateServiceDirect(ctx context.Context, target synapse.TerminationTarget, hooks synapse.TerminationHooks) (*synapse.TerminationResult, error) {
	return m.terminate(ctx, target, hooks, true)
}

func (m *MemoryFilecoin) terminate(ctx context.Context, target synapse.TerminationTarget, hooks synapse.TerminationHooks, direct bool) (*synapse.TerminationResult, error) {
	if ended, err := m.VerifyTerminationTarget(ctx, target); err != nil {
		return nil, errors.Join(synapse.ErrTerminationNotSent, err)
	} else if ended != nil {
		return ended, nil
	}
	if direct && hooks.BeforeDirect != nil {
		if err := hooks.BeforeDirect(); err != nil {
			return nil, errors.Join(synapse.ErrTerminationNotSent, err)
		}
	}
	m.mu.Lock()
	if direct {
		m.calls.DirectTerminations++
	} else {
		m.calls.RelayTerminations++
	}
	key := target.DataSetID.String()
	endEpoch, ok := m.terminated[key]
	if !ok {
		endEpoch = m.epoch + m.terminationDelay
		m.terminated[key] = endEpoch
	}
	m.mu.Unlock()
	result := &synapse.TerminationResult{TxHash: common.BigToHash(target.DataSetID.Big()).Hex()}
	if hooks.OnSubmitted != nil {
		if err := hooks.OnSubmitted(result.TxHash); err != nil {
			return result, err
		}
	}
	result.EndEpoch = &endEpoch
	result.ConfirmedTxHash = result.TxHash
	return result, nil
}

// SetTerminationDelay controls how many epochs pass between termination and the
// end of term, so a test can decide whether retirement has to wait.
func (m *MemoryFilecoin) SetTerminationDelay(epochs int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.terminationDelay = epochs
}

func (m *MemoryFilecoin) CurrentEpoch(context.Context) (int64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.epoch, nil
}

// AdvanceEpoch moves the observed chain head forward.
func (m *MemoryFilecoin) AdvanceEpoch(delta int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.epoch += delta
}

// TerminationEpoch reports the recorded end of term, or false when the service
// was never terminated.
func (m *MemoryFilecoin) TerminationEpoch(dataSetID string) (int64, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	epoch, ok := m.terminated[dataSetID]
	return epoch, ok
}

func (m *MemoryFilecoin) GetWalletInfo(context.Context) (*synapse.WalletInfo, error) {
	nonce := uint64(1)
	return &synapse.WalletInfo{
		Address: "0x0000000000000000000000000000000000000001", Network: "calibration", ChainID: 314159,
		Nonce: &nonce, CurrentEpoch: big.NewInt(1), EpochDurationSeconds: 30,
		PaymentsAddress: "0x0000000000000000000000000000000000000002",
		USDFCAddress:    "0x0000000000000000000000000000000000000003",
		USDFCDecimals:   18, FILGasBalance: big.NewInt(1_000_000_000_000_000_000),
		USDFCWalletBalance: big.NewInt(1_000_000_000_000_000_000),
		PaymentAccount: &synapse.PaymentAccountInfo{
			Funds: big.NewInt(1_000_000_000_000_000_000), AvailableFunds: big.NewInt(1_000_000_000_000_000_000),
			LockupCurrent: new(big.Int), LockupRate: new(big.Int), NoActiveSpend: true,
			LockupRatePerDay: new(big.Int), LockupRatePerMonth: new(big.Int),
		},
		Errors: map[string]string{},
	}, nil
}

func (m *MemoryFilecoin) FundUSDFC(context.Context, *big.Int) (synapse.WalletSubmission, error) {
	return synapse.WalletSubmission{TxHash: common.HexToHash("0x1").Hex()}, nil
}

func (m *MemoryFilecoin) WithdrawUSDFC(context.Context, *big.Int) (synapse.WalletSubmission, error) {
	return synapse.WalletSubmission{TxHash: common.HexToHash("0x2").Hex()}, nil
}

func (m *MemoryFilecoin) ApproveFWSS(context.Context) (synapse.WalletSubmission, error) {
	return synapse.WalletSubmission{TxHash: common.HexToHash("0x3").Hex()}, nil
}

func (m *MemoryFilecoin) RebroadcastSignedTransaction(context.Context, model.WalletOperationType, *big.Int, synapse.WalletSubmission, time.Duration) error {
	return synapse.ErrWalletReplaySkipped
}

func (m *MemoryFilecoin) TransactionReceipt(ctx context.Context, hash common.Hash) (*ethtypes.Receipt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if receipt := m.removalReceipts[hash]; receipt != nil {
		copy := *receipt
		copy.BlockNumber = new(big.Int).Set(receipt.BlockNumber)
		return &copy, nil
	}
	return nil, ethereum.NotFound
}

func (m *MemoryFilecoin) CheckRuntime(context.Context) synapse.ReadinessResult {
	return readyReadiness(synapse.ReadinessModeRuntime)
}

func (m *MemoryFilecoin) CheckDraft(context.Context, synapse.ReadinessConfig) synapse.ReadinessResult {
	return readyReadiness(synapse.ReadinessModeDraft)
}

func readyReadiness(mode synapse.ReadinessMode) synapse.ReadinessResult {
	return synapse.ReadinessResult{
		Status: synapse.ReadinessStatusReady, Mode: mode, CheckedAt: time.Now().UTC(),
		Checks: []synapse.ReadinessCheck{
			{ID: "sdk_client", Status: synapse.ReadinessStatusReady, Message: "Filecoin client is ready."},
			{ID: "storage_cost", Status: synapse.ReadinessStatusReady, Message: "Storage costs are available."},
			{ID: "payment_funding", Status: synapse.ReadinessStatusReady, Message: "Payment funding is sufficient."},
			{ID: "fwss_approval", Status: synapse.ReadinessStatusReady, Message: "FWSS approval is sufficient."},
		},
	}
}

// CheckProviders reports all three deterministic providers as available.
func (m *MemoryFilecoin) CheckProviders(ctx context.Context, checkedAt time.Time, _ []observability.LocalDataSet) ([]observability.ProviderState, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	states := make([]observability.ProviderState, 0, len(m.providers))
	for _, providerID := range m.providers {
		active, hasPDP := true, true
		serviceURL, health := fmt.Sprintf("https://provider-%s.system.invalid", providerID.String()), "ok"
		states = append(states, observability.ProviderState{
			ProviderID: appTypes.OnChainIDFromSDK(providerID), Status: observability.StatusAvailable,
			ReasonCodes: []observability.ReasonCode{}, Active: &active, HasPDP: &hasPDP,
			ServiceURL: &serviceURL, HealthStatus: &health, LastCheckedAt: checkedAt, Evidence: map[string]any{},
			Profile: &observability.ProviderProfile{
				ProviderID: appTypes.OnChainIDFromSDK(providerID), Name: "System provider " + providerID.String(),
				Active: true, ServiceURL: serviceURL, RegistrySnapshot: json.RawMessage(`{"version":1,"pdp_offering":null}`),
			},
		})
	}
	return states, nil
}

// CheckDataSets derives available observations from the runtime's local inventory.
func (m *MemoryFilecoin) CheckDataSets(ctx context.Context, checkedAt time.Time, local []observability.LocalDataSet) ([]observability.DataSetState, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	states := make([]observability.DataSetState, 0, len(local))
	for _, dataSet := range local {
		if dataSet.DataSetID == nil {
			states = append(states, observability.DataSetState{
				LocalDataSetID: dataSet.ID, BucketID: dataSet.BucketID, BucketName: dataSet.BucketName,
				CopyIndex: dataSet.CopyIndex, ProviderID: dataSet.ProviderID, LocalStatus: dataSet.Status,
				Status: observability.StatusUnknown, ReasonCodes: []observability.ReasonCode{observability.ReasonChainDataSetMissing},
				LastCheckedAt: checkedAt, Evidence: map[string]any{},
			})
			continue
		}
		m.mu.RLock()
		chainDataSet := m.dataSets[dataSet.DataSetID.String()]
		consistent := chainDataSet != nil && chainDataSet.provider.Equal(dataSet.ProviderID.SDK())
		pieceCount := int64(0)
		if chainDataSet != nil {
			pieceCount = int64(len(chainDataSet.pieces))
		}
		m.mu.RUnlock()
		if !consistent {
			return nil, fmt.Errorf("memory filecoin: local dataset %d is inconsistent with chain state", dataSet.ID)
		}
		states = append(states, observability.DataSetState{
			LocalDataSetID: dataSet.ID, BucketID: dataSet.BucketID, BucketName: dataSet.BucketName,
			CopyIndex: dataSet.CopyIndex, ProviderID: dataSet.ProviderID, ChainDataSetID: dataSet.DataSetID,
			ClientDataSetID: dataSet.ClientDataSetID, LocalStatus: dataSet.Status, Status: observability.StatusAvailable,
			ReasonCodes: []observability.ReasonCode{}, ActivePieceCount: &pieceCount, LastCheckedAt: checkedAt,
			Evidence: map[string]any{},
		})
	}
	return states, nil
}

var (
	_ synapse.StorageClient        = (*MemoryFilecoin)(nil)
	_ synapse.WalletQuerier        = (*MemoryFilecoin)(nil)
	_ synapse.WalletOperator       = (*MemoryFilecoin)(nil)
	_ observability.RefreshChecker = (*MemoryFilecoin)(nil)
	_ synapse.ProviderTarget       = (*memoryProviderTarget)(nil)
	_ synapse.DataSetTarget        = (*memoryDataSetTarget)(nil)
	_ synapse.CleanupContext       = (*memoryDataSetTarget)(nil)
	_ synapse.RemovalChainReader   = (*MemoryFilecoin)(nil)
)

func (m *MemoryFilecoin) PDPVerifierAddress() common.Address {
	return common.HexToAddress("0x00000000000000000000000000000000000000c3")
}

func (m *MemoryFilecoin) WalletIdentity() walletoperation.ExecutionIdentity {
	return walletoperation.NewExecutionIdentity(m.ContextIdentity(), common.HexToAddress("0x00000000000000000000000000000000000000d4"), memoryUSDFCAddress)
}

func (c *memoryDataSetTarget) ContextIdentity() storage.ContextIdentity {
	return c.filecoin.ContextIdentity()
}
