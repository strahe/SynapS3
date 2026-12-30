package storagecommit

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/ipfs/go-cid"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
	"github.com/strahe/synapse-go/warmstorage"
)

const (
	DefaultRequestTimeout = 15 * time.Second
	DefaultAttentionAfter = 15 * time.Minute
)

// Commit is one request as the advancer acts on it.
type Commit struct {
	Request Request
	// Pieces are the request's piece CIDs in position order.
	Pieces []cid.Cid
	Target synapse.DataSetTarget
}

func (c Commit) extraData() ([]byte, error) {
	if c.Request.ExtraDataHex == nil || *c.Request.ExtraDataHex == "" {
		return nil, errors.New("storage commit request is not signed")
	}
	extraData, err := hex.DecodeString(*c.Request.ExtraDataHex)
	if err != nil {
		return nil, fmt.Errorf("decoding storage commit request: %w", err)
	}
	return extraData, nil
}

func (c Commit) pieceInputs() []storage.PieceInput {
	inputs := make([]storage.PieceInput, len(c.Pieces))
	for i, pieceCID := range c.Pieces {
		inputs[i] = storage.PieceInput{PieceCID: pieceCID}
	}
	return inputs
}

// Advancer decides what a request needs next from the provider's answers and
// the chain. It writes nothing: the caller records every outcome under its
// task fence.
type Advancer struct {
	// Nonces reads the chain record that proves where a request's pieces landed.
	Nonces         synapse.CommitNonceReader
	RequestTimeout time.Duration
	AttentionAfter time.Duration
	Now            func() time.Time
}

// ProofOutcome is what the chain says about a request's nonce.
type ProofOutcome uint8

const (
	// ProofUnused means no record is visible for this nonce.
	ProofUnused ProofOutcome = iota
	// ProofLanded means the request was assigned consecutive IDs in its data set.
	ProofLanded
	// ProofConflict means the authorization is unreadable, the target is
	// unbound, or the nonce record conflicts with the request.
	ProofConflict
)

type Proof struct {
	Outcome      ProofOutcome
	FirstPieceID sdktypes.BigInt
}

// Prove resolves the assignment for the original signed batch. Every resend
// uses the same nonce and the same ordered list of pieces.
func (a *Advancer) Prove(ctx context.Context, c Commit) (Proof, error) {
	if a.Nonces == nil {
		return Proof{}, errors.New("storage confirmation chain reader is unavailable")
	}
	extraData, err := c.extraData()
	if err != nil {
		return Proof{Outcome: ProofConflict}, nil
	}
	nonce, err := ExtraDataNonce(extraData)
	if err != nil {
		return Proof{Outcome: ProofConflict}, nil
	}
	if len(c.Pieces) == 0 || len(c.Pieces) != c.Request.PieceCount {
		return Proof{}, errors.New("storage commit batch is incomplete")
	}
	ref, bound := c.Target.DataSetRef()
	if !bound {
		return Proof{Outcome: ProofConflict}, nil
	}
	nonceCtx, cancel := context.WithTimeout(ctx, a.requestTimeout())
	defer cancel()
	added, err := a.Nonces.FindAddedPiecesByNonce(nonceCtx, c.Target.ContextIdentity().Payer, nonce, len(c.Pieces))
	switch {
	case errors.Is(err, warmstorage.ErrNotFound):
		return Proof{Outcome: ProofUnused}, nil
	case errors.Is(err, warmstorage.ErrDataSetCorrelationConflict):
		return Proof{Outcome: ProofConflict}, nil
	case err != nil:
		return Proof{}, err
	case added == nil || len(added.PieceIDs) != len(c.Pieces) || !contiguous(added.PieceIDs):
		return Proof{}, errors.New("invalid piece IDs in storage commit record")
	case !added.DataSetID.Equal(ref.DataSetID()):
		return Proof{Outcome: ProofConflict}, nil
	}
	return Proof{Outcome: ProofLanded, FirstPieceID: added.PieceIDs[0]}, nil
}

// PrepareOutcome is what a ready request may do next.
type PrepareOutcome uint8

const (
	// PrepareSend means nothing of the request is on chain and its data set
	// accepts writes.
	PrepareSend PrepareOutcome = iota
	// PrepareConfirmed means an earlier send already landed.
	PrepareConfirmed
	// PrepareConflict means the request's nonce was consumed by other pieces.
	PrepareConflict
	// PrepareAbandon means the data set no longer accepts writes, so the request
	// can never land.
	PrepareAbandon
	// PrepareRetry means the preflight checks could not be completed.
	PrepareRetry
)

type Prepared struct {
	Outcome PrepareOutcome
	Proof   Proof
	Cause   error
}

// Prepare checks a ready request before it is sent. The nonce is read first:
// an earlier send may already be on chain, and FWSS rejects a reused nonce.
func (a *Advancer) Prepare(ctx context.Context, c Commit) Prepared {
	proof, err := a.Prove(ctx, c)
	if err != nil {
		return Prepared{Outcome: PrepareRetry, Cause: err}
	}
	switch proof.Outcome {
	case ProofLanded:
		return Prepared{Outcome: PrepareConfirmed, Proof: proof}
	case ProofConflict:
		return Prepared{Outcome: PrepareConflict}
	}
	// The SDK checks the data set again while submitting; checking first keeps
	// a data set that refuses writes, or a chain that cannot be read, from
	// leaving a send whose outcome has to be recovered.
	checkCtx, cancel := context.WithTimeout(ctx, a.requestTimeout())
	err = c.Target.CheckWritable(checkCtx)
	cancel()
	if err != nil {
		if DataSetRefusesWrites(err) {
			return Prepared{Outcome: PrepareAbandon, Cause: err}
		}
		return Prepared{Outcome: PrepareRetry, Cause: err}
	}
	return Prepared{Outcome: PrepareSend}
}

// SendKind classifies what one SubmitCommit call left behind.
type SendKind uint8

const (
	// SendAccepted means the provider returned a submission.
	SendAccepted SendKind = iota
	// SendRefused means the provider explicitly rejected this submission.
	SendRefused
	// SendNotSent means the SDK refused the data set before contacting the
	// provider.
	SendNotSent
	// SendUnknown means a transaction may exist.
	SendUnknown
)

type SendResult struct {
	Kind       SendKind
	Submission *storage.CommitSubmission
	Err        error
}

// Send submits the request's signed authorization once. onSubmitted runs when
// the SDK announces the provider's submission, whatever the call returns.
func (a *Advancer) Send(ctx context.Context, c Commit, onSubmitted func(storage.CommitSubmission)) SendResult {
	extraData, err := c.extraData()
	if err != nil {
		return SendResult{Kind: SendNotSent, Err: err}
	}
	observed := false
	submission, err := c.Target.SubmitCommit(ctx, storage.CommitRequest{
		Pieces:    c.pieceInputs(),
		ExtraData: extraData,
		OnSubmitted: func(submission storage.CommitSubmission) {
			observed = true
			if onSubmitted != nil {
				onSubmitted(submission)
			}
		},
	})
	if err == nil {
		if submission == nil {
			return SendResult{Kind: SendUnknown}
		}
		return SendResult{Kind: SendAccepted, Submission: submission}
	}
	if observed || context.Cause(ctx) != nil {
		return SendResult{Kind: SendUnknown, Submission: submission, Err: err}
	}
	if DataSetRefusesWrites(err) {
		return SendResult{Kind: SendNotSent, Err: err}
	}
	if synapse.ClassifyCommitRejection(err) != synapse.CommitNotRejected {
		return SendResult{Kind: SendRefused, Err: err}
	}
	return SendResult{Kind: SendUnknown, Err: err}
}

// ObserveKind is what a submitted request needs next.
type ObserveKind uint8

const (
	// ObservePending means the request needs another observation.
	ObservePending ObserveKind = iota
	// ObserveConfirmed means the chain proves the request.
	ObserveConfirmed
	// ObserveResendDue means nothing of the request is on chain and it can be
	// submitted under its original authorization.
	ObserveResendDue
	// ObserveStop means the request's nonce was consumed by other pieces.
	// Nothing more is sent until an operator recovers it.
	ObserveStop
	// ObserveAbandon means the data set no longer accepts writes and nothing of
	// the request is on chain.
	ObserveAbandon
)

type Observation struct {
	Kind         ObserveKind
	Confirmation *Confirmation
	// Attention, when set, is flagged on the request with this observation.
	Attention AttentionCode
	// DropEvidence clears the recorded transaction and status URL: the
	// provider's receipt for them did not describe this request.
	DropEvidence bool
	Cause        error
	Diagnostic   error
}

// Confirmation is the chain proof of a request with the submission evidence
// that accompanied it.
type Confirmation struct {
	// TxHash is the request's latest recorded submission, if any.
	TxHash string
	// ConfirmedTxHash is set only when the provider reported the
	// transaction that included the pieces. A request proven by its nonce alone
	// may have landed in a different send.
	ConfirmedTxHash string
	FirstPieceID    sdktypes.BigInt
}

// Observe resolves a submitted request. The provider's receipt is only a hint:
// a request is confirmed by its nonce record, and when the provider cannot
// answer, disagrees, or rejects it, the chain decides.
func (a *Advancer) Observe(ctx context.Context, c Commit) (observation Observation, observeErr error) {
	var providerErr error
	defer func() {
		if observation.Kind != ObserveConfirmed {
			observation.Diagnostic = errors.Join(providerErr, observation.Diagnostic)
		}
	}()
	if context.Cause(ctx) != nil {
		return Observation{Kind: ObservePending}, nil
	}
	req := c.Request
	if req.StatusURL == nil || *req.StatusURL == "" {
		return a.unobserved(ctx, c, false)
	}
	statusCtx, cancel := context.WithTimeout(ctx, a.requestTimeout())
	status, err := c.Target.GetCommitStatus(statusCtx, *req.StatusURL)
	cancel()
	if err != nil {
		providerErr = fmt.Errorf("could not query provider %s commit status for request %s: %w", c.Target.ProviderID(), req.RequestID, err)
		if context.Cause(ctx) != nil {
			return Observation{Kind: ObservePending}, nil
		}
		if errors.Is(err, storage.ErrInvalidArgument) || synapse.IsPDPStatusMismatch(err) {
			return a.unobserved(ctx, c, true)
		}
		code := AttentionConfirmationTimeout
		if errors.Is(err, storage.ErrDataSetUnavailable) || synapse.IsDataSetServiceEnded(err) {
			code = AttentionDataSetUnavailable
		}
		if req.AttentionAt != nil {
			// A provider that still cannot answer once the request needs
			// attention leaves no evidence at all: the chain decides, and an
			// unused nonce is sent again as if no reply had come back.
			return a.unobserved(ctx, c, false)
		}
		return a.byProof(ctx, c, func() (Observation, error) {
			return a.pending(req, code), nil
		})
	}
	if status == nil {
		return a.pending(req, AttentionConfirmationTimeout), nil
	}
	ref, bound := c.Target.DataSetRef()
	if !bound || status.DataSet == nil || !status.DataSet.Equal(ref) || status.Kind != storage.CommitKindAddPieces ||
		req.TxHash == nil || status.TransactionID != *req.TxHash {
		return a.unobserved(ctx, c, true)
	}
	switch status.State {
	case storage.CommitStatePending:
		// A provider still tracking its transaction is trusted until the request
		// is old enough to need attention; past that, the transaction it reports
		// may have been replaced by one the chain did include.
		if req.AttentionAt == nil && !a.attentionDue(req) {
			return Observation{Kind: ObservePending}, nil
		}
		return a.byProof(ctx, c, func() (Observation, error) {
			return a.pending(req, AttentionConfirmationTimeout), nil
		})
	case storage.CommitStateConfirmed:
		if len(status.PieceIDs) != len(c.Pieces) || !contiguous(status.PieceIDs) {
			return a.unobserved(ctx, c, true)
		}
		proof, err := a.Prove(ctx, c)
		if err != nil {
			return Observation{Kind: ObservePending, Cause: err}, nil
		}
		switch proof.Outcome {
		case ProofLanded:
			if !status.PieceIDs[0].Equal(proof.FirstPieceID) {
				return a.confirmedByNonce(c, proof), nil
			}
			confirmation := Confirmation{
				TxHash:          status.TransactionID,
				ConfirmedTxHash: status.ConfirmedTransactionID,
				FirstPieceID:    proof.FirstPieceID,
			}
			return Observation{Kind: ObserveConfirmed, Confirmation: &confirmation}, nil
		case ProofConflict:
			return Observation{Kind: ObserveStop, Attention: AttentionSubmissionMismatch}, nil
		default:
			// The provider saw the transaction before the chain view this node
			// reads; the nonce settles it once visible.
			return a.pending(req, AttentionConfirmationTimeout), nil
		}
	default:
		// A rejected transaction, or a state this version does not know, says
		// nothing about whether another send of the same request landed.
		return a.unobserved(ctx, c, true)
	}
}

// byProof settles a request on its nonce record. When the chain shows nothing,
// or cannot be read, fallback decides.
func (a *Advancer) byProof(ctx context.Context, c Commit, fallback func() (Observation, error)) (Observation, error) {
	proof, err := a.Prove(ctx, c)
	if err != nil {
		observation, fallbackErr := fallback()
		observation.Diagnostic = errors.Join(observation.Diagnostic, fmt.Errorf("could not prove commit on chain: %w", err))
		return observation, fallbackErr
	}
	switch proof.Outcome {
	case ProofLanded:
		return a.confirmedByNonce(c, proof), nil
	case ProofConflict:
		return Observation{Kind: ObserveStop, Attention: AttentionSubmissionMismatch}, nil
	default:
		return fallback()
	}
}

// unobserved resolves a request without provider evidence. The chain decides:
// a consumed nonce proves where the pieces landed, and an unused one lets the
// same request be sent again, which FWSS can accept at most once.
func (a *Advancer) unobserved(ctx context.Context, c Commit, dropEvidence bool) (Observation, error) {
	proof, err := a.Prove(ctx, c)
	if err != nil {
		return Observation{Kind: ObservePending, DropEvidence: dropEvidence, Cause: err}, nil
	}
	switch proof.Outcome {
	case ProofLanded:
		return a.confirmedByNonce(c, proof), nil
	case ProofConflict:
		return Observation{Kind: ObserveStop, Attention: AttentionSubmissionMismatch}, nil
	}
	checkCtx, cancel := context.WithTimeout(ctx, a.requestTimeout())
	writable := c.Target.CheckWritable(checkCtx)
	cancel()
	if DataSetRefusesWrites(writable) {
		return Observation{Kind: ObserveAbandon, Cause: writable}, nil
	}
	req := c.Request
	observation := Observation{Kind: ObserveResendDue, DropEvidence: dropEvidence}
	if writable != nil {
		observation.Diagnostic = fmt.Errorf("could not query data set writability: %w", writable)
	}
	// Like a provider still reporting pending, a request unregistered past the
	// attention threshold is flagged while recovery keeps sending it.
	if req.AttentionAt == nil && a.attentionDue(req) {
		observation.Attention = AttentionConfirmationTimeout
	}
	return observation, nil
}

// confirmedByNonce settles a request on the chain's nonce record. A recorded
// transaction stays the request's submission, but the transaction that actually
// included the pieces may be another one, so none is confirmed.
func (a *Advancer) confirmedByNonce(c Commit, proof Proof) Observation {
	confirmation := Confirmation{FirstPieceID: proof.FirstPieceID}
	if c.Request.TxHash != nil {
		confirmation.TxHash = *c.Request.TxHash
	}
	return Observation{Kind: ObserveConfirmed, Confirmation: &confirmation}
}

func (a *Advancer) pending(req Request, code AttentionCode) Observation {
	observation := Observation{Kind: ObservePending}
	if req.AttentionAt == nil && a.attentionDue(req) {
		observation.Attention = code
	}
	return observation
}

func (a *Advancer) attentionDue(req Request) bool {
	return req.SubmittedAt != nil && a.now().Sub(*req.SubmittedAt) >= a.attentionAfter()
}

func contiguous(ids []sdktypes.BigInt) bool {
	if len(ids) == 0 {
		return false
	}
	first := ids[0].Big()
	for i, id := range ids {
		if id.Big().Cmp(new(big.Int).Add(first, big.NewInt(int64(i)))) != 0 {
			return false
		}
	}
	return true
}

// DataSetRefusesWrites reports whether err means the data set will not accept
// a commit, because its storage service ended or its PDP payment did. Both are
// read from the chain before the provider is contacted.
func DataSetRefusesWrites(err error) bool {
	return errors.Is(err, storage.ErrDataSetUnavailable) ||
		synapse.IsDataSetServiceEnded(err) ||
		synapse.IsDataSetWriteBlocked(err)
}

func (a *Advancer) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now()
}

func (a *Advancer) requestTimeout() time.Duration {
	if a.RequestTimeout > 0 {
		return a.RequestTimeout
	}
	return DefaultRequestTimeout
}

func (a *Advancer) attentionAfter() time.Duration {
	if a.AttentionAfter > 0 {
		return a.AttentionAfter
	}
	return DefaultAttentionAfter
}
