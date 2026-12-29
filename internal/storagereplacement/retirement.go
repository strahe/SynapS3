package storagereplacement

import (
	"encoding/json"
	"time"

	"github.com/strahe/synaps3/internal/model"
)

const RetirementEvidenceVersion = 1

// RetirementEvidence is shared by retirement recovery and the retry preview.
// RelayPending includes a queue observed before any local request. Unsent
// describes only the latest local admission.
type RetirementEvidence struct {
	EvidenceVersion           int       `json:"evidence_version,omitempty"`
	AttemptedAt               time.Time `json:"attempted_at,omitzero"`
	TerminationEpoch          *int64    `json:"termination_epoch,omitempty"`
	TxHash                    string    `json:"transaction_hash,omitempty"`
	ConfirmedTxHash           string    `json:"confirmed_tx_hash,omitempty"`
	AttemptNo                 int64     `json:"attempt_no,omitempty"`
	ReceiptStatus             *uint64   `json:"receipt_status,omitempty"`
	Sends                     int       `json:"sends,omitempty"`
	Unsent                    bool      `json:"unsent,omitempty"`
	Direct                    bool      `json:"direct,omitempty"`
	RelayOnly                 bool      `json:"relay_only,omitempty"`
	RelayPending              bool      `json:"relay_pending,omitempty"`
	OtherRelayPending         bool      `json:"other_relay_pending,omitempty"`
	WalletOutcomeUnknown      bool      `json:"wallet_outcome_unknown,omitempty"`
	CheckingRelay             bool      `json:"checking_relay,omitempty"`
	RelayObservationExhausted bool      `json:"relay_observation_exhausted,omitempty"`
	RetryFailedTransaction    bool      `json:"retry_failed_transaction,omitempty"`
	RetryUnresolvedRelay      bool      `json:"retry_unresolved_relay,omitempty"`
}

func (e RetirementEvidence) HasTransaction() bool {
	return e.TxHash != "" || e.ConfirmedTxHash != "" || e.ReceiptStatus != nil
}

func (e RetirementEvidence) Admitted() bool {
	return !e.Unsent && (e.AttemptNo != 0 || e.Sends > 0 || !e.AttemptedAt.IsZero())
}

func (e RetirementEvidence) Pending() bool {
	return e.WalletOutcomeUnknown || e.RelayPending || e.CheckingRelay || e.Admitted() || e.HasTransaction()
}

func (e RetirementEvidence) UnresolvedRelay() bool {
	return !e.WalletOutcomeUnknown && e.RelayOnly && e.Pending() && !e.HasTransaction() && e.TerminationEpoch == nil
}

// A receipt settles one transaction, not other submissions of the same relay.
func (e RetirementEvidence) NeedsRelayRecheck() bool {
	return e.OtherRelayPending || (e.Direct && e.RelayPending)
}

// Recovery must also verify that the ledger attributes no local submission.
func (e RetirementEvidence) LegacyObservation() bool {
	return e.EvidenceVersion == 0 && e.AttemptNo <= 1 && e.Sends == 0 && e.AttemptedAt.IsZero() &&
		!e.Unsent && !e.RetryUnresolvedRelay && e.HasTransaction()
}

// An automatic fallback and the provider can share the first unversioned
// admission. A provider receipt cannot rule out a separate wallet broadcast.
func (e RetirementEvidence) AmbiguousWallet() bool {
	return e.WalletOutcomeUnknown || (e.EvidenceVersion == 0 && e.AttemptNo <= 1 &&
		!e.RelayOnly && !e.RetryUnresolvedRelay && !e.LegacyObservation() && (e.Admitted() || e.HasTransaction()))
}

// An unversioned checkpoint cannot rule out a relay. An unknown wallet send
// must be reconciled independently of any transaction the provider reports.
func (e *RetirementEvidence) RestoreLegacyHistory() {
	e.WalletOutcomeUnknown = e.AmbiguousWallet()
	// A wallet takeover shares the relay's attempt number but counts as
	// another send. Any further sends may be earlier provider requests.
	minimumSends := max(e.AttemptNo, 1)
	if e.AttemptNo == 1 && e.RetryUnresolvedRelay && !e.RelayOnly {
		minimumSends++
	}
	e.OtherRelayPending = int64(e.Sends) > minimumSends
	if e.LegacyObservation() && !e.WalletOutcomeUnknown {
		e.RelayOnly = true
	}
	e.EvidenceVersion = RetirementEvidenceVersion
	e.RelayPending = true
	if e.AttemptNo == 0 && e.Sends == 0 && e.AttemptedAt.IsZero() && !e.HasTransaction() && !e.Unsent {
		e.RelayOnly = true
	}
	e.Direct = !e.RelayOnly
	e.RetryUnresolvedRelay = false
	if e.WalletOutcomeUnknown {
		e.RetryFailedTransaction = false
	}
}

// Only a manual retry following the specific failed transaction or an
// exhausted relay observation can authorize another paid attempt.
func (e RetirementEvidence) AuthorizeRetry(reason string) (failed, relay bool) {
	if e.TerminationEpoch != nil || e.AmbiguousWallet() {
		return false, false
	}
	return reason == "termination_confirmation_failed" && e.ReceiptStatus != nil && *e.ReceiptStatus == 0 && e.ConfirmedTxHash != "",
		reason == "attempts_exhausted" && e.EvidenceVersion == RetirementEvidenceVersion && e.RelayObservationExhausted && e.UnresolvedRelay()
}

func RetirementRetryWarning(task *model.Task) string {
	if task == nil || task.Type != model.TaskTypeStorageDataSetRetire || task.Status != model.TaskStatusFailed || task.FailureReason == nil {
		return ""
	}
	var e RetirementEvidence
	if len(task.Checkpoint) == 0 {
		input, err := ParseRetireInput(task)
		if err != nil || !input.CheckpointBeforeObservation {
			return ""
		}
		e.EvidenceVersion = RetirementEvidenceVersion
	} else {
		if json.Unmarshal(task.Checkpoint, &e) != nil {
			return ""
		}
		if e.EvidenceVersion == 0 {
			e.RestoreLegacyHistory()
		}
	}
	failed, relay := e.AuthorizeRetry(*task.FailureReason)
	switch {
	case relay || (failed && e.NeedsRelayRecheck()):
		return "Retry may send a transaction from your wallet. You pay the transaction fee. If the provider also submits its request, one transaction may fail and still cost a fee."
	case failed || (!e.Pending() && e.TerminationEpoch == nil && e.EvidenceVersion == RetirementEvidenceVersion):
		return "Retry may use your wallet to end the service. You pay the transaction fee and storage charges until the service ends."
	default:
		return ""
	}
}
