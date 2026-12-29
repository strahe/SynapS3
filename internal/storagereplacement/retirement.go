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
	return e.RelayPending || e.CheckingRelay || e.Admitted() || e.HasTransaction()
}

func (e RetirementEvidence) UnresolvedRelay() bool {
	return e.RelayOnly && e.Pending() && !e.HasTransaction() && e.TerminationEpoch == nil
}

// Only a manual retry following the specific failed transaction or an
// exhausted relay observation can authorize another paid attempt.
func (e RetirementEvidence) AuthorizeRetry(reason string) (failed, relay bool) {
	if e.TerminationEpoch != nil {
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
	if len(task.Checkpoint) > 0 && json.Unmarshal(task.Checkpoint, &e) != nil {
		return ""
	}
	failed, relay := e.AuthorizeRetry(*task.FailureReason)
	switch {
	case relay || (failed && e.Direct && e.RelayPending):
		return "Retry may use your wallet to end the service. If the provider also submits its request, one transaction may fail and still cost a fee."
	case failed || (!e.Pending() && e.TerminationEpoch == nil && e.EvidenceVersion == RetirementEvidenceVersion):
		return "Retry may use your wallet to end the service. You pay the transaction fee and storage charges until the service ends."
	default:
		return ""
	}
}
