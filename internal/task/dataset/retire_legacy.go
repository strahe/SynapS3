package dataset

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagepipeline"
	"github.com/strahe/synaps3/internal/storagereplacement"
)

func (c *retirementCheckpoint) legacyWalletRelease() bool {
	if c.EvidenceVersion != 0 || !c.Unsent || c.RelayOnly || c.AttemptedAt.IsZero() || c.HasTransaction() || c.TerminationEpoch != nil {
		return false
	}
	// A wallet can take over a pending relay in place or start a separate
	// attempt after a confirmed revert. Repeated preparations reuse the number.
	return (c.AttemptNo == 1 && c.RetryUnresolvedRelay && c.Sends >= 2) || (c.AttemptNo > 1 && c.Sends > 0)
}

func (c *retirementCheckpoint) verifyLegacyHistory(ctx context.Context, repos *repository.Repositories, input storagereplacement.RetireInput, role storagereplacement.TerminationRole, taskID int64, released bool) (bool, error) {
	attempts, err := repos.Replacements.ListTerminationAttempts(ctx, []int64{input.ReplacementID})
	if err != nil {
		return false, err
	}
	attempts = slices.DeleteFunc(attempts, func(a storagereplacement.TerminationAttempt) bool { return a.Role != role })
	if len(attempts) == 0 || int64(len(attempts)) != c.AttemptNo {
		return false, nil
	}
	last := attempts[len(attempts)-1]
	if c.LegacyObservation() {
		return last.AttemptNo == 1 && last.TaskID == nil && last.AttemptedAt == nil && last.UnsentAt == nil &&
			(last.HasHash(c.TxHash) || last.HasHash(c.ConfirmedTxHash)), nil
	}
	if last.AttemptNo != c.AttemptNo || last.TaskID == nil || *last.TaskID > taskID || (last.UnsentAt != nil) != released ||
		last.AttemptedAt == nil || !last.AttemptedAt.Equal(c.AttemptedAt.Truncate(time.Microsecond)) {
		return false, nil
	}
	if released && (last.TxHash != nil || last.ConfirmedTxHash != nil || last.ReceiptStatus != nil) {
		return false, nil
	}
	prior := attempts[:len(attempts)-1]
	for i, a := range prior {
		if a.AttemptNo != int64(i+1) || a.UnsentAt != nil || a.ConfirmedTxHash == nil || a.ReceiptStatus == nil || *a.ReceiptStatus != 0 {
			return false, nil
		}
	}
	// A transaction observed before local admission has no sending task.
	if len(prior) > 0 && prior[0].TaskID == nil && prior[0].AttemptedAt == nil {
		prior = prior[1:]
	}
	if c.Sends <= len(prior) {
		return false, nil
	}
	if len(prior) == 0 && *last.TaskID == taskID {
		return true, nil
	}

	// The history cursor verifies membership of the latest admission. A
	// successor may have obtained the receipt on behalf of an earlier owner.
	cursor := *last.TaskID
	matched := false
	for {
		page, err := repos.Tasks.ListHistory(ctx, taskID, cursor, 100)
		if errors.Is(err, repository.ErrInvalidInput) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		for i := range page.Tasks {
			if len(prior) == 0 {
				return true, nil
			}
			task := &page.Tasks[i]
			a := prior[len(prior)-1]
			if a.TaskID == nil || a.AttemptedAt == nil || task.ID < *a.TaskID {
				return false, nil
			}
			matched = matched || c.matchesLegacyRevert(task, input, a)
			if task.ID == *a.TaskID {
				if !matched {
					return false, nil
				}
				prior = prior[:len(prior)-1]
				matched = false
			}
		}
		if page.NextBeforeID == 0 || len(prior) == 0 {
			return len(prior) == 0, nil
		}
		cursor = page.NextBeforeID
	}
}

func (c *retirementCheckpoint) matchesLegacyRevert(task *model.Task, input storagereplacement.RetireInput, a storagereplacement.TerminationAttempt) bool {
	old, err := storagereplacement.ParseRetireInput(task)
	if err != nil || task.Type != model.TaskTypeStorageDataSetRetire || old.ReplacementID != input.ReplacementID ||
		old.DataSetID != input.DataSetID || old.Generation != input.Generation {
		return false
	}
	var p retirementCheckpoint
	if json.Unmarshal(task.Checkpoint, &p) != nil || p.EvidenceVersion != 0 || p.AttemptNo != a.AttemptNo ||
		!p.AttemptedAt.Truncate(time.Microsecond).Equal(*a.AttemptedAt) || p.Sends <= 0 || p.Sends >= c.Sends ||
		p.ReceiptStatus == nil || *p.ReceiptStatus != 0 || p.ConfirmedTxHash != *a.ConfirmedTxHash ||
		(a.TxHash != nil && p.TxHash != *a.TxHash) || (a.TxHash == nil && p.TxHash != "") {
		return false
	}
	identity := storagepipeline.ExecutionIdentity{Identity: p.Identity, PDPVerifier: p.PDPVerifier}
	if identity.Match(storagepipeline.ExecutionIdentity{Identity: c.Identity, PDPVerifier: c.PDPVerifier}) != nil {
		return false
	}
	// On the first attempt an automatic wallet fallback can coexist with a
	// provider receipt. Only an explicit takeover observes the wallet alone.
	return !p.AmbiguousWallet()
}
