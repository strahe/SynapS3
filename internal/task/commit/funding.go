package commit

import (
	"context"
	"errors"
	"slices"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagecommit"
	"github.com/strahe/synaps3/internal/storagepipeline"
	"github.com/strahe/synaps3/internal/synapse"
	taskengine "github.com/strahe/synaps3/internal/worker"
	"github.com/strahe/synapse-go/storage"
)

type fundedBatch struct {
	target  synapse.DataSetTarget
	members []repository.CommitRequestMember
}

func (b *fundedBatch) matches(target synapse.DataSetTarget, members []repository.CommitRequestMember) bool {
	if b == nil || b.target.ContextIdentity() != target.ContextIdentity() || b.target.CDNEnabled() != target.CDNEnabled() {
		return false
	}
	before, bound := b.target.DataSetRef()
	after, ok := target.DataSetRef()
	return bound && ok && before.Equal(after) && slices.EqualFunc(b.members, members, func(a, b repository.CommitRequestMember) bool {
		return a.ID == b.ID && a.ContentID == b.ContentID && a.PieceCID == b.PieceCID && a.ContentSize == b.ContentSize
	})
}

func (h *Handler) checkCommitFunding(ctx context.Context, run commitRun, target synapse.DataSetTarget, members []repository.CommitRequestMember) (taskengine.Result, bool) {
	sizes := make([]uint64, len(members))
	for i, member := range members {
		sizes[i] = uint64(member.ContentSize)
	}
	costs, err := h.deps.Storage.PrepareBatch(ctx, sizes, target)
	switch {
	case storagepipeline.IsExecutionIdentityError(err):
		return taskengine.Fail(err, storagepipeline.ExecutionIdentityFailure(err), nil), false
	case errors.Is(err, storage.ErrDataSetCorrelationConflict):
		return taskengine.Fail(err, "dataset_correlation_conflict", nil), false
	case storagecommit.DataSetRefusesWrites(err):
		return h.abandonCommit(run, err), false
	case err != nil:
		return taskengine.RetryInMode(err, "storage_funding_failed", model.TaskResumeModeExecute, nil), false
	case costs == nil:
		return taskengine.RetryInMode(errors.New("batch cost estimate is missing"), "storage_funding_failed", model.TaskResumeModeExecute, nil), false
	case !costs.Ready:
		return taskengine.WaitForObservation(model.TaskResumeModeExecute, "funding", storagepipeline.UploadFundingWaitMessage(costs), nil), false
	default:
		return taskengine.Result{}, true
	}
}
