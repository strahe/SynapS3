package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagepull"
	"github.com/uptrace/bun"
)

func (r *BunStorageContentRepo) GetLiveVersionForUpload(ctx context.Context, contentID int64) (*model.ObjectVersion, error) {
	upload, err := r.GetByID(ctx, contentID)
	if err != nil || upload == nil {
		return nil, err
	}
	return selectLiveObjectVersionForStorageContent(ctx, r.db, upload, nil)
}

func (r *BunStorageContentRepo) BindDataSetEnsureTask(ctx context.Context, dataSetID, taskID int64) error {
	return r.bindDataSetTask(ctx, dataSetID, dataSetEnsureFence, 0, taskID)
}

func (r *BunStorageContentRepo) AuthorizeDataSetEnsureTask(ctx context.Context, dataSetID, taskID int64) (*model.StorageDataSet, error) {
	return r.authorizeDataSetTask(ctx, dataSetID, dataSetEnsureFence, 0, taskID)
}

func (r *BunStorageContentRepo) CompleteDataSetEnsureTask(ctx context.Context, dataSetID, taskID int64) error {
	return r.completeDataSetTask(ctx, dataSetID, dataSetEnsureFence, 0, taskID)
}

var copyWorkStatuses = []model.StorageCopyStatus{
	model.StorageCopyStatusPending,
	model.StorageCopyStatusPieceReady,
	model.StorageCopyStatusCommitting,
}

// NextCopyWorkGeneration locks the copy through enqueue and binding so a
// ready notification cannot start work after loss settlement closes the copy.
func (r *BunStorageContentRepo) NextCopyWorkGeneration(ctx context.Context, copyID int64) (int64, error) {
	var generation int64
	err := r.db.NewSelect().
		Model((*model.StorageCopy)(nil)).
		ColumnExpr("work_generation + 1").
		Where("id = ? AND active_task_id IS NULL", copyID).
		Where("status IN (?)", bun.List(copyWorkStatuses)).
		For("NO KEY UPDATE").
		Scan(ctx, &generation)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrConflict
	}
	if err != nil {
		return 0, fmt.Errorf("reading copy work generation: %w", err)
	}
	return generation, nil
}

func (r *BunStorageContentRepo) BindCopyTask(ctx context.Context, copyID, generation, taskID int64) error {
	if copyID < 1 || generation < 1 || taskID < 1 {
		return ErrInvalidInput
	}
	return runMaybeTx(ctx, r.db, func(db bun.IDB) error {
		if err := validateCopyTaskBinding(ctx, db, copyID, generation, taskID); err != nil {
			return err
		}
		result, err := db.NewUpdate().
			Model((*model.StorageCopy)(nil)).
			Set("work_generation = ?", generation).
			Set("active_task_id = ?", taskID).
			Set("updated_at = ?", time.Now()).
			Where("id = ? AND work_generation = ? AND active_task_id IS NULL", copyID, generation-1).
			Where("status IN (?)", bun.List(copyWorkStatuses)).
			Exec(ctx)
		return requireTaskFenceRows(result, err, "binding storage copy task")
	})
}

func (r *BunStorageContentRepo) AuthorizeCopyTask(ctx context.Context, copyID, generation, taskID, claimGeneration int64) (*model.StorageCopy, error) {
	copyRow := new(model.StorageCopy)
	q := r.db.NewSelect().Model(copyRow)
	projectCommitRequest(q, "storage_copy")
	err := q.
		ColumnExpr("COALESCE(("+unstartedUploadBucketQuery+"), '') AS unstarted_upload_bucket", bun.Ident("storage_copy.content_id")).
		Join("JOIN tasks AS copy_task ON copy_task.id = storage_copy.active_task_id").
		Where("storage_copy.id = ? AND storage_copy.work_generation = ? AND storage_copy.active_task_id = ?", copyID, generation, taskID).
		Where("copy_task.status = ? AND copy_task.claim_generation = ? AND copy_task.lease_until > ?", model.TaskStatusRunning, claimGeneration, time.Now()).
		Where(`NOT EXISTS (SELECT 1 FROM storage_data_sets AS ended WHERE ended.id = storage_copy.storage_data_set_id AND ended.data_set_id IS NULL AND ` + dataSetCreationStoppedSQL("ended") + `)`).
		Scan(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrConflict
	}
	if err != nil {
		return nil, fmt.Errorf("authorizing storage copy task: %w", err)
	}
	return copyRow, nil
}

// ReservePullRequest records a provider-side copy request before it is sent.
// The attempt lives in its own ledger row, so a crash between writing it and
// sending it leaves a fully identified operation recovery can observe instead
// of nullable columns that may be half written.
func (r *BunStorageContentRepo) ReservePullRequest(ctx context.Context, input ReservePullRequestInput) error {
	return r.savePullRequest(ctx, input, false)
}

func (r *BunStorageContentRepo) RecordPullCompletion(ctx context.Context, input ReservePullRequestInput) error {
	return r.savePullRequest(ctx, input, true)
}

func (r *BunStorageContentRepo) savePullRequest(ctx context.Context, input ReservePullRequestInput, completed bool) error {
	if input.CopyID < 1 || input.Generation < 1 || input.TaskID < 1 ||
		input.AttemptID == "" || input.SourcePieceCID == "" ||
		input.SourceProviderID == nil || input.SourceDataSetID == nil || input.SourcePieceID == nil ||
		input.SourceRetrievalURL == "" || input.ExtraDataHex == "" {
		return ErrInvalidInput
	}
	return r.runMaybeTx(ctx, func(db bun.IDB) error {
		now := time.Now()
		var contentID int64
		if err := db.NewSelect().Model((*model.StorageCopy)(nil)).Column("content_id").Where("id = ?", input.CopyID).Scan(ctx, &contentID); err != nil {
			if err == sql.ErrNoRows {
				return fmt.Errorf("checking storage pull ownership: %w", ErrConflict)
			}
			return fmt.Errorf("checking storage pull ownership: %w", err)
		}
		// A replacement hands a copy over under its content lock, so the owner
		// checked below holds until this attempt commits.
		if err := lockStorageContentForCopyMutation(ctx, db, contentID); err != nil {
			return err
		}
		copyRow := new(model.StorageCopy)
		if err := db.NewSelect().
			Model(copyRow).
			Column("content_id", "storage_data_set_id").
			Where("id = ? AND work_generation = ? AND active_task_id = ?", input.CopyID, input.Generation, input.TaskID).
			Scan(ctx); err != nil {
			if err == sql.ErrNoRows {
				return fmt.Errorf("checking storage pull ownership: %w", ErrConflict)
			}
			return fmt.Errorf("checking storage pull ownership: %w", err)
		}
		existing := new(storagepull.Attempt)
		err := db.NewSelect().
			Model(existing).
			Where("attempt_id = ?", input.AttemptID).
			Scan(ctx)
		switch {
		case err == nil:
			if existing.ResolvedAt != nil || existing.Status != storagepull.AttemptStatusAttempted ||
				existing.ContentID != copyRow.ContentID || existing.StorageDataSetID != copyRow.StorageDataSetID ||
				!existing.SourceProviderID.Equal(*input.SourceProviderID) || !existing.SourceDataSetID.Equal(*input.SourceDataSetID) ||
				!existing.SourcePieceID.Equal(*input.SourcePieceID) || existing.SourcePieceCID != input.SourcePieceCID ||
				existing.SourceRetrievalURL != input.SourceRetrievalURL || existing.ExtraDataHex != input.ExtraDataHex {
				return fmt.Errorf("validating storage pull request: %w", ErrConflict)
			}
			if !completed || existing.ProviderCompletedAt != nil {
				return nil
			}
			result, err := db.NewUpdate().Model(existing).
				Set("provider_completed_at = ?", now).
				Set("updated_at = ?", now).
				WherePK().Where("resolved_at IS NULL").Exec(ctx)
			return requireTaskFenceRows(result, err, "recording provider pull completion")
		case err != sql.ErrNoRows:
			return fmt.Errorf("loading unresolved storage pull attempt: %w", err)
		case completed:
			return ErrConflict
		}

		attempt := &storagepull.Attempt{
			AttemptID: input.AttemptID, ContentID: copyRow.ContentID,
			StorageDataSetID: copyRow.StorageDataSetID, Status: storagepull.AttemptStatusAttempted,
			SourceProviderID: *input.SourceProviderID,
			SourceDataSetID:  *input.SourceDataSetID, SourcePieceID: *input.SourcePieceID,
			SourcePieceCID: input.SourcePieceCID, SourceRetrievalURL: input.SourceRetrievalURL,
			ExtraDataHex: input.ExtraDataHex,
			AttemptedAt:  now, CreatedAt: now, UpdatedAt: now,
		}
		if _, err := db.NewInsert().Model(attempt).Exec(ctx); err != nil {
			if isUniqueViolation(err) {
				return fmt.Errorf("reserving storage pull request: %w", ErrConflict)
			}
			return fmt.Errorf("reserving storage pull request: %w", err)
		}
		return nil
	})
}

// GetPullAttempt requires the copy identity as well as the checkpoint's ID.
func (r *BunStorageContentRepo) GetPullAttempt(ctx context.Context, attemptID string, contentID, storageDataSetID int64) (*storagepull.Attempt, error) {
	attempt := new(storagepull.Attempt)
	if err := r.db.NewSelect().Model(attempt).
		Where("attempt_id = ? AND content_id = ? AND storage_data_set_id = ?", attemptID, contentID, storageDataSetID).
		Scan(ctx); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("loading storage pull attempt: %w", err)
	}
	return attempt, nil
}

// GetUnresolvedPullAttempt recovers evidence retained independently of a task.
func (r *BunStorageContentRepo) GetUnresolvedPullAttempt(ctx context.Context, contentID, storageDataSetID int64) (*storagepull.Attempt, error) {
	attempt := new(storagepull.Attempt)
	if err := r.db.NewSelect().Model(attempt).
		Where("content_id = ? AND storage_data_set_id = ? AND resolved_at IS NULL", contentID, storageDataSetID).
		Scan(ctx); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("loading unresolved storage pull attempt: %w", err)
	}
	return attempt, nil
}

func (r *BunStorageContentRepo) ReplaceCopyTask(ctx context.Context, copyID, generation, taskID, nextGeneration, nextTaskID int64) error {
	if copyID < 1 || generation < 1 || taskID < 1 || nextGeneration != generation+1 || nextTaskID < 1 {
		return ErrInvalidInput
	}
	return runMaybeTx(ctx, r.db, func(db bun.IDB) error {
		if err := validateCopyTaskBinding(ctx, db, copyID, generation, taskID); err != nil {
			return err
		}
		if err := validateCopyTaskBinding(ctx, db, copyID, nextGeneration, nextTaskID); err != nil {
			return err
		}
		result, err := db.NewUpdate().
			Model((*model.StorageCopy)(nil)).
			Set("work_generation = ?", nextGeneration).
			Set("active_task_id = ?", nextTaskID).
			Set("updated_at = ?", time.Now()).
			Where("id = ? AND work_generation = ? AND active_task_id = ?", copyID, generation, taskID).
			Exec(ctx)
		return requireTaskFenceRows(result, err, "advancing storage copy task")
	})
}

func (r *BunStorageContentRepo) CompleteCopyTask(ctx context.Context, copyID, generation, taskID int64) error {
	result, err := r.db.NewUpdate().
		Model((*model.StorageCopy)(nil)).
		Set("active_task_id = NULL").
		Set("updated_at = ?", time.Now()).
		Where("id = ? AND work_generation = ? AND active_task_id = ?", copyID, generation, taskID).
		Exec(ctx)
	return requireTaskFenceRows(result, err, "completing storage copy task")
}

func (r *BunStorageContentRepo) NextDataSetRetirementGeneration(ctx context.Context, dataSetID int64) (int64, error) {
	return r.nextDataSetTaskGeneration(ctx, dataSetID, dataSetRetirementFence)
}

func (r *BunStorageContentRepo) BindDataSetRetirementTask(ctx context.Context, dataSetID, generation, taskID int64) error {
	return r.bindDataSetTask(ctx, dataSetID, dataSetRetirementFence, generation, taskID)
}

func (r *BunStorageContentRepo) AuthorizeDataSetRetirementTask(ctx context.Context, dataSetID, generation, taskID int64) (*model.StorageDataSet, error) {
	return r.authorizeDataSetTask(ctx, dataSetID, dataSetRetirementFence, generation, taskID)
}

func (r *BunStorageContentRepo) CompleteDataSetRetirementTask(ctx context.Context, dataSetID, generation, taskID int64) error {
	return r.completeDataSetTask(ctx, dataSetID, dataSetRetirementFence, generation, taskID)
}

// dataSetFence names the column pair guarding one kind of data-set task. The
// three fences below are the only valid pairs, so passing a fence value instead
// of raw column names keeps an invalid pair unrepresentable and removes the
// string whitelists this file used to need before building SQL.
type dataSetFence struct {
	taskColumn string
	// generationColumn is empty for fences that carry no generation.
	generationColumn string
}

var (
	dataSetEnsureFence     = dataSetFence{taskColumn: "ensure_task_id"}
	dataSetRetirementFence = dataSetFence{taskColumn: "retirement_task_id", generationColumn: "retirement_generation"}
)

// usesGeneration reports whether this call should fence on a generation, and
// rejects a generation supplied for a fence that has no generation column.
func (f dataSetFence) usesGeneration(generation int64) (bool, error) {
	if generation <= 0 {
		return false, nil
	}
	if f.generationColumn == "" {
		return false, ErrInvalidInput
	}
	return true, nil
}

func (r *BunStorageContentRepo) nextDataSetTaskGeneration(ctx context.Context, dataSetID int64, fence dataSetFence) (int64, error) {
	if fence.generationColumn == "" {
		return 0, ErrInvalidInput
	}
	var generation int64
	err := r.db.NewSelect().
		Model((*model.StorageDataSet)(nil)).
		ColumnExpr(fence.generationColumn+" + 1").
		Where("id = ?", dataSetID).
		Where(fence.taskColumn+" IS NULL").
		Scan(ctx, &generation)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrConflict
	}
	if err != nil {
		return 0, fmt.Errorf("reading data set task generation: %w", err)
	}
	return generation, nil
}

func (r *BunStorageContentRepo) bindDataSetTask(ctx context.Context, dataSetID int64, fence dataSetFence, generation, taskID int64) error {
	if dataSetID < 1 || taskID < 1 {
		return ErrInvalidInput
	}
	fenced, err := fence.usesGeneration(generation)
	if err != nil {
		return err
	}
	return runMaybeTx(ctx, r.db, func(db bun.IDB) error {
		taskType := model.TaskTypeStorageDataSetEnsure
		if fence == dataSetRetirementFence {
			taskType = model.TaskTypeStorageDataSetRetire
		}
		if err := validateDataSetTaskBinding(ctx, db, dataSetID, generation, taskID, taskType); err != nil {
			return err
		}
		query := db.NewUpdate().
			Model((*model.StorageDataSet)(nil)).
			Set(fence.taskColumn+" = ?", taskID).
			Set("updated_at = ?", time.Now()).
			Where("id = ?", dataSetID).
			Where(fence.taskColumn + " IS NULL")
		if fence == dataSetEnsureFence {
			query = query.Where("NOT " + dataSetCreationStoppedSQL("storage_data_set"))
		}
		if fenced {
			query = query.Set(fence.generationColumn+" = ?", generation).
				Where(fence.generationColumn+" = ?", generation-1)
		}
		result, err := query.Exec(ctx)
		return requireTaskFenceRows(result, err, "binding data set task")
	})
}

func (r *BunStorageContentRepo) authorizeDataSetTask(ctx context.Context, dataSetID int64, fence dataSetFence, generation, taskID int64) (*model.StorageDataSet, error) {
	fenced, err := fence.usesGeneration(generation)
	if err != nil {
		return nil, err
	}
	dataSet := new(model.StorageDataSet)
	query := r.db.NewSelect().Model(dataSet).Where("id = ?", dataSetID).Where(fence.taskColumn+" = ?", taskID)
	if fence == dataSetEnsureFence {
		query = query.Where("NOT " + dataSetCreationStoppedSQL("storage_data_set"))
	}
	if fenced {
		query = query.Where(fence.generationColumn+" = ?", generation)
	}
	if err := query.Scan(ctx); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrConflict
		}
		return nil, fmt.Errorf("authorizing data set task: %w", err)
	}
	return dataSet, nil
}

func (r *BunStorageContentRepo) completeDataSetTask(ctx context.Context, dataSetID int64, fence dataSetFence, generation, taskID int64) error {
	fenced, err := fence.usesGeneration(generation)
	if err != nil {
		return err
	}
	query := r.db.NewUpdate().
		Model((*model.StorageDataSet)(nil)).
		Set(fence.taskColumn+" = NULL").
		Set("updated_at = ?", time.Now()).
		Where("id = ?", dataSetID).
		Where(fence.taskColumn+" = ?", taskID)
	if fenced {
		query = query.Where(fence.generationColumn+" = ?", generation)
	}
	result, err := query.Exec(ctx)
	return requireTaskFenceRows(result, err, "completing data set task")
}

func requireTaskFenceRows(result sql.Result, err error, operation string) error {
	if err != nil {
		return fmt.Errorf("%s: %w", operation, err)
	}
	rows, _ := result.RowsAffected()
	if rows != 1 {
		return ErrConflict
	}
	return nil
}
