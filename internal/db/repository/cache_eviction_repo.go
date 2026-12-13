package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/strahe/synaps3/internal/cacheeviction"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagereplacement"
	"github.com/uptrace/bun"
)

// Cache residency is keyed by content, not by object version: identical bytes
// written under several keys share one local file, so one eviction decision
// covers every version that references them.
type CacheEvictionRepository interface {
	// GetCacheEntry returns the residency record for one content payload.
	GetCacheEntry(ctx context.Context, contentID int64) (*model.ObjectCache, error)
	NextEvictionGeneration(ctx context.Context, contentID int64) (int64, error)
	PrepareEviction(ctx context.Context, contentID int64) (CacheEvictionReservation, error)
	BindEvictionTask(ctx context.Context, contentID, generation, taskID int64) error
	TransferEvictionTaskOwner(ctx context.Context, contentID, generation, oldTaskID, newTaskID int64) error
	ListLRUCandidates(ctx context.Context, limit int, after ...CacheLRUCursor) ([]cacheeviction.Candidate, error)
	// ActiveEvictionBytes does not count an eviction waiting for its content to
	// stop being used.
	ActiveEvictionBytes(ctx context.Context) (int64, error)
	ReclaimableLRUBytes(ctx context.Context) (int64, error)
	// AuthorizeDeletion requires the caller to hold the content deletion gate
	// around its transaction.
	AuthorizeDeletion(ctx context.Context, contentID, generation, taskID int64, expectedAccess *time.Time) (*cacheeviction.AuthorizedDeletion, error)
	RecordDeletion(ctx context.Context, contentID, generation, taskID int64) error
	DeletionRecorded(ctx context.Context, contentID, generation int64) (bool, error)
	ReleaseEviction(ctx context.Context, contentID, generation, taskID int64) error

	NextDurabilityGeneration(ctx context.Context, bucketID int64) (int64, error)
	BindDurabilityTask(ctx context.Context, bucketID, generation, taskID int64) error
	TransferDurabilityTaskOwner(ctx context.Context, bucketID, generation, oldTaskID, newTaskID int64) error
	// NextBucketDurabilityCandidate returns the next cached content in the
	// bucket that now satisfies the bucket's minimum durability. It no longer
	// promotes any lifecycle state: pipeline position is derived from the copy
	// rows, so there is nothing to advance, only cache to reclaim.
	NextBucketDurabilityCandidate(ctx context.Context, bucketID, generation, taskID int64) (*model.StorageContent, error)
	ListBucketDurabilityCandidates(ctx context.Context, bucketID, generation, taskID int64, limit int) ([]model.StorageContent, error)
	CompleteBucketDurability(ctx context.Context, bucketID, generation, taskID int64) error
	// ReleaseBucketDurability ends the bucket's reconciliation without
	// requiring its candidates to be released, for policies that never release
	// cache after upload.
	ReleaseBucketDurability(ctx context.Context, bucketID, generation, taskID int64) error
}

type CacheEvictionReservation struct {
	Generation   int64
	ActiveTaskID *int64
}

type CacheLRUCursor struct {
	AccessedAt time.Time
	ContentID  int64
}

type BunCacheEvictionRepo struct {
	db bun.IDB
}

var _ CacheEvictionRepository = (*BunCacheEvictionRepo)(nil)

func (r *BunCacheEvictionRepo) GetCacheEntry(ctx context.Context, contentID int64) (*model.ObjectCache, error) {
	entry := new(model.ObjectCache)
	err := r.db.NewSelect().Model(entry).Where("content_id = ?", contentID).Scan(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("selecting content cache entry: %w", err)
	}
	return entry, nil
}

func (r *BunCacheEvictionRepo) NextEvictionGeneration(ctx context.Context, contentID int64) (int64, error) {
	var generation int64
	err := r.db.NewSelect().
		Model((*model.ObjectCache)(nil)).
		ColumnExpr("cache_operation_generation + 1").
		Where("content_id = ?", contentID).
		Scan(ctx, &generation)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("reading cache operation generation: %w", err)
	}
	return generation, nil
}

// PrepareEviction locks one cache entry and either reuses its matching live
// eviction or reserves the next generation for the caller to enqueue and bind
// before its surrounding transaction commits.
func (r *BunCacheEvictionRepo) PrepareEviction(ctx context.Context, contentID int64) (CacheEvictionReservation, error) {
	if contentID < 1 {
		return CacheEvictionReservation{}, ErrInvalidInput
	}
	entry, err := lockCacheEntry(ctx, r.db, contentID)
	if err != nil {
		return CacheEvictionReservation{}, err
	}
	if entry.CacheActiveTaskID == nil {
		return CacheEvictionReservation{Generation: entry.CacheOperationGeneration + 1}, nil
	}

	taskRow, err := (&BunTaskRepo{db: r.db}).GetByID(ctx, *entry.CacheActiveTaskID)
	if err != nil {
		return CacheEvictionReservation{}, fmt.Errorf("loading active cache eviction task: %w", err)
	}
	if taskRow == nil {
		return CacheEvictionReservation{}, ErrConflict
	}
	if taskRow.Status == model.TaskStatusPending || taskRow.Status == model.TaskStatusRunning || taskRow.Status == model.TaskStatusFailed {
		expectedSubjectKey := strconv.FormatInt(contentID, 10)
		var taskInput cacheeviction.EvictInput
		inputErr := json.Unmarshal(taskRow.Input, &taskInput)
		if taskRow.Type != model.TaskTypeCacheEvict ||
			taskRow.InputVersion != 1 || inputErr != nil ||
			cacheeviction.ValidateEvictInput(&taskInput) != nil ||
			taskInput.ContentID != contentID || taskInput.Generation != entry.CacheOperationGeneration ||
			taskRow.Generation == nil || *taskRow.Generation != entry.CacheOperationGeneration ||
			taskRow.SubjectType != model.TaskSubjectStorageContent || taskRow.SubjectKey != expectedSubjectKey {
			return CacheEvictionReservation{}, ErrConflict
		}
		return CacheEvictionReservation{
			Generation:   entry.CacheOperationGeneration,
			ActiveTaskID: entry.CacheActiveTaskID,
		}, nil
	}

	result, err := r.db.NewUpdate().
		Model((*model.ObjectCache)(nil)).
		Set("cache_active_task_id = NULL").
		Set("updated_at = ?", time.Now()).
		Where("content_id = ?", contentID).
		Where("cache_operation_generation = ?", entry.CacheOperationGeneration).
		Where("cache_active_task_id = ?", *entry.CacheActiveTaskID).
		Exec(ctx)
	if err != nil {
		return CacheEvictionReservation{}, fmt.Errorf("clearing terminal cache eviction owner: %w", err)
	}
	if rows, _ := result.RowsAffected(); rows != 1 {
		return CacheEvictionReservation{}, ErrConflict
	}
	return CacheEvictionReservation{Generation: entry.CacheOperationGeneration + 1}, nil
}

func (r *BunCacheEvictionRepo) BindEvictionTask(ctx context.Context, contentID, generation, taskID int64) error {
	if contentID < 1 || generation < 1 || taskID < 1 {
		return ErrInvalidInput
	}
	return runMaybeTx(ctx, r.db, func(db bun.IDB) error {
		task, err := taskForBinding(ctx, db, taskID, "storage_content", strconv.FormatInt(contentID, 10), model.TaskTypeCacheEvict)
		if err != nil {
			return err
		}
		input, err := cacheeviction.ParseEvictInput(task)
		if err != nil || input.ContentID != contentID || input.Generation != generation {
			return ErrConflict
		}

		result, err := db.NewUpdate().
			Model((*model.ObjectCache)(nil)).
			Set("cache_operation_generation = ?", generation).
			Set("cache_active_task_id = ?", taskID).
			Set("updated_at = ?", time.Now()).
			Where("content_id = ?", contentID).
			Where("cache_operation_generation = ?", generation-1).
			Where("cache_active_task_id IS NULL").
			Exec(ctx)
		if err != nil {
			return fmt.Errorf("binding cache eviction task: %w", err)
		}
		rows, _ := result.RowsAffected()
		if rows == 1 {
			return nil
		}
		var existing struct {
			Generation int64  `bun:"cache_operation_generation"`
			TaskID     *int64 `bun:"cache_active_task_id"`
		}
		err = db.NewSelect().
			Model((*model.ObjectCache)(nil)).
			Column("cache_operation_generation", "cache_active_task_id").
			Where("content_id = ?", contentID).
			Scan(ctx, &existing)
		if err != nil {
			return fmt.Errorf("checking cache eviction binding: %w", err)
		}
		if existing.Generation == generation && existing.TaskID != nil && *existing.TaskID == taskID {
			return nil
		}
		return ErrConflict
	})
}

func (r *BunCacheEvictionRepo) ListLRUCandidates(ctx context.Context, limit int, after ...CacheLRUCursor) ([]cacheeviction.Candidate, error) {
	if len(after) > 1 || len(after) == 1 && (after[0].AccessedAt.IsZero() || after[0].ContentID <= 0) {
		return nil, ErrInvalidInput
	}
	var candidates []cacheeviction.Candidate
	query := safeCacheEvictionQuery(r.db).
		ColumnExpr("object_cache.content_id").
		ColumnExpr("storage_content.bucket_id").
		ColumnExpr("storage_content.content_size").
		ColumnExpr("COALESCE(object_cache.cache_accessed_at, object_cache.created_at) AS cache_accessed_at").
		Where("object_cache.cache_active_task_id IS NULL OR object_cache.cache_active_task_id IN (SELECT id FROM tasks WHERE status = ? AND type = ?)", model.TaskStatusFailed, model.TaskTypeCacheEvict).
		OrderExpr("COALESCE(object_cache.cache_accessed_at, object_cache.created_at), object_cache.content_id")
	if len(after) == 1 {
		cursor := after[0]
		query = query.Where("(COALESCE(object_cache.cache_accessed_at, object_cache.created_at), object_cache.content_id) > (?, ?)", cursor.AccessedAt, cursor.ContentID)
	}
	if limit > 0 {
		query = query.Limit(int64(limit))
	}
	if err := query.Scan(ctx, &candidates); err != nil {
		return nil, fmt.Errorf("listing LRU cache candidates: %w", err)
	}
	return candidates, nil
}

func (r *BunCacheEvictionRepo) ActiveEvictionBytes(ctx context.Context) (int64, error) {
	var rows []struct {
		ContentID   int64
		ContentSize int64
		Generation  int64
		AccessedAt  time.Time
		Input       []byte
	}
	err := safeCacheEvictionQuery(r.db).
		ColumnExpr("storage_content.id AS content_id, storage_content.content_size").
		ColumnExpr("object_cache.cache_operation_generation AS generation").
		ColumnExpr("COALESCE(object_cache.cache_accessed_at, object_cache.created_at) AS accessed_at").
		ColumnExpr("eviction_task.input_json AS input").
		Join("JOIN tasks AS eviction_task ON eviction_task.id = object_cache.cache_active_task_id").
		Where("eviction_task.type = ? AND eviction_task.input_version = 1", model.TaskTypeCacheEvict).
		Where("eviction_task.subject_type = ? AND eviction_task.subject_key = CAST(storage_content.id AS TEXT)", model.TaskSubjectStorageContent).
		Where("eviction_task.generation = object_cache.cache_operation_generation").
		Where("eviction_task.status IN (?)", bun.List([]model.TaskStatus{model.TaskStatusPending, model.TaskStatusRunning})).
		Where("eviction_task.wait_reason IS DISTINCT FROM ?", cacheeviction.BusyWaitReason).
		Scan(ctx, &rows)
	if err != nil {
		return 0, fmt.Errorf("summing active cache eviction bytes: %w", err)
	}
	var total int64
	for _, row := range rows {
		var input cacheeviction.EvictInput
		if json.Unmarshal(row.Input, &input) != nil || cacheeviction.ValidateEvictInput(&input) != nil ||
			input.ContentID != row.ContentID || input.Generation != row.Generation {
			continue
		}
		if input.AccessedAt != nil && !input.AccessedAt.Equal(cacheeviction.NormalizeAccessTime(row.AccessedAt)) {
			continue
		}
		total += row.ContentSize
	}
	return total, nil
}

func (r *BunCacheEvictionRepo) ReclaimableLRUBytes(ctx context.Context) (int64, error) {
	var total int64
	err := safeCacheEvictionQuery(r.db).
		ColumnExpr("COALESCE(SUM(storage_content.content_size), 0)").
		Where("object_cache.cache_active_task_id IS NULL").
		Scan(ctx, &total)
	if err != nil {
		return 0, fmt.Errorf("summing reclaimable cache bytes: %w", err)
	}
	return total, nil
}

func safeCacheEvictionQuery(db bun.IDB) *bun.SelectQuery {
	return db.NewSelect().TableExpr("object_cache AS object_cache").
		Join("JOIN storage_contents AS storage_content ON storage_content.id = object_cache.content_id").
		Join("JOIN buckets AS durability_bucket ON durability_bucket.id = storage_content.bucket_id").
		Where("object_cache.in_cache = ?", true).
		Where("storage_content.content_size > 0").
		Where(minimumDurabilityMetSQL("storage_content", "durability_bucket")).
		Where(noUnfinishedStoreCacheDependencySQL("storage_content.id")).
		Where(noUnfinishedReplacementCacheDependencySQL("storage_content.id"),
			storagereplacement.ItemStatusPending, storagereplacement.ItemStatusAttention,
			storagereplacement.StatusCompleted, storagereplacement.StatusSuperseded)
}

func (r *BunCacheEvictionRepo) AuthorizeDeletion(
	ctx context.Context,
	contentID, generation, taskID int64,
	expectedAccess *time.Time,
) (*cacheeviction.AuthorizedDeletion, error) {
	if contentID < 1 || generation < 1 || taskID < 1 {
		return nil, ErrInvalidInput
	}
	var authorized *cacheeviction.AuthorizedDeletion
	err := runMaybeTx(ctx, r.db, func(db bun.IDB) error {
		entry, err := lockCacheEntry(ctx, db, contentID)
		if err != nil {
			return err
		}
		if entry.CacheOperationGeneration != generation || entry.CacheActiveTaskID == nil || *entry.CacheActiveTaskID != taskID {
			return ErrConflict
		}
		if !entry.InCache {
			return cacheeviction.ErrNoLongerEligible
		}
		if expectedAccess != nil && !cacheeviction.NormalizeAccessTime(cacheAccessTime(entry)).Equal(cacheeviction.NormalizeAccessTime(*expectedAccess)) {
			return cacheeviction.ErrAccessChanged
		}
		contents, err := lockStorageContentsByID(ctx, db, []int64{contentID})
		if err != nil {
			return err
		}
		content := contents[contentID]
		if content == nil {
			return cacheeviction.ErrNoLongerEligible
		}
		var pendingReplacement int
		if err := db.NewRaw(`SELECT COUNT(*) FROM storage_replacement_items AS item
			JOIN storage_replacements AS replacement ON replacement.id = item.replacement_id
			WHERE item.content_id = ? AND item.status IN (?, ?)
			  AND replacement.status NOT IN (?, ?)`,
			contentID, storagereplacement.ItemStatusPending,
			storagereplacement.ItemStatusAttention,
			storagereplacement.StatusCompleted, storagereplacement.StatusSuperseded).
			Scan(ctx, &pendingReplacement); err != nil {
			return err
		}
		if pendingReplacement > 0 {
			return cacheeviction.ErrNoLongerEligible
		}
		var pendingStore int
		if err := db.NewRaw(`SELECT COUNT(*) FROM storage_copies AS copy
			WHERE copy.content_id = ? AND copy.status IN ('pending', 'piece_ready', 'committing')
			AND copy.transfer_method IN ('ingress', 'cache_restore')
			AND (copy.commit_position IS NOT NULL
			  OR EXISTS (SELECT 1 FROM object_versions AS version WHERE version.content_id = copy.content_id))`, contentID).
			Scan(ctx, &pendingStore); err != nil {
			return err
		}
		if pendingStore > 0 {
			return cacheeviction.ErrNoLongerEligible
		}
		bucket, err := lockBucketByID(ctx, db, content.BucketID)
		if err != nil {
			return err
		}
		if bucket == nil {
			return cacheeviction.ErrNoLongerEligible
		}
		if err := requireMinimumDurability(ctx, db, bucket, content); err != nil {
			return err
		}
		authorized = &cacheeviction.AuthorizedDeletion{Content: *content, BucketName: bucket.Name}
		return nil
	})
	return authorized, err
}

func (r *BunCacheEvictionRepo) RecordDeletion(ctx context.Context, contentID, generation, taskID int64) error {
	result, err := r.db.NewUpdate().
		Model((*model.ObjectCache)(nil)).
		Set("in_cache = ?", false).
		Set("cache_presence_generation = cache_presence_generation + 1").
		Set("cache_active_task_id = NULL").
		Set("updated_at = ?", time.Now()).
		Where("content_id = ?", contentID).
		Where("cache_operation_generation = ?", generation).
		Where("cache_active_task_id = ?", taskID).
		Exec(ctx)
	if err != nil {
		return fmt.Errorf("recording cache deletion: %w", err)
	}
	rows, _ := result.RowsAffected()
	if rows == 1 {
		return nil
	}
	recorded, checkErr := r.DeletionRecorded(ctx, contentID, generation)
	if checkErr != nil {
		return checkErr
	}
	if recorded {
		return nil
	}
	return ErrConflict
}

func (r *BunCacheEvictionRepo) DeletionRecorded(ctx context.Context, contentID, generation int64) (bool, error) {
	if contentID < 1 || generation < 1 {
		return false, ErrInvalidInput
	}
	count, err := r.db.NewSelect().
		Model((*model.ObjectCache)(nil)).
		Where("content_id = ?", contentID).
		Where("cache_operation_generation = ?", generation).
		Where("cache_active_task_id IS NULL").
		Where("in_cache = ?", false).
		Count(ctx)
	if err != nil {
		return false, fmt.Errorf("checking recorded cache deletion: %w", err)
	}
	return count == 1, nil
}

func (r *BunCacheEvictionRepo) ReleaseEviction(ctx context.Context, contentID, generation, taskID int64) error {
	result, err := r.db.NewUpdate().
		Model((*model.ObjectCache)(nil)).
		Set("cache_active_task_id = NULL").
		Set("updated_at = ?", time.Now()).
		Where("content_id = ?", contentID).
		Where("cache_operation_generation = ?", generation).
		Where("cache_active_task_id = ?", taskID).
		Exec(ctx)
	if err != nil {
		return fmt.Errorf("releasing cache eviction: %w", err)
	}
	rows, _ := result.RowsAffected()
	if rows != 1 {
		return ErrConflict
	}
	return nil
}

func (r *BunCacheEvictionRepo) NextDurabilityGeneration(ctx context.Context, bucketID int64) (int64, error) {
	var generation int64
	err := r.db.NewSelect().
		Model((*model.Bucket)(nil)).
		ColumnExpr("durability_generation + 1").
		Where("id = ?", bucketID).
		Scan(ctx, &generation)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("reading bucket durability generation: %w", err)
	}
	return generation, nil
}

func (r *BunCacheEvictionRepo) BindDurabilityTask(ctx context.Context, bucketID, generation, taskID int64) error {
	if bucketID < 1 || generation < 1 || taskID < 1 {
		return ErrInvalidInput
	}
	return runMaybeTx(ctx, r.db, func(db bun.IDB) error {
		task, err := taskForBinding(ctx, db, taskID, "bucket", strconv.FormatInt(bucketID, 10), model.TaskTypeCacheReconcileDurability)
		if err != nil {
			return err
		}
		input, err := cacheeviction.ParseDurabilityInput(task)
		if err != nil || input.BucketID != bucketID || input.Generation != generation {
			return ErrConflict
		}

		result, err := db.NewUpdate().
			Model((*model.Bucket)(nil)).
			Set("durability_generation = ?", generation).
			Set("durability_task_id = ?", taskID).
			Set("updated_at = ?", time.Now()).
			Where("id = ?", bucketID).
			Where("durability_generation = ?", generation-1).
			Exec(ctx)
		if err != nil {
			return fmt.Errorf("binding bucket durability task: %w", err)
		}
		rows, _ := result.RowsAffected()
		if rows != 1 {
			return ErrConflict
		}
		return nil
	})
}

func (r *BunCacheEvictionRepo) NextBucketDurabilityCandidate(ctx context.Context, bucketID, generation, taskID int64) (*model.StorageContent, error) {
	candidates, err := r.ListBucketDurabilityCandidates(ctx, bucketID, generation, taskID, 1)
	if err != nil || len(candidates) == 0 {
		return nil, err
	}
	return &candidates[0], nil
}

func (r *BunCacheEvictionRepo) ListBucketDurabilityCandidates(ctx context.Context, bucketID, generation, taskID int64, limit int) ([]model.StorageContent, error) {
	if limit <= 0 {
		return nil, ErrInvalidInput
	}
	bucket, err := (&BunBucketRepo{db: r.db}).GetByID(ctx, bucketID)
	if err != nil {
		return nil, err
	}
	if bucket == nil {
		return nil, ErrNotFound
	}
	if bucket.DurabilityGeneration != generation || bucket.DurabilityTaskID == nil || *bucket.DurabilityTaskID != taskID {
		return nil, ErrConflict
	}
	return bucketDurabilityCandidates(ctx, r.db, bucketID, limit)
}

func (r *BunCacheEvictionRepo) CompleteBucketDurability(ctx context.Context, bucketID, generation, taskID int64) error {
	return r.finishBucketDurability(ctx, bucketID, generation, taskID, true)
}

func (r *BunCacheEvictionRepo) ReleaseBucketDurability(ctx context.Context, bucketID, generation, taskID int64) error {
	return r.finishBucketDurability(ctx, bucketID, generation, taskID, false)
}

func (r *BunCacheEvictionRepo) finishBucketDurability(ctx context.Context, bucketID, generation, taskID int64, requireDrained bool) error {
	return runMaybeTx(ctx, r.db, func(db bun.IDB) error {
		bucket, err := lockBucketByID(ctx, db, bucketID)
		if err != nil {
			return err
		}
		if bucket == nil || bucket.DurabilityGeneration != generation || bucket.DurabilityTaskID == nil || *bucket.DurabilityTaskID != taskID {
			return ErrConflict
		}
		if requireDrained {
			candidate, err := nextBucketDurabilityCandidate(ctx, db, bucketID)
			if err != nil {
				return err
			}
			if candidate != nil {
				return ErrConflict
			}
		}
		result, err := db.NewUpdate().Model((*model.Bucket)(nil)).
			Set("durability_task_id = NULL").Set("updated_at = ?", time.Now()).
			Where("id = ? AND durability_generation = ? AND durability_task_id = ?", bucketID, generation, taskID).Exec(ctx)
		if err != nil {
			return fmt.Errorf("completing bucket durability reconciliation: %w", err)
		}
		if rows, _ := result.RowsAffected(); rows != 1 {
			return ErrConflict
		}
		return nil
	})
}

func lockCacheEntry(ctx context.Context, db bun.IDB, contentID int64) (*model.ObjectCache, error) {
	entry := new(model.ObjectCache)
	if err := db.NewSelect().Model(entry).Where("content_id = ?", contentID).For("NO KEY UPDATE").Scan(ctx); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("locking cache entry: %w", err)
	}
	return entry, nil
}

func requireMinimumDurability(ctx context.Context, db bun.IDB, bucket *model.Bucket, content *model.StorageContent) error {
	if bucket == nil || content == nil || content.BucketID != bucket.ID {
		return ErrInvalidInput
	}
	minimum := minimumDurableCopiesForUpload(bucket, content.RequestedCopies)
	readable, err := countReadableReplicaSlots(ctx, db, content.ID)
	if err != nil {
		return err
	}
	if minimum <= 0 || readable < minimum {
		return cacheeviction.ErrDurabilityThreshold
	}
	return nil
}

// nextBucketDurabilityCandidate finds cached content that now satisfies the
// bucket's minimum durability. A copy-policy change is what schedules this
// scan, so the predicate reads durability from the copy rows rather than from
// any stored lifecycle value.
func nextBucketDurabilityCandidate(ctx context.Context, db bun.IDB, bucketID int64) (*model.StorageContent, error) {
	candidates, err := bucketDurabilityCandidates(ctx, db, bucketID, 1)
	if err != nil || len(candidates) == 0 {
		return nil, err
	}
	return &candidates[0], nil
}

func bucketDurabilityCandidates(ctx context.Context, db bun.IDB, bucketID int64, limit int) ([]model.StorageContent, error) {
	var contents []model.StorageContent
	err := db.NewSelect().Model(&contents).
		Join("JOIN object_cache AS cache_entry ON cache_entry.content_id = storage_content.id").
		Join("JOIN buckets AS durability_bucket ON durability_bucket.id = storage_content.bucket_id").
		Where("storage_content.bucket_id = ?", bucketID).
		Where("cache_entry.in_cache = ?", true).
		Where("cache_entry.cache_active_task_id IS NULL").
		Where(minimumDurabilityMetSQL("storage_content", "durability_bucket")).
		Where(noUnfinishedStoreCacheDependencySQL("storage_content.id")).
		Where(noUnfinishedReplacementCacheDependencySQL("storage_content.id"),
			storagereplacement.ItemStatusPending, storagereplacement.ItemStatusAttention,
			storagereplacement.StatusCompleted, storagereplacement.StatusSuperseded).
		OrderExpr("storage_content.id").Limit(int64(limit)).Scan(ctx)
	if err != nil {
		return nil, fmt.Errorf("selecting bucket durability candidates: %w", err)
	}
	return contents, nil
}

func minimumDurabilityMetSQL(contentAlias, bucketAlias string) string {
	return fmt.Sprintf(`%s >= CASE
		WHEN %s.minimum_durable_copies IS NULL
		  OR %s.minimum_durable_copies >= %s.requested_copies
		THEN %s.requested_copies
		ELSE %s.minimum_durable_copies
	END`,
		distinctReadableSlotCountSQL("durable_copy", "durable_data_set", contentAlias+".id"),
		bucketAlias, bucketAlias, contentAlias, contentAlias, bucketAlias,
	)
}

func noUnfinishedReplacementCacheDependencySQL(contentIDExpr string) string {
	return fmt.Sprintf(`NOT EXISTS (
		SELECT 1 FROM storage_replacement_items AS cache_replacement_item
		JOIN storage_replacements AS cache_replacement
		  ON cache_replacement.id = cache_replacement_item.replacement_id
		WHERE cache_replacement_item.content_id = %s
		  AND cache_replacement_item.status IN (?, ?)
		  AND cache_replacement.status NOT IN (?, ?)
	)`, contentIDExpr)
}

// noUnfinishedStoreCacheDependencySQL keeps the bytes of unfinished Store work.
// A signed member must be able to send its piece again until its request
// settles, even after the last version naming the bytes is gone.
func noUnfinishedStoreCacheDependencySQL(contentIDExpr string) string {
	return fmt.Sprintf(`NOT EXISTS (
		SELECT 1 FROM storage_copies AS store_copy
		WHERE store_copy.content_id = %s
		AND store_copy.status IN ('pending', 'piece_ready', 'committing')
		AND store_copy.transfer_method IN ('ingress', 'cache_restore')
		AND (store_copy.commit_position IS NOT NULL
		  OR EXISTS (SELECT 1 FROM object_versions AS version WHERE version.content_id = store_copy.content_id))
	)`, contentIDExpr)
}

func cacheAccessTime(entry *model.ObjectCache) time.Time {
	if entry.CacheAccessedAt != nil {
		return *entry.CacheAccessedAt
	}
	return entry.CreatedAt
}
