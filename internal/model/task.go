package model

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/uptrace/bun"
)

// TaskType is the only persistent classification of asynchronous work. A new
// type needs entries in internal/admin/api_tasks.go, ui/src/lib/tasks.ts,
// ui/src/routes/tasks.tsx, and the task type tables in
// docs/{en,zh}/reference/cli.md.
type TaskType string

const (
	TaskTypeBucketProvision               TaskType = "bucket_provision"
	TaskTypeUploadPlan                    TaskType = "upload_plan"
	TaskTypeStorageDataSetEnsure          TaskType = "storage_dataset_ensure"
	TaskTypeStorageTransferPlan           TaskType = "storage_transfer_plan"
	TaskTypeStorageStore                  TaskType = "storage_store"
	TaskTypeStoragePull                   TaskType = "storage_pull"
	TaskTypeStorageCommit                 TaskType = "storage_commit"
	TaskTypeProviderReplacementCoordinate TaskType = "provider_replacement_coordinate"
	TaskTypeCacheCapacityReconcile        TaskType = "cache_capacity_reconcile"
	TaskTypeCacheLocalReconcile           TaskType = "cache_local_reconcile"
	TaskTypeCacheEvict                    TaskType = "cache_evict"
	TaskTypeCacheReconcileDurability      TaskType = "cache_reconcile_durability"
	TaskTypeStorageCleanup                TaskType = "storage_cleanup"
	TaskTypeStorageRemoval                TaskType = "storage_removal"
	TaskTypeStorageDataSetRetire          TaskType = "storage_dataset_retire"
	TaskTypeWalletOperation               TaskType = "wallet_operation"
	TaskTypeObservabilityRefresh          TaskType = "observability_refresh"
	TaskTypeApprovedProviderRefresh       TaskType = "approved_provider_refresh"
	TaskTypeEndorsedProviderRefresh       TaskType = "endorsed_provider_refresh"
	TaskTypeProviderUploadSpeedTest       TaskType = "provider_upload_speed_test"
)

// Task subjects that repository logic finds tasks by. Definitions of tasks
// with these subjects derive them from the task input, so the subject always
// names the row the input names.
const (
	TaskSubjectStorageContent        = "storage_content"
	TaskSubjectStorageCopy           = "storage_copy"
	TaskSubjectStorageCommitRequest  = "storage_commit_request"
	TaskSubjectStorageRemovalRequest = "storage_removal_request"
)

// RecurringSystemTaskTypes returns the scheduled maintenance task types. A new
// one also needs a schedule in internal/app/runtime.go.
func RecurringSystemTaskTypes() []TaskType {
	return []TaskType{TaskTypeCacheCapacityReconcile, TaskTypeCacheLocalReconcile, TaskTypeObservabilityRefresh, TaskTypeApprovedProviderRefresh, TaskTypeEndorsedProviderRefresh}
}

// IsRecurringSystem reports whether the task is a perpetual maintenance loop
// rather than a finite user or domain operation.
func (t TaskType) IsRecurringSystem() bool {
	return slices.Contains(RecurringSystemTaskTypes(), t)
}

// TaskStatus is the complete task lifecycle.
type TaskStatus string

const (
	TaskStatusPending   TaskStatus = "pending"
	TaskStatusRunning   TaskStatus = "running"
	TaskStatusCompleted TaskStatus = "completed"
	TaskStatusFailed    TaskStatus = "failed"
	TaskStatusCancelled TaskStatus = "cancelled"
)

// TaskResumeMode controls whether a handler may initiate an external effect.
type TaskResumeMode string

const (
	TaskResumeModeExecute TaskResumeMode = "execute"
	TaskResumeModeRecover TaskResumeMode = "recover"
)

// Task is one execution round. Finished rounds stay in the table as history;
// the live_tasks view holds the rounds that still need work or attention.
// Domain tables own external-effect safety independently of task retention.
type Task struct {
	bun.BaseModel `bun:"table:tasks"`

	ID           int64    `bun:",pk,autoincrement,identity"`
	Type         TaskType `bun:"type:text,notnull"`
	InputVersion int      `bun:"type:integer,notnull"`
	// The identity is (Type, SubjectType, SubjectKey, Generation). A nil
	// Generation is never deduplicated.
	SubjectType   string `bun:"type:text,notnull"`
	SubjectKey    string `bun:"type:text,notnull"`
	Generation    *int64 `bun:",nullzero"`
	RetryOfTaskID *int64 `bun:",nullzero"`

	Input      json.RawMessage `bun:"input_json,type:jsonb,notnull"`
	Checkpoint json.RawMessage `bun:"checkpoint_json,type:jsonb,nullzero"`
	Runtime    json.RawMessage `bun:"runtime_json,type:jsonb,notnull"`

	Status        TaskStatus     `bun:"type:text,notnull,default:'pending'"`
	ResumeMode    TaskResumeMode `bun:"type:text,notnull,default:'execute'"`
	AvailableAt   time.Time      `bun:",nullzero,notnull"`
	WaitReason    *string        `bun:"type:text,nullzero"`
	RetryCount    int            `bun:"type:integer,notnull,default:0"`
	FailureReason *string        `bun:"type:text,nullzero"`
	LastError     *string        `bun:"type:text,nullzero"`
	StatusMessage *string        `bun:"type:text,nullzero"`

	ClaimGeneration int64      `bun:",notnull,default:0"`
	LeaseUntil      *time.Time `bun:",nullzero"`
	FinishedAt      *time.Time `bun:",nullzero"`
	CreatedAt       time.Time  `bun:",nullzero,notnull"`
	UpdatedAt       time.Time  `bun:",nullzero,notnull"`
	WorkStartedAt   *time.Time `bun:",nullzero"`
	AcknowledgedAt  *time.Time `bun:",nullzero"`
	SupersededAt    *time.Time `bun:",nullzero"`
}

// TaskRuntime holds durable engine state, independent of diagnostic events.
type TaskRuntime struct {
	OperationKey        string           `json:"operation_key,omitempty"`
	OperationStartedAt  *time.Time       `json:"operation_started_at,omitempty"`
	LastAdmittedAttempt int              `json:"last_admitted_attempt,omitempty"`
	Observation         *TaskObservation `json:"observation,omitempty"`
}

// TaskObservation identifies one policy-managed observation window.
type TaskObservation struct {
	Key       string    `json:"key"`
	StartedAt time.Time `json:"started_at"`
}

// TaskEvent is a diagnostic entry of one task round. Its ID orders the
// round's events.
type TaskEvent struct {
	bun.BaseModel `bun:"table:task_events"`

	ID        int64           `bun:",pk,autoincrement,identity"`
	TaskID    int64           `bun:",notnull"`
	Type      string          `bun:"type:text,notnull"`
	Details   json.RawMessage `bun:"type:jsonb,notnull"`
	CreatedAt time.Time       `bun:",nullzero,notnull"`
}

type TaskSchedule struct {
	bun.BaseModel `bun:"table:task_schedules"`
	Key           string    `bun:"type:text,pk"`
	NextRunAt     time.Time `bun:",notnull"`
	LatestTaskID  *int64    `bun:",nullzero"`
	Generation    int64     `bun:",notnull"`
}

var _ bun.BeforeAppendModelHook = (*Task)(nil)

// BeforeAppendModel stamps the audit columns on insert. The database has no
// timestamp default, so every row is written with one encoding instead of two
// that sort against each other inside the same second.
func (t *Task) BeforeAppendModel(_ context.Context, query bun.Query) error {
	if _, ok := query.(*bun.InsertQuery); !ok {
		return nil
	}
	now := time.Now().UTC()
	if t.CreatedAt.IsZero() {
		t.CreatedAt = now
	}
	if t.UpdatedAt.IsZero() {
		t.UpdatedAt = now
	}
	return nil
}
