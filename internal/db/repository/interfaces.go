package repository

import (
	"context"
	"encoding/json"
	"time"

	"github.com/strahe/synaps3/internal/adminsession"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/observability"
	"github.com/strahe/synaps3/internal/providerbenchmark"
	"github.com/strahe/synaps3/internal/storagecommit"
	"github.com/strahe/synaps3/internal/storagepull"
	"github.com/strahe/synaps3/internal/storageremoval"
	"github.com/strahe/synaps3/internal/storagereplacement"
	"github.com/strahe/synaps3/internal/types"
	"github.com/versity/versitygw/auth"
)

// AdminSessionRepository stores active browser sessions.
type AdminSessionRepository interface{ adminsession.Store }

// BucketRepository defines persistence operations for Bucket entities.
type BucketRepository interface {
	Create(ctx context.Context, bucket *model.Bucket) error
	GetByName(ctx context.Context, name string) (*model.Bucket, error)
	GetByID(ctx context.Context, id int64) (*model.Bucket, error)
	GetNamesByIDs(ctx context.Context, ids []int64) (map[int64]string, error)
	ListActive(ctx context.Context) ([]model.Bucket, error)
	// List returns all buckets regardless of status.
	List(ctx context.Context) ([]model.Bucket, error)
	// ListACLs returns the minimal bucket fields needed to derive ACL owners.
	ListACLs(ctx context.Context) ([]BucketACLSnapshot, error)
	// CountByStatus returns bucket counts grouped by status.
	CountByStatus(ctx context.Context) ([]BucketStatusCount, error)
	// UpdateStatus atomically transitions bucket status using CAS.
	UpdateStatus(ctx context.Context, id int64, from, to model.BucketStatus) error
	// PromoteReadyIfProvisioned marks a provisioning bucket ready once enough current data sets are ready.
	PromoteReadyIfProvisioned(ctx context.Context, id int64, requiredDataSets int) (bool, error)
	// LockByID holds the bucket row until the caller's transaction ends. A
	// transaction that also locks the bucket's data sets takes it first.
	LockByID(ctx context.Context, id int64) error
	// SetACL stores the bucket ACL JSON blob used by VersityGW access control.
	SetACL(ctx context.Context, name string, acl []byte) error
	// SetOwnerAndACL stores both the authoritative owner and compatible ACL.
	SetOwnerAndACL(ctx context.Context, name string, ownerAccessKey *string, acl []byte) error
	// UpdateCopyPolicy locks and updates the independently optional bucket policy fields.
	UpdateCopyPolicy(ctx context.Context, input UpdateBucketCopyPolicyInput) (*model.Bucket, error)
	// SetDefaultCopies stores the bucket replica target. Nil resets it to the
	// caller-supplied configured default.
	SetDefaultCopies(ctx context.Context, name string, copies *int) error
	// ActiveReplicaSlots returns the ascending copy indexes the bucket still
	// accepts new writes on. Decommissioned slots keep their rows for history
	// but never take a new data set.
	ActiveReplicaSlots(ctx context.Context, bucketID int64) ([]int, error)
	// CountByOwner returns bucket count for the authoritative owner access key.
	CountByOwner(ctx context.Context, ownerAccessKey string) (int, error)
	// AggregateCountsByOwner returns bucket counts grouped by authoritative owner access key.
	AggregateCountsByOwner(ctx context.Context) (map[string]int, error)
	// CountStorageDataSets returns provider-scoped data set count.
	CountStorageDataSets(ctx context.Context) (int, error)
}

// UpdateBucketCopyPolicyInput distinguishes omitted fields from explicit nulls.
type UpdateBucketCopyPolicyInput struct {
	Name                    string
	SetDefaultCopies        bool
	DefaultCopies           *int
	SetMinimumDurableCopies bool
	MinimumDurableCopies    *int
}

// S3AccountRepository defines persistence operations for S3 IAM accounts.
type S3AccountRepository interface {
	Create(ctx context.Context, account *model.S3Account) error
	GetByAccessKey(ctx context.Context, accessKey string) (*model.S3Account, error)
	GetRoot(ctx context.Context) (*model.S3Account, error)
	ListNonRoot(ctx context.Context) ([]model.S3Account, error)
	Update(ctx context.Context, accessKey string, update S3AccountUpdate) error
	Delete(ctx context.Context, accessKey string) error
	LockByAccessKey(ctx context.Context, accessKey string) (*model.S3Account, error)
}

// S3AccountUpdate holds mutable S3 account fields.
type S3AccountUpdate struct {
	SecretKey *string
	Name      *string
	Role      auth.Role
}

// ObjectVersionWriteResult reports whether a write created a new version or
// reused the current version.
type ObjectVersionWriteResult struct {
	ObjectID  int64
	VersionID string
	ETag      string
	Created   bool
}

// ObjectVersionListItem represents one object version row in listing queries.
type ObjectVersionListItem struct {
	model.ObjectVersion `bun:",extend"`
}

// RecoverableDeleteMarker pairs a current delete marker with the data version
// that would become current if the marker stack is restored.
type RecoverableDeleteMarker struct {
	Marker         model.ObjectVersion
	RestoreVersion model.ObjectVersion
}

// ObjectVersionRef identifies a version and its current object row.
type ObjectVersionRef struct {
	ObjectID  int64  `bun:"object_id"`
	VersionID string `bun:"version_id"`
	ContentID *int64 `bun:"content_id"`
}

type DeleteObjectVersionInput struct {
	BucketID  int64
	Key       string
	VersionID string
	Condition ObjectCondition
}

type StorageCleanupReservation struct {
	ContentID  int64
	Generation int64
	TaskID     *int64
}

type DeleteObjectVersionResult struct {
	DeletionID     int64
	ContentID      *int64
	StorageCleanup *StorageCleanupReservation
}

type DeleteDeletedObjectInput struct {
	BucketID              int64
	Key                   string
	DeleteMarkerVersionID string
}

type DeletedObjectVersionSnapshot struct {
	VersionID string
	ContentID *int64
}

type DeleteDeletedObjectResult struct {
	Key                   string
	DeleteMarkerVersionID string
	DataVersionsDeleted   int
	DeleteMarkersDeleted  int
	DeletedVersions       []DeletedObjectVersionSnapshot
	StorageCleanups       []StorageCleanupReservation
}

// ObjectCondition evaluates a locked version, or nil when the key has no
// current version. It must be pure because a transaction may be replayed.
type ObjectCondition func(*model.ObjectVersion) error

// ObjectRepository defines persistence operations for object identities and versions.
type ObjectRepository interface {
	GetContentFileSample(ctx context.Context, contentID int64) (*ContentFileSample, error)
	CreateVersionAndSetCurrent(ctx context.Context, version *model.ObjectVersion, conditions ...ObjectCondition) (objectID int64, err error)
	CreateVersionAndSetCurrentIfChanged(ctx context.Context, version *model.ObjectVersion) (ObjectVersionWriteResult, error)
	// CreateRestoredVersionAndSetCurrent creates a new current data version only
	// when the selected source still exists and the expected version is current.
	CreateRestoredVersionAndSetCurrent(ctx context.Context, version *model.ObjectVersion, sourceVersionID, expectedCurrentVersionID string) (objectID int64, err error)
	CreateDeleteMarkerAndSetCurrent(ctx context.Context, bucketID int64, key, versionID string, conditions ...ObjectCondition) (*model.ObjectVersion, error)
	DeleteMarkerVersion(ctx context.Context, bucketID int64, key, versionID string, conditions ...ObjectCondition) error
	DeleteObjectVersionPermanently(ctx context.Context, input DeleteObjectVersionInput) (DeleteObjectVersionResult, error)
	DeleteDeletedObjectPermanently(ctx context.Context, input DeleteDeletedObjectInput) (DeleteDeletedObjectResult, error)
	// ClearContentCachePresence records that a content payload no longer has
	// cached bytes on this node.
	ClearContentCachePresence(ctx context.Context, contentID int64) error
	// ReleaseContentCacheIfUnreferenced locks the content row, rechecks live
	// references, and invokes release before clearing cache presence in the
	// same transaction. The callback must be idempotent.
	ReleaseContentCacheIfUnreferenced(ctx context.Context, contentID int64, release func() error) (bool, error)
	// ContentIsUnreferenced reports whether any live object version still
	// points at the content.
	ContentIsUnreferenced(ctx context.Context, contentID int64) (bool, error)
	// RestoreCurrentDeleteMarkerStack is the admin trash restore path: it removes
	// the current delete marker stack until the latest data version becomes current,
	// unlike S3 versioned delete which removes only one specified delete marker.
	RestoreCurrentDeleteMarkerStack(ctx context.Context, bucketID int64, key, currentMarkerVersionID string) (*model.ObjectVersion, error)
	GetObjectByID(ctx context.Context, id int64) (*model.Object, error)
	GetObjectByBucketAndKey(ctx context.Context, bucketID int64, key string) (*model.Object, error)
	GetCurrentVersionByObjectID(ctx context.Context, objectID int64) (*model.ObjectVersion, error)
	GetCurrentVersionByBucketAndKey(ctx context.Context, bucketID int64, key string) (*model.ObjectVersion, error)
	GetVersionByID(ctx context.Context, versionID string) (*model.ObjectVersion, error)
	GetVersionByBucketKeyAndID(ctx context.Context, bucketID int64, key, versionID string) (*model.ObjectVersion, error)
	ListCurrentVersionsByBucket(ctx context.Context, bucketID int64, prefix, afterKey string, maxKeys int) ([]model.ObjectVersion, error)
	ListCurrentVersionsByBucketAtOrAfter(ctx context.Context, bucketID int64, prefix, fromKey string, maxKeys int) ([]model.ObjectVersion, error)
	ListVersionsByBucket(ctx context.Context, bucketID int64, prefix, keyMarker, versionIDMarker string, maxKeys int) ([]ObjectVersionListItem, error)
	ListVersionsByBucketAtOrAfter(ctx context.Context, bucketID int64, prefix, fromKey string, maxKeys int) ([]ObjectVersionListItem, error)
	ListVersionsByKey(ctx context.Context, bucketID int64, key, afterVersionID string, maxKeys int) ([]ObjectVersionListItem, error)
	ListRecoverableDeleteMarkers(ctx context.Context, bucketID int64, prefix, afterKey string, maxKeys int) ([]RecoverableDeleteMarker, error)
	// ListDeletionsByBucket returns deletion tombstones newest first; a
	// non-empty key restricts them to that key.
	ListDeletionsByBucket(ctx context.Context, bucketID int64, key string, limit, offset int) ([]model.ObjectDeletion, error)
	SetVersionCachePresence(ctx context.Context, versionID string, inCache bool) error
	// RecordContentCacheAccess advances LRU recency for one content payload
	// without changing whether its bytes are present.
	RecordContentCacheAccess(ctx context.Context, contentID int64, accessedAt time.Time) error
	// RecordContentCacheCommit marks a cache file present and advances its
	// recency in the same write.
	RecordContentCacheCommit(ctx context.Context, contentID int64, accessedAt time.Time) error
	OverviewSnapshot(ctx context.Context) (ObjectOverviewSnapshot, error)
	// CountByBucket returns the number of current objects in a bucket.
	CountByBucket(ctx context.Context, bucketID int64) (int64, error)
	// TotalSizeByBucket returns the sum of current object sizes in a bucket.
	TotalSizeByBucket(ctx context.Context, bucketID int64) (int64, error)
	// BucketStats returns object count and total size for a single bucket in a single query.
	BucketStats(ctx context.Context, bucketID int64) (BucketObjectStats, error)
	// AggregateByBucket returns object count and total size for all buckets in a single query.
	AggregateByBucket(ctx context.Context) (map[int64]BucketObjectStats, error)
}

type EnsureContentInput struct {
	BucketID        int64
	ContentSize     int64
	Checksum        string
	RequestedCopies int
	// Encryption is nil unless the bytes are an encrypted object.
	Encryption *ContentEncryption
}

// ContentEncryption describes the plaintext of encrypted content.
type ContentEncryption struct {
	PlaintextChecksum string
	PlaintextSize     int64
}

type BeginIngressStoreProgressInput struct {
	CopyID     int64
	Generation int64
	TaskID     int64
	Attempt    int
}

type RecordIngressStoreProgressInput struct {
	CopyID        int64
	Generation    int64
	TaskID        int64
	Attempt       int
	BytesUploaded int64
}

type StorageContentProvenance struct {
	Upload model.StorageContent
	Copies []model.StorageCopy
	// IngressCopy is the copy that performed the ingress transfer, when one
	// exists. Progress belongs to that transfer rather than to the content.
	IngressCopy *model.StorageCopy
}

type StorageDataSetSummary struct {
	ID                            int64                      `bun:"id"`
	BucketID                      int64                      `bun:"bucket_id"`
	BucketName                    string                     `bun:"bucket_name"`
	CopyIndex                     int                        `bun:"copy_index"`
	Generation                    int64                      `bun:"generation"`
	IsCurrent                     bool                       `bun:"is_current"`
	ReplacementHasLateServiceRisk bool                       `bun:"replacement_has_late_service_risk"`
	ProviderID                    types.OnChainID            `bun:"provider_id"`
	DataSetID                     *types.OnChainID           `bun:"data_set_id"`
	ClientDataSetID               *types.OnChainID           `bun:"client_data_set_id"`
	TxHash                        *string                    `bun:"tx_hash"`
	ConfirmedTxHash               *string                    `bun:"confirmed_tx_hash"`
	Status                        model.StorageDataSetStatus `bun:"status"`
	CreatedByContentID            *int64                     `bun:"created_by_content_id"`
	CommittedCopies               int64                      `bun:"committed_copies"`
	ReadableCopies                int64                      `bun:"readable_copies"`
	PhysicalBytes                 int64                      `bun:"physical_bytes"`
	ReferencedVersions            int64                      `bun:"referenced_versions"`
	CurrentVersions               int64                      `bun:"current_versions"`
	CreatedAt                     time.Time                  `bun:"created_at"`
	UpdatedAt                     time.Time                  `bun:"updated_at"`
}

type ReadableStorageCopy struct {
	ContentID      int64           `bun:"content_id"`
	PieceCID       string          `bun:"piece_cid"`
	CopyIndex      int             `bun:"copy_index"`
	ProviderID     types.OnChainID `bun:"provider_id"`
	DataSetID      types.OnChainID `bun:"data_set_id"`
	PieceID        types.OnChainID `bun:"piece_id"`
	TransferMethod string          `bun:"transfer_method"`
	RetrievalURL   string          `bun:"retrieval_url"`
}

type BucketStorageHealthSummary struct {
	BucketID                   int64 `bun:"bucket_id"`
	AbnormalDataSets           int   `bun:"abnormal_data_sets"`
	AffectedVersionsCapped     int
	AffectedVersionsCap        int
	AffectedVersionsExceedsCap bool
	LocalStatusNotReady        bool `bun:"local_status_not_ready"`
	ObservationMissing         bool `bun:"observation_missing"`
	ObservationStale           bool `bun:"observation_stale"`
	ObservationUnavailable     bool `bun:"observation_unavailable"`
	ObservationDegraded        bool `bun:"observation_degraded"`
	ObservationUnknown         bool `bun:"observation_unknown"`
	ReasonCodes                []observability.ReasonCode
	LastCheckedAt              *time.Time `bun:"last_checked_at"`
}

type BucketStorageHealthAffectedVersionsInput struct {
	BucketID        int64
	LocalDataSetID  int64
	Prefix          string
	Key             string
	KeyMarker       string
	VersionIDMarker string
	CreatedAtMarker time.Time
	StaleBefore     time.Time
	Limit           int
}

type BucketStorageHealthAffectedVersionPage struct {
	Versions            []BucketStorageHealthAffectedVersion
	HasMore             bool
	NextKeyMarker       string
	NextVersionIDMarker string
	NextCreatedAtMarker time.Time
}

type BucketStorageHealthAffectedVersion struct {
	Version                  model.ObjectVersion
	RiskDataSets             []BucketStorageHealthRiskDataSet
	ReadableAlternativeCount int
}

type BucketStorageHealthRiskDataSet struct {
	LocalDataSetID     int64                      `bun:"local_data_set_id"`
	BucketID           int64                      `bun:"bucket_id"`
	CopyIndex          int                        `bun:"copy_index"`
	ProviderID         types.OnChainID            `bun:"provider_id"`
	DataSetID          *types.OnChainID           `bun:"data_set_id"`
	ClientDataSetID    *types.OnChainID           `bun:"client_data_set_id"`
	LocalStatus        model.StorageDataSetStatus `bun:"local_status"`
	ObservationStatus  *observability.Status      `bun:"observation_status"`
	ObservationMissing bool                       `bun:"observation_missing"`
	ObservationStale   bool                       `bun:"observation_stale"`
	ReasonCodes        []observability.ReasonCode `bun:"reason_codes"`
	LastCheckedAt      *time.Time                 `bun:"last_checked_at"`
	LastError          *string                    `bun:"last_error"`
}

type StorageCleanupRepository interface {
	BindTask(ctx context.Context, contentID, generation, taskID int64) error
	TransferTaskOwner(ctx context.Context, contentID, generation, oldTaskID, newTaskID int64) error
	AuthorizeTask(ctx context.Context, contentID, generation, taskID int64) ([]model.StorageCleanupCopy, error)
	MarkCopyUnsupported(ctx context.Context, id int64, message string) error
	UploadHasObjectReferences(ctx context.Context, contentID int64) (bool, error)
	CleanupHasObjectReferences(ctx context.Context, contentID int64) (bool, error)
	// FinalizeContent deletes a cleaned-up content's current-state rows: its
	// cache record, its copies, and the content row. Ledgers keep theirs.
	FinalizeContent(ctx context.Context, contentID, generation, taskID int64) error
	ReauthorizeFailedCopies(ctx context.Context, contentID, generation, taskID int64) error
}

type StorageRemovalRepository interface {
	GetRemovalRequest(context.Context, string) (*storageremoval.Request, error)
	ListRemovalMembers(context.Context, string) ([]model.StorageCleanupCopy, error)
	ListRemovalSends(context.Context, string) ([]storageremoval.Send, error)
	ListRemovalBatchesForTasks(context.Context, []int64) ([]storageremoval.TaskBatch, error)
	JoinOrCreateCollecting(context.Context, JoinRemovalInput) (*storageremoval.Request, error)
	SealRemovalRequest(context.Context, SealRemovalInput) error
	DetachMembers(context.Context, RemovalMembersInput) error
	MarkMembersRemoved(context.Context, RemovalMembersInput) error
	MarkMemberFailed(context.Context, RemovalMembersInput) error
	AdmitRemovalSend(context.Context, AdmitRemovalSendInput) error
	RecordSendSubmission(context.Context, RemovalSendEvidenceInput) error
	RecordSendRefused(context.Context, RemovalSendEvidenceInput) error
	RecordSendUnsent(context.Context, RemovalSendEvidenceInput) error
	RecordSendReceipt(context.Context, RemovalSendEvidenceInput) error
	MarkRemovalReverted(context.Context, RemovalRequestInput) error
	MarkRemovalQueued(context.Context, RemovalQueuedInput) error
	MarkQueuedWithoutSend(context.Context, RemovalQueuedInput) error
	SettleRemovalRequest(context.Context, RemovalRequestInput) error
	AbandonRemovalRequest(context.Context, RemovalRequestInput) error
	SetRemovalAttention(context.Context, RemovalAttentionInput) error
	ClearRemovalAttention(context.Context, RemovalRequestInput) error
	TransferRemovalTaskOwner(context.Context, string, int64, int64) error
	AdoptLegacyCleanupCopy(context.Context, AdoptLegacyCleanupCopyInput) (*storageremoval.Request, error)
}

type EnsureDataSetBindingInput struct {
	BucketID           int64
	ProviderID         types.OnChainID
	CopyIndex          int
	CreatedByContentID int64
}

type MarkDataSetCreatingInput struct {
	ConfirmedTxHash string
	ID              int64
	TxHash          string
	StatusURL       string
	ClientDataSetID *types.OnChainID
}

type MarkDataSetReadyInput struct {
	TxHash          string
	ConfirmedTxHash string
	ID              int64
	DataSetID       types.OnChainID
	ClientDataSetID *types.OnChainID
}

type BackfillClientDataSetIDInput struct {
	ID              int64
	DataSetID       types.OnChainID
	ClientDataSetID types.OnChainID
}

type UploadCopyBindingInput struct {
	StorageDataSetID int64
	CopyIndex        int
	TransferMethod   model.StorageCopyTransferMethod
	ProviderID       types.OnChainID
}

// ReservePullRequestInput records one provider-side copy request before it is
// sent. AttemptID is the ledger row's identity and SourcePieceCID names the
// piece being fetched, which is not the same as the content's own CID.
type ReservePullRequestInput struct {
	CopyID     int64
	Generation int64
	TaskID     int64
	AttemptID  string
	// On-chain identity is optional at the type level because zero is a legal
	// value: the first piece of a data set is piece 0. Presence is nil-checked.
	SourceProviderID   *types.OnChainID
	SourceDataSetID    *types.OnChainID
	SourcePieceID      *types.OnChainID
	SourcePieceCID     string
	SourceRetrievalURL string
	ExtraDataHex       string
}

// StorageCopyID names the exact copy row to write. A task that was
// queued before the current data set generation took over must still land on
// the generation it actually stored to, so addressing is separate from the
// eligibility guards below.
//
// RequireEligibleCopy makes the write refuse a failed copy, a deleted object,
// or a copy that no longer matches, instead of reporting no rows. Coordinators
// that own one specific copy set it; ordinary upload stages stay idempotent.
type MarkUploadCopyPieceReadyInput struct {
	StorageCopyID       int64
	RequireEligibleCopy bool
	ContentID           int64
	CopyIndex           int
	PieceCID            string
	PieceID             *types.OnChainID
	RetrievalURL        string
	// PullAttemptID resolves the pull ledger row in the same transaction that
	// records the piece. Leaving it empty is how an ingress store settles, since
	// no request was sent to a source provider.
	PullAttemptID string
}

// MarkUploadCopyFailedInput names the copy that failed. Without the id the
// failure resolves through the replica slot, which after an activation is a
// different generation than the one the write was bound to: the failure would
// either land on the replacement's copy or update nothing at all, leaving the
// original stuck mid-transfer and holding retirement open.
type MarkUploadCopyFailedInput struct {
	StorageCopyID int64
	ContentID     int64
	CopyIndex     int
	LastError     string
	// PullAttemptID abandons the unresolved provider pull in the same
	// transaction as the copy failure. Empty means this was not a pull failure.
	PullAttemptID string
}

type BindReadableUploadInput struct {
	ContentID int64
	BucketID  int64
}

type BindReadableUploadForVersionInput struct {
	ContentID int64
	BucketID  int64
	VersionID string
}

type FinalizeUploadInput struct {
	ContentID int64
}

func NewFinalizeUploadInput(contentID int64) FinalizeUploadInput {
	return FinalizeUploadInput{ContentID: contentID}
}

type StorageContentRepository interface {
	GetContentSubject(ctx context.Context, id int64) (*StorageSubject, error)
	GetCopySubject(ctx context.Context, id int64) (*StorageSubject, error)
	GetDataSetSubject(ctx context.Context, id int64) (*StorageSubject, error)
	GetCommitSubject(ctx context.Context, requestID string) (*StorageSubject, error)
	EnsureContent(ctx context.Context, input EnsureContentInput) (*model.StorageContent, error)
	// ListOrphanedContents and DiscardOrphanedContent find and delete content
	// no object version has ever named, left by a write whose version
	// transaction never committed.
	ListOrphanedContents(ctx context.Context, createdBefore time.Time, afterID int64, limit int) ([]OrphanedContent, error)
	DiscardOrphanedContent(ctx context.Context, contentID int64, release func() error) (bool, error)
	GetByID(ctx context.Context, contentID int64) (*model.StorageContent, error)
	GetByIDs(ctx context.Context, contentIDs []int64) (map[int64]model.StorageContent, error)
	GetIngressCopy(ctx context.Context, contentID int64) (*model.StorageCopy, error)
	// ContentPipelineState derives pipeline position from the copy rows.
	ContentPipelineState(ctx context.Context, contentID int64) (model.ObjectState, error)
	BeginIngressStoreProgress(ctx context.Context, input BeginIngressStoreProgressInput) (*model.StorageCopy, error)
	RecordIngressStoreProgress(ctx context.Context, input RecordIngressStoreProgressInput) (*model.StorageCopy, error)
	GetUploadProvenance(ctx context.Context, contentID int64) (*StorageContentProvenance, error)
	ListCopies(ctx context.Context, contentID int64) ([]model.StorageCopy, error)
	CountCurrentGenerationCopySlots(ctx context.Context, contentID int64) (int, error)
	ListReadableCommittedCopies(ctx context.Context, contentID int64) ([]ReadableStorageCopy, error)
	IsPendingReplacementCopy(ctx context.Context, copyID int64) (bool, error)
	HasReadableCommittedCopy(ctx context.Context, contentID int64) (bool, error)
	ListBucketStorageHealthSummaries(ctx context.Context, bucketID int64, staleBefore time.Time, affectedVersionCap int) ([]BucketStorageHealthSummary, error)
	ListBucketStorageHealthAffectedVersions(ctx context.Context, input BucketStorageHealthAffectedVersionsInput) (BucketStorageHealthAffectedVersionPage, error)
	ListDataSetBindings(ctx context.Context, bucketID int64) ([]model.StorageDataSet, error)
	ListReadyBucketProviderIDs(ctx context.Context) ([]string, error)
	ListDataSetSummaries(ctx context.Context, bucketID int64) ([]StorageDataSetSummary, error)
	// PendingUploadPlansForReplica finds replacement waits for the frozen
	// copy policy that includes this slot. The caller wakes them through TaskService.
	PendingUploadPlansForReplica(ctx context.Context, bucketID int64, copyIndex int) ([]int64, error)
	GetDataSetBindingByID(ctx context.Context, id int64) (*model.StorageDataSet, error)
	GetDataSetBindingByCopyIndex(ctx context.Context, bucketID int64, copyIndex int) (*model.StorageDataSet, error)
	EnsureDataSetBinding(ctx context.Context, input EnsureDataSetBindingInput) (*model.StorageDataSet, error)
	ProviderDataSetLoads(context.Context, []types.OnChainID) (map[string]int, error)
	MarkDataSetCreating(ctx context.Context, input MarkDataSetCreatingInput) error
	RecordDataSetCreationError(ctx context.Context, id, taskID int64, message string) error
	RecordDataSetCreationRejection(ctx context.Context, id, ensureTaskID int64, evidence model.DataSetCreationRejection) error
	ListDataSetCreationRejections(ctx context.Context, since time.Time) ([]model.StorageDataSet, error)
	ListReleasableRefusedDataSets(ctx context.Context, bucketID int64) ([]model.StorageDataSet, error)
	ReleaseRefusedDataSetSlot(ctx context.Context, id int64) error
	// RecordDataSetClientID ties a generation to the client data set ID of its
	// create request before sending, under the expected ensure fence. The ID
	// never changes later. A refusal recorded for an earlier send is dropped.
	RecordDataSetClientID(ctx context.Context, id, ensureTaskID int64, clientDataSetID types.OnChainID) error
	MarkDataSetReady(ctx context.Context, input MarkDataSetReadyInput) error
	BackfillClientDataSetID(ctx context.Context, input BackfillClientDataSetIDInput) error
	MarkDataSetDraining(ctx context.Context, id int64, lastError string) error
	LockForCopyCreation(ctx context.Context, contentID int64) (*model.StorageContent, error)
	CreateUploadCopiesForBindings(ctx context.Context, contentID int64, copies []UploadCopyBindingInput) error
	GetUploadCopy(ctx context.Context, contentID int64, copyIndex int) (*model.StorageCopy, error)
	GetUploadCopyByID(ctx context.Context, id int64) (*model.StorageCopy, error)
	GetLiveVersionForUpload(ctx context.Context, contentID int64) (*model.ObjectVersion, error)
	ListIncompleteCopiesForDataSet(ctx context.Context, storageDataSetID int64) ([]model.StorageCopy, error)
	ListInFlightCopiesForDataSet(ctx context.Context, storageDataSetID int64) ([]model.StorageCopy, error)
	BindDataSetEnsureTask(ctx context.Context, dataSetID, taskID int64) error
	TransferEnsureTaskOwner(ctx context.Context, dataSetID, generation, oldTaskID, newTaskID int64) error
	// DataSetCreationStopped includes local sources whose replacement revoked
	// creation even though they still own the slot.
	DataSetCreationStopped(ctx context.Context, id int64) (bool, error)
	AuthorizeDataSetEnsureTask(ctx context.Context, dataSetID, taskID int64) (*model.StorageDataSet, error)
	CompleteDataSetEnsureTask(ctx context.Context, dataSetID, taskID int64) error
	NextCopyWorkGeneration(ctx context.Context, copyID int64) (int64, error)
	BindCopyTask(ctx context.Context, copyID, generation, taskID int64) error
	TransferCopyTaskOwner(ctx context.Context, copyID, generation, oldTaskID, newTaskID int64) error
	AuthorizeCopyTask(ctx context.Context, copyID, generation, taskID, claimGeneration int64) (*model.StorageCopy, error)
	ReservePullRequest(ctx context.Context, input ReservePullRequestInput) error
	RecordPullCompletion(ctx context.Context, input ReservePullRequestInput) error
	GetPullAttempt(ctx context.Context, attemptID string, contentID, storageDataSetID int64) (*storagepull.Attempt, error)
	GetUnresolvedPullAttempt(ctx context.Context, contentID, storageDataSetID int64) (*storagepull.Attempt, error)
	CopyRetryStates(ctx context.Context, copyIDs []int64) (map[int64]CopyRetryState, error)
	RetryFailedCopy(ctx context.Context, copyID int64) (*model.StorageCopy, error)
	ResumeFailedStoreCopy(ctx context.Context, input ResumeFailedStoreCopyInput) error
	GetLastAbandonedPullAttempt(ctx context.Context, contentID, storageDataSetID int64) (*storagepull.Attempt, error)
	SetCopyCacheRestore(ctx context.Context, copyID, generation, taskID int64, pullAttemptID, lastError string) error
	AbandonMigrationPull(ctx context.Context, copyID, generation, taskID int64, pullAttemptID string) error
	PromotePendingIngress(ctx context.Context, contentID int64) (*model.StorageCopy, error)
	ReopenFailedIngressForPull(ctx context.Context, contentID int64) ([]model.StorageCopy, error)
	ReplaceCopyTask(ctx context.Context, copyID, generation, taskID, nextGeneration, nextTaskID int64) error
	CompleteCopyTask(ctx context.Context, copyID, generation, taskID int64) error
	NextDataSetRetirementGeneration(ctx context.Context, dataSetID int64) (int64, error)
	BindDataSetRetirementTask(ctx context.Context, dataSetID, generation, taskID int64) error
	TransferRetireTaskOwner(ctx context.Context, dataSetID, generation, oldTaskID, newTaskID int64) error
	AuthorizeDataSetRetirementTask(ctx context.Context, dataSetID, generation, taskID int64) (*model.StorageDataSet, error)
	CompleteDataSetRetirementTask(ctx context.Context, dataSetID, generation, taskID int64) error
	// GetUploadCopyForDataSet addresses one concrete data set generation.
	GetUploadCopyForDataSet(ctx context.Context, contentID, storageDataSetID int64) (*model.StorageCopy, error)
	NextFinalizableCopyForDataSet(ctx context.Context, storageDataSetID int64) (*model.StorageCopy, error)
	MarkUploadCopyPieceReady(ctx context.Context, input MarkUploadCopyPieceReadyInput) error
	ReopenFailedUploadCopy(ctx context.Context, copyID int64) error
	// Commit requests. Every mutation names the request's task; see
	// storage_commit_repo.go for the lifecycle.
	JoinCollectingCommitRequest(ctx context.Context, input JoinCommitRequestInput) (string, int, error)
	CreateCollectingCommitRequest(ctx context.Context, input CreateCommitRequestInput) error
	GetCommitRequest(ctx context.Context, requestID string) (*storagecommit.Request, error)
	TransferCommitTaskOwner(ctx context.Context, requestID string, oldTaskID, newTaskID int64) error
	ListCommitRequestPieces(ctx context.Context, requestID string) ([]storagecommit.RequestPiece, error)
	ListCommitRequestMembers(ctx context.Context, requestID string) ([]CommitRequestMember, error)
	CommitQueueState(ctx context.Context, storageDataSetID int64, now time.Time) (CommitQueueState, error)
	SealCommitRequest(ctx context.Context, input SealCommitRequestInput) ([]int64, error)
	BeginCommitSubmission(ctx context.Context, input BeginCommitSubmissionInput) error
	RecordCommitResend(ctx context.Context, input CommitSendInput) error
	RecordCommitSubmission(ctx context.Context, input CommitSubmissionInput) error
	RecordCommitSubmitFailure(ctx context.Context, input CommitSubmitFailureInput) error
	ReturnCommitRequestToReady(ctx context.Context, input ReturnCommitRequestInput) error
	DropCommitEvidence(ctx context.Context, requestID string, taskID int64, lastError string, now time.Time) error
	MarkCommitRequestAttention(ctx context.Context, requestID string, taskID int64, code storagecommit.AttentionCode, now time.Time) error
	ConfirmCommitRequest(ctx context.Context, input ConfirmCommitRequestInput) ([]model.StorageCopy, error)
	AbandonCommitRequest(ctx context.Context, input AbandonCommitRequestInput) ([]model.StorageCopy, error)
	ReturnCommitMembersToTransfer(ctx context.Context, requestID string, taskID int64, copyIDs []int64, now time.Time) error
	WakeCommitRequestTask(ctx context.Context, requestID string) error
	WakeCollectingCommitTask(ctx context.Context, requestID string) error
	HasCacheDependentCommitMembers(ctx context.Context, requestID string) (bool, error)
	WakeCacheDependentCommitTasks(ctx context.Context) error
	RequestCommitSeal(ctx context.Context, requestID string) (*storagecommit.Request, error)
	ListCommitBatches(ctx context.Context, filter CommitBatchFilter) ([]CommitBatch, error)
	GetCommitBatch(ctx context.Context, requestID string) (*CommitBatch, error)
	ListCommitBatchMembers(ctx context.Context, requestID string) ([]CommitBatchMember, error)
	ReleaseMemberTransfer(ctx context.Context, input ReleaseMemberTransferInput) error
	// CountCommitBacklog counts the copies transferred to a data set that wait
	// for a request that has not been sent.
	CountCommitBacklog(ctx context.Context, storageDataSetID int64) (int, error)
	ListCommitAttention(ctx context.Context, limit int) ([]storagecommit.AttentionRecord, error)
	ListCommitAttentionForTasks(ctx context.Context, taskIDs []int64) ([]storagecommit.AttentionRecord, error)
	CountStoppedCommitAttentionByDataSet(ctx context.Context) (map[int64]int64, error)
	MarkUploadCopyFailed(ctx context.Context, input MarkUploadCopyFailedInput) error
	BindReadableUploadForContent(ctx context.Context, input BindReadableUploadInput) ([]ObjectVersionRef, error)
	BindReadableUploadForVersion(ctx context.Context, input BindReadableUploadForVersionInput) ([]ObjectVersionRef, error)
	FinalizeUploadIfTargetCopiesMet(ctx context.Context, input FinalizeUploadInput) (bool, []ObjectVersionRef, error)
}

// BucketObjectStats holds aggregate object metrics for a single bucket.
type BucketObjectStats struct {
	Count     int64 `bun:"count"`
	TotalSize int64 `bun:"total_size"`
}

// BucketACLSnapshot holds the minimal bucket fields needed for ACL owner scans.
type BucketACLSnapshot struct {
	Name   string             `bun:"name"`
	Status model.BucketStatus `bun:"status"`
	ACL    []byte             `bun:"acl"`
}

// StorageReplacementRepository owns operator-approved provider replacement:
// its state machine, the bounded migration cursor, and the retirement safety
// gate. Every state change is a compare-and-set so a superseded or stale caller
// is refused rather than silently applied.
type StorageReplacementRepository interface {
	// SourceEligibility shares local admission with presentation and authorization;
	// its boolean distinguishes a source without a ready remote service.
	SourceEligibility(ctx context.Context, dataSetID int64) (*model.StorageDataSet, bool, error)
	// Preflight snapshots the source and unresolved targets for authorization.
	Preflight(ctx context.Context, dataSetID int64) (*ReplacementPreflight, error)
	// RetryEligibility is read-only; Retry rechecks the same target admission.
	RetryEligibility(ctx context.Context, replacementID int64) error
	GetReplacementSubject(ctx context.Context, id int64) (*ReplacementSubject, error)
	// Authorize records one confirmed replacement, creates the target data set
	// generation, and supersedes eligible stopped predecessors. The caller must
	// enqueue and bind the new and unscheduled predecessor coordinators in the same transaction.
	Authorize(ctx context.Context, input AuthorizeReplacementInput) (*storagereplacement.Replacement, bool, error)
	// Retry resumes failed or cleanup-attention work on the same approved
	// target. Choosing a different provider requires a new authorization.
	Retry(ctx context.Context, input RetryReplacementInput) (*storagereplacement.Replacement, error)
	BindTask(ctx context.Context, replacementID, generation, taskID int64) error
	TransferTaskOwner(ctx context.Context, replacementID, generation, oldTaskID, newTaskID int64) error
	ResumeCoordinatorTask(ctx context.Context, replacementID, generation, oldTaskID, newTaskID int64) error
	PrepareCoordinatorRetry(ctx context.Context, replacementID, generation, taskID int64) (*model.StorageDataSet, error)
	MarkInitializationFailed(ctx context.Context, replacementID, generation, taskID, childID int64, message string) error
	EnsureTaskReplacement(ctx context.Context, taskID int64) (*storagereplacement.Replacement, error)
	AuthorizeTask(ctx context.Context, replacementID, generation, taskID int64) (*storagereplacement.Replacement, error)
	CompleteTask(ctx context.Context, replacementID, generation, taskID int64) error

	GetByID(ctx context.Context, id int64) (*storagereplacement.Replacement, error)
	GetByClientRequestID(ctx context.Context, bucketID int64, clientRequestID string) (*storagereplacement.Replacement, error)
	ListForBucket(ctx context.Context, bucketID int64, limit int) ([]storagereplacement.Replacement, error)
	// ListUnscheduledSuperseded returns predecessors fenced by this confirmation.
	// The caller must enqueue and bind their cleanup coordinators in the same transaction.
	ListUnscheduledSuperseded(ctx context.Context, successorID int64) ([]storagereplacement.Replacement, error)
	GetActiveForDataSet(ctx context.Context, dataSetID int64) (*storagereplacement.Replacement, error)
	// HasInProgressForDataSet reports whether recovery must leave this data set
	// alone. Operator-paused failed or attention work does not count as actively
	// progressing, so a stuck slot can still repair in place; its replacement
	// identity remains reserved until retry, supersession, or completion.
	HasInProgressForDataSet(ctx context.Context, dataSetID int64) (bool, error)
	ListActive(ctx context.Context, afterID int64, limit int) ([]storagereplacement.Replacement, error)

	// Activate makes the ready target current and retires or drains the source
	// under the coordinator's generation and domain fence. The caller protects
	// settlement with its engine claim; row count is independent of bucket history.
	Activate(ctx context.Context, replacementID, generation, taskID int64) error
	SeedMigrationBatch(ctx context.Context, replacementID int64, limit int) (inserted int, done bool, err error)
	LockCoordinatorProgress(ctx context.Context, replacementID, generation, taskID int64) (*storagereplacement.Replacement, error)
	LockCoordinatorTask(ctx context.Context, replacementID, generation, taskID int64) (*storagereplacement.Replacement, error)
	ListPendingReplacementItemsAfter(ctx context.Context, replacementID, afterID int64, limit int) ([]storagereplacement.Item, error)
	AcquireItemsForCoordinator(ctx context.Context, replacementID, generation, taskID, afterID int64, limit int) (ReplacementItemBatch, error)
	NextPendingReplacementItem(ctx context.Context, replacementID int64) (*storagereplacement.Item, error)
	MarkReplacementItemCopied(ctx context.Context, replacementID, itemID, targetCopyID int64) error
	MarkReplacementItemCancelled(ctx context.Context, replacementID, itemID int64) error
	MarkReplacementItemAttention(ctx context.Context, replacementID, itemID int64, lastError string) error
	ReplacementExecution(ctx context.Context, replacementID int64) (storagereplacement.ExecutionSnapshot, error)
	ReplacementProgresses(ctx context.Context, replacementIDs []int64) (map[int64]storagereplacement.ProgressSnapshot, error)
	AcquireItem(ctx context.Context, input AcquireReplacementItemInput) (*ReplacementItemSnapshot, error)
	InspectItem(ctx context.Context, input AcquireReplacementItemInput) (*ReplacementItemSnapshot, error)
	AttachTargetCopy(ctx context.Context, input AttachReplacementTargetCopyInput) (*model.StorageCopy, error)

	MarkMigrating(ctx context.Context, replacementID int64) error
	MarkWaiting(ctx context.Context, replacementID int64, reason storagereplacement.WaitReason) error
	// MarkFailed revalidates durable target refusal under the same lock as ready
	// binding; a stale refusal returns ErrConflict and must be reevaluated.
	MarkFailed(ctx context.Context, replacementID int64, reason *storagereplacement.FailureReason, lastError string) error
	MarkCleanupAttention(ctx context.Context, replacementID int64, lastError string) error
	FailForEngineTask(ctx context.Context, taskID int64, lastError string) error
	BeginRetirement(ctx context.Context, replacementID int64) error
	BeginTerminationAttempt(ctx context.Context, input BeginTerminationAttemptInput) (*storagereplacement.TerminationAttempt, error)
	RecordTerminationEvidence(ctx context.Context, input RecordTerminationEvidenceInput) error
	RecordTerminationUnsent(ctx context.Context, input RecordTerminationEvidenceInput) error
	ListTerminationAttempts(ctx context.Context, replacementIDs []int64) ([]storagereplacement.TerminationAttempt, error)
	CompleteAbandonedTargetTermination(ctx context.Context, replacementID int64) error
	// EvaluateRetirementGate reports every blocker by name so the API and UI can
	// explain why a source is still held.
	EvaluateRetirementGate(ctx context.Context, replacementID int64, observedEpoch *int64) (RetirementGate, error)
	// CompleteRetirement re-runs the whole gate inside its own transaction and
	// refuses premature completion even when called outside the worker.
	CompleteRetirement(ctx context.Context, replacementID, observedEpoch int64) error
	// AbandonUncreatedCopiesBatch transfers live, frozen slot obligations only
	// after activation and under the coordinator fence. The caller must protect
	// the transaction with its current engine claim.
	AbandonUncreatedCopiesBatch(ctx context.Context, replacementID, generation, taskID int64, limit int) (bool, error)
	// HandOverSourceWritesBatch moves unsigned writes still bound to an
	// activated remote source to the target under the coordinator fence and
	// returns target copies for scheduling. The caller must protect the
	// transaction with its current engine claim.
	HandOverSourceWritesBatch(ctx context.Context, replacementID, generation, taskID int64, limit int) ([]model.StorageCopy, bool, error)
	HasUnsignedSourceWrites(ctx context.Context, sourceDataSetID int64) (bool, error)
	// CompleteWithoutRemoteSource rechecks readable coverage and settled old
	// work under the coordinator fence; the caller protects its engine claim.
	// No remote termination evidence is required.
	CompleteWithoutRemoteSource(ctx context.Context, replacementID, generation, taskID int64) error

	// CountAbandonedTargetSoleCopies counts the copies that only the target a
	// later confirmation replaced still holds. CompleteAbandonedTargetTermination
	// refuses to retire that target while any remain.
	CountAbandonedTargetSoleCopies(ctx context.Context, targetDataSetID int64) (int, error)
}

// AuthorizeReplacementInput is one operator confirmation.
type AuthorizeReplacementInput struct {
	BucketID             int64
	SourceDataSetID      int64
	SelectionMode        storagereplacement.SelectionMode
	TargetProviderID     types.OnChainID
	ClientRequestID      string
	PriceListFingerprint string
	Preflight            *ReplacementPreflight
}

// ReplacementPreflight freezes the local identities checked outside the transaction.
type ReplacementPreflight struct {
	Source  model.StorageDataSet
	Targets []ReplacementTargetCheck
}

// ReplacementTargetCheck couples the unresolved target identity with its replacement fence.
type ReplacementTargetCheck struct {
	Replacement storagereplacement.Replacement
	DataSet     model.StorageDataSet
}

type RetryReplacementInput struct {
	ReplacementID int64
}

type AcquireReplacementItemInput struct {
	ReplacementID int64
	ItemID        int64
}

// ReplacementItemSnapshot is the consistent view one migration item needs.
type ReplacementItemSnapshot struct {
	Replacement storagereplacement.Replacement
	Item        storagereplacement.Item
	Source      model.StorageDataSet
	Target      model.StorageDataSet
	Upload      model.StorageContent
	Version     model.ObjectVersion
}

type ReplacementItemBatch struct {
	Items      []ReplacementItemSnapshot
	LastItemID int64
	Scanned    int
}

type AttachReplacementTargetCopyInput struct {
	ReplacementID int64
	ItemID        int64
	ContentID     int64
}

type RecordTerminationEvidenceInput struct {
	// RestoreRelay retains the prior relay when a successor proves its wallet sent nothing.
	RestoreRelay    *storagereplacement.TerminationAttempt
	ReplacementID   int64
	DataSetID       int64
	Generation      int64
	TaskID          int64
	Role            storagereplacement.TerminationRole
	AttemptNo       int64
	TxHash          string
	ConfirmedTxHash string
	ReceiptStatus   *uint64
	Epoch           *int64
}

type BeginTerminationAttemptInput struct {
	ReplacementID     int64
	DataSetID         int64
	Generation        int64
	TaskID            int64
	Role              storagereplacement.TerminationRole
	AttemptNo         int64
	PreviousAttemptNo int64
	// ResumeUnresolved lets a successor take over the latest attempt while it
	// holds no transaction evidence, which only an operator's Retry authorizes
	// after the attempt's relayed request stayed unresolved.
	ResumeUnresolved bool
	AttemptedAt      time.Time
}

// RetirementGate reports each safety predicate separately so a recoverable
// block can wait while a structural one raises operator attention.
type RetirementGate struct {
	CoverageGaps     int
	SourceWrites     int
	ActiveAttempts   int
	WaitingItems     int
	SlotOwned        bool
	EpochReached     bool
	TerminationEpoch *int64
	// Blockers names the failing predicates in evaluation order.
	Blockers []string
}

// Passed reports whether every predicate is satisfied.
func (g RetirementGate) Passed() bool { return len(g.Blockers) == 0 }

// TaskClaimFilter excludes tasks that cannot be admitted by the local engine.
type TaskClaimFilter struct {
	ExcludedTypes   []string
	ExcludedTaskIDs []int64
}

// TaskRepository defines persistence operations for Task entities.
type TaskRepository interface {
	Enqueue(ctx context.Context, task *model.Task) (*model.Task, bool, error)
	GetByID(ctx context.Context, id int64) (*model.Task, error)
	GetForUpdate(ctx context.Context, id int64) (*model.Task, error)
	GetDirectSuccessor(ctx context.Context, id int64) (*model.Task, error)
	SupersedeTerminal(ctx context.Context, id int64) error
	LatestForSubject(ctx context.Context, subjectType, subjectKey string, types ...model.TaskType) (*model.Task, error)
	LatestForSubjects(ctx context.Context, subjectType string, subjectKeys []string, types ...model.TaskType) (map[string]model.Task, error)
	ListCurrentFailedForSubject(ctx context.Context, subjectType, subjectKey string, beforeID int64, limit int, types ...model.TaskType) (TaskPage, error)
	ListHistory(ctx context.Context, anchorID, beforeID int64, limit int) (TaskPage, error)
	AppendEvent(ctx context.Context, taskID int64, eventType string, details json.RawMessage) error
	ListEvents(ctx context.Context, taskID, beforeID int64, limit int) ([]model.TaskEvent, error)
	ObserveOperation(ctx context.Context, id, generation int64, key string) (time.Time, error)
	AdmitEffect(ctx context.Context, id, generation int64, key string, checkpoint json.RawMessage) error
	ResolveOperation(ctx context.Context, id, generation int64, key string) error
	GetByIdentity(ctx context.Context, taskType model.TaskType, subjectType, subjectKey string, generation int64) (*model.Task, error)
	PreviousStoreCheckpoints(ctx context.Context, copyID, taskID int64) ([]model.Task, error)
	ClaimNext(ctx context.Context, leaseDuration time.Duration, filter TaskClaimFilter) (*model.Task, error)
	RenewLease(ctx context.Context, id, generation int64, leaseDuration time.Duration) (time.Time, error)
	WriteCheckpoint(ctx context.Context, id, generation int64, checkpoint json.RawMessage) error
	ValidateClaim(ctx context.Context, id, generation int64) error
	MarkWorkStarted(ctx context.Context, id, generation int64, startedAt time.Time) error
	Settle(ctx context.Context, id, generation int64, transition TaskTransition) error
	ShortenLease(ctx context.Context, id, generation int64, duration time.Duration) error
	WakePending(ctx context.Context, ids []int64) (int, error)
	WakePendingOfTypes(ctx context.Context, ids []int64, types []model.TaskType, skipWaitReasons []string) (int, error)
	AcknowledgeFailed(ctx context.Context, id int64) error
	AcknowledgeFailedForSubject(ctx context.Context, subjectType, subjectKey string) (int, error)
	// AcknowledgeFailedMatching acknowledges every unacknowledged failure the filter
	// covers and reports how many it acknowledged.
	AcknowledgeFailedMatching(ctx context.Context, filter TaskAcknowledgeFilter) (int, error)
	// CountFailedMatching reports how many failures the same filter covers, so a
	// bulk confirmation can be previewed before it is confirmed.
	CountFailedMatching(ctx context.Context, filter TaskAcknowledgeFilter) (int, error)
	List(ctx context.Context, filter TaskListFilter) (TaskPage, error)
	CountByScope(ctx context.Context, scope TaskScope) ([]TaskStatusCount, error)
	CountUnacknowledgedFailed(ctx context.Context) (int64, error)
	CountOverviewActivePipeline(ctx context.Context) ([]TaskPipelineCount, error)
}

type TaskScheduleRepository interface {
	Ensure(ctx context.Context, key string, nextRunAt time.Time) error
	GetForUpdate(ctx context.Context, key string) (*model.TaskSchedule, error)
	GetByTaskID(ctx context.Context, taskID int64) (*model.TaskSchedule, error)
	ListDue(ctx context.Context, now time.Time) ([]model.TaskSchedule, error)
	SetHead(ctx context.Context, key string, expectedGeneration, generation int64, expectedTaskID, taskID *int64, nextRunAt time.Time) error
	ScheduleNext(ctx context.Context, key string, taskID int64, nextRunAt time.Time) error
}

type TaskTransition struct {
	Observation        *TaskObservationPatch
	WorkStartedAt      *time.Time
	ClearWorkStartedAt bool
	Status             model.TaskStatus
	ResumeMode         model.TaskResumeMode
	AvailableAt        time.Time
	WaitReason         *string
	FailureReason      *string
	LastError          *string
	StatusMessage      *string
	IncrementRetry     bool
}

// TaskObservationPatch changes only the observation state. A nil State clears it.
type TaskObservationPatch struct {
	State *model.TaskObservation
}

// TaskAcknowledgeFilter selects the failures one bulk confirmation covers. The
// cutoff is what the operator saw: failures recorded after it stay visible.
type TaskAcknowledgeFilter struct {
	Type         model.TaskType
	FailedBefore time.Time
}

type TaskScope string

const (
	TaskScopeWork    TaskScope = "work"
	TaskScopeHistory TaskScope = "history"
)

func (s TaskScope) Valid() bool {
	//exhaustive:enforce
	switch s {
	case "", TaskScopeWork, TaskScopeHistory:
		return true
	default:
		return false
	}
}

type TaskListFilter struct {
	Scope        TaskScope
	Type         model.TaskType
	Status       model.TaskStatus
	Acknowledged *bool
	BeforeID     int64
	Limit        int
}

type TaskPage struct {
	Tasks        []model.Task
	NextBeforeID int64
}

type WalletOperationRepository interface {
	GetOperationSubject(ctx context.Context, id int64) (*model.WalletOperation, error)
	CreateOrGet(ctx context.Context, input CreateWalletOperationInput) (*model.WalletOperation, bool, error)
	GetByID(ctx context.Context, id int64) (*model.WalletOperation, error)
	BindTask(ctx context.Context, id, taskID int64) error
	TransferTaskOwner(ctx context.Context, id, oldTaskID, newTaskID int64) error
	ReopenUnsentForRetry(ctx context.Context, id, oldTaskID, newTaskID int64) error
	MarkBroadcastAttempted(ctx context.Context, id, taskID int64) error
	MarkSubmitted(ctx context.Context, id, taskID int64, txHash string) error
	RecordSubmission(ctx context.Context, id, taskID int64, txHash string, signedTransaction []byte, lastError string) error
	RecordConfirmationError(ctx context.Context, id, taskID int64, lastError string) error
	MarkConfirmed(ctx context.Context, id, taskID int64, txHash string) error
	MarkConfirmedWithoutTransaction(ctx context.Context, id, taskID int64) error
	MarkFailed(ctx context.Context, id, taskID int64, lastError string) error
	MarkUnknown(ctx context.Context, id, taskID int64, lastError string) error
	MarkSubmissionUnknown(ctx context.Context, id, taskID int64, lastError string) error
	ListRecent(ctx context.Context, limit int) ([]model.WalletOperation, error)
}

type ObservabilityRepository interface {
	GetProviderSubject(ctx context.Context, id types.OnChainID) (*ProviderSubject, error)
	// RecordApprovedProviders and RecordEndorsedProviders return the collection
	// time the stored tier snapshot carries after the write.
	RecordApprovedProviders(context.Context, time.Time, []types.OnChainID) (time.Time, error)
	RecordEndorsedProviders(context.Context, time.Time, []types.OnChainID) (time.Time, error)
	ProviderProfiles(context.Context, []types.OnChainID) (map[string]observability.ProviderProfile, error)
	GetProviderTierSnapshot(context.Context, string) (*observability.ProviderTierSnapshot, error)
	UpsertProviderObservation(context.Context, time.Time, observability.ProviderState) error
	OverviewStorageStates(ctx context.Context) ([]model.StorageDataSet, []observability.ProviderState, []observability.DataSetState, *time.Time, *time.Time, error)
	ReplaceProviderStates(ctx context.Context, checkedAt time.Time, states []observability.ProviderState) error
	ListProviderStates(ctx context.Context, opts observability.ListOptions) (observability.ProviderStatePage, error)
	ReplaceDataSetStates(ctx context.Context, checkedAt time.Time, states []observability.DataSetState) error
	ListDataSetStates(ctx context.Context, opts observability.ListOptions) (observability.DataSetStatePage, error)
	GetDataSetStatesByLocalIDs(ctx context.Context, localIDs []int64) (map[int64]observability.DataSetState, error)
}

type ProviderUploadSpeedRepository interface {
	Begin(context.Context, string, string, int64) error
	TransferTaskOwner(context.Context, int64, int64) error
	BeginIfDue(context.Context, string, string, int64, time.Time, []string) error
	Finish(context.Context, string, int64, providerbenchmark.State, int64, int64, int64, string) error
	FailActiveTask(context.Context, int64, string) error
	Get(context.Context, string) (*providerbenchmark.Result, error)
	ListByProviderIDs(context.Context, []string) (map[string]providerbenchmark.Result, error)
	ListLastSuccessByProviderURLs(context.Context, map[string]string) (map[string]providerbenchmark.SuccessfulMeasurement, error)
}

type CreateWalletOperationInput struct {
	Type            model.WalletOperationType
	ClientRequestID string
	Amount          string
}

// TaskStatusCount holds a task count grouped by type and status.
type TaskStatusCount struct {
	Type   string `bun:"type"`
	Status string `bun:"status"`
	Count  int64  `bun:"count"`
}

type TaskPipelineCount struct {
	Pipeline string `bun:"pipeline"`
	Status   string `bun:"status"`
	Count    int64  `bun:"count"`
}

// ObjectStateAggregate holds object count and total size grouped by state.
type ObjectStateAggregate struct {
	State     string `bun:"state"`
	Count     int64  `bun:"count"`
	TotalSize int64  `bun:"total_size"`
}

type ObjectAttentionCount struct {
	NeedsAttention int64 `bun:"needs_attention"`
	Unavailable    int64 `bun:"unavailable"`
}

type ObjectOverviewSnapshot struct {
	States    []ObjectStateAggregate
	Attention ObjectAttentionCount
}

// BucketStatusCount holds a bucket count grouped by status.
type BucketStatusCount struct {
	Status string `bun:"status"`
	Count  int64  `bun:"count"`
}

// MultipartUploadRepository defines persistence operations for multipart upload entities.
type MultipartUploadRepository interface {
	Create(ctx context.Context, upload *model.MultipartUpload) error
	GetByUploadID(ctx context.Context, uploadID string) (*model.MultipartUpload, error)
	ListFirstPartsOfInitiatedUploads(ctx context.Context, afterUploadID string, limit int) ([]model.MultipartPart, error)
	ListByBucket(ctx context.Context, bucketID int64, prefix, keyMarker, contentIDMarker string, maxUploads int) ([]model.MultipartUpload, error)
	// CountActiveByBucket returns initiated/completing multipart uploads for the given bucket.
	CountActiveByBucket(ctx context.Context, bucketID int64) (int64, error)
	// SetStatus atomically transitions status using CAS (compare-and-swap) to prevent races.
	SetStatus(ctx context.Context, contentID string, from, to model.MultipartStatus) error
	// ReleaseInterruptedCompletions returns uploads left completing by a stopped
	// process to initiated. It must run before the process accepts requests.
	ReleaseInterruptedCompletions(ctx context.Context) (int64, error)
	Delete(ctx context.Context, contentID string) error

	// Part operations
	CreatePart(ctx context.Context, part *model.MultipartPart) error
	GetParts(ctx context.Context, contentID string, partNumberMarker, maxParts int) ([]model.MultipartPart, error)
	GetPartsByNumbers(ctx context.Context, contentID string, numbers []int) ([]model.MultipartPart, error)
	// DeletePartsExcept removes the parts a completion did not assemble.
	DeletePartsExcept(ctx context.Context, uploadID string, keep []int) error
	DeleteParts(ctx context.Context, contentID string) error
}
