package model

import (
	"context"
	"encoding/json"
	"math/bits"
	"time"

	"github.com/strahe/synaps3/internal/types"
	"github.com/uptrace/bun"
)

// UploadProgressPercent returns a byte-based integer percent when the total is known.
func UploadProgressPercent(uploaded, total int64) *int {
	if total <= 0 {
		return nil
	}
	if uploaded < 0 {
		uploaded = 0
	}
	if uploaded > total {
		uploaded = total
	}
	hi, lo := bits.Mul64(uint64(uploaded), 100)
	value64, _ := bits.Div64(hi, lo, uint64(total))
	value := int(value64)
	return &value
}

// StorageDataSetStatus has no failed value: a failed creation is recorded by
// its ensure task.
type StorageDataSetStatus string

const (
	StorageDataSetStatusPending  StorageDataSetStatus = "pending"
	StorageDataSetStatusCreating StorageDataSetStatus = "creating"
	StorageDataSetStatusReady    StorageDataSetStatus = "ready"
	StorageDataSetStatusDraining StorageDataSetStatus = "draining"
	StorageDataSetStatusRetired  StorageDataSetStatus = "retired"
)

type StorageCopyTransferMethod string

const (
	StorageCopyTransferMethodIngress      StorageCopyTransferMethod = "ingress"
	StorageCopyTransferMethodPeerPull     StorageCopyTransferMethod = "peer_pull"
	StorageCopyTransferMethodCacheRestore StorageCopyTransferMethod = "cache_restore"
)

// Valid reports whether the value is a known transfer method.
func (m StorageCopyTransferMethod) Valid() bool {
	//exhaustive:enforce
	switch m {
	case StorageCopyTransferMethodIngress, StorageCopyTransferMethodPeerPull, StorageCopyTransferMethodCacheRestore:
		return true
	default:
		return false
	}
}

type StorageCopyStatus string

const (
	StorageCopyStatusPending    StorageCopyStatus = "pending"
	StorageCopyStatusPieceReady StorageCopyStatus = "piece_ready"
	StorageCopyStatusCommitting StorageCopyStatus = "committing"
	StorageCopyStatusCommitted  StorageCopyStatus = "committed"
	StorageCopyStatusFailed     StorageCopyStatus = "failed"
)

// StorageContent is the identity of one bucket-scoped byte payload. Object
// versions point at it, copies place it with providers, and dedup is a lookup
// on (bucket_id, checksum, content_size) rather than a scan.
type StorageContent struct {
	bun.BaseModel `bun:"table:storage_contents"`

	ID       int64 `bun:",pk,autoincrement,identity"`
	BucketID int64 `bun:",notnull"`
	// Checksum and ContentSize describe the stored bytes: the cache file and
	// the piece.
	Checksum    string  `bun:"type:text,notnull"`
	ContentSize int64   `bun:",notnull"`
	PieceCID    *string `bun:"type:text,nullzero"`
	// PlaintextChecksum and PlaintextSize describe the original object and
	// are set together only on encrypted content.
	PlaintextChecksum *string `bun:"type:text,nullzero"`
	PlaintextSize     *int64  `bun:",nullzero"`
	// RequestedCopies is the durability target frozen when a version first
	// names the content. Later bucket-policy changes do not rewrite this
	// target, and a deduplicated write inherits it.
	RequestedCopies   int        `bun:"type:integer,notnull"`
	ErrorMessage      *string    `bun:"type:text,nullzero"`
	AcceptedAt        *time.Time `bun:",nullzero"`
	CleanupGeneration int64      `bun:",notnull,default:0"`
	CleanupTaskID     *int64     `bun:",nullzero"`
	CreatedAt         time.Time  `bun:",nullzero,notnull"`
	UpdatedAt         time.Time  `bun:",nullzero,notnull"`

	Bucket *Bucket `bun:"rel:belongs-to,join:bucket_id=id"`
}

// Encrypted reports whether the stored bytes hold an encrypted object.
func (c *StorageContent) Encrypted() bool {
	return c != nil && c.PlaintextChecksum != nil && c.PlaintextSize != nil
}

// StorageDataSet records the bucket ownership of a provider-scoped data set.
// CopyIndex names the logical replica slot, which can own several physical
// generations while a provider replacement is in flight. IsCurrent selects the
// generation that accepts new writes; replaced generations stay readable until
// they are verifiably retired.
type StorageDataSet struct {
	bun.BaseModel `bun:"table:storage_data_sets"`

	ID                   int64                `bun:",pk,autoincrement,identity"`
	BucketID             int64                `bun:",notnull"`
	ProviderID           types.OnChainID      `bun:"type:text,notnull"`
	CopyIndex            int                  `bun:"type:integer,notnull"`
	Generation           int64                `bun:",notnull,default:1"`
	IsCurrent            bool                 `bun:",notnull"`
	DataSetID            *types.OnChainID     `bun:"type:text"`
	ClientDataSetID      *types.OnChainID     `bun:"type:text"`
	Status               StorageDataSetStatus `bun:"type:text,notnull,default:'pending'"`
	TxHash               *string              `bun:"type:text,nullzero"`
	ConfirmedTxHash      *string              `bun:"type:text,nullzero"`
	CreateStatusURL      *string              `bun:"type:text,nullzero"`
	CreatedByContentID   *int64               `bun:",nullzero"`
	LastError            *string              `bun:"type:text,nullzero"`
	EnsureTaskID         *int64               `bun:",nullzero"`
	RetirementGeneration int64                `bun:",notnull,default:0"`
	RetirementTaskID     *int64               `bun:",nullzero"`
	CreatedAt            time.Time            `bun:",nullzero,notnull"`
	UpdatedAt            time.Time            `bun:",nullzero,notnull"`
	CreationRejection    json.RawMessage      `bun:"type:jsonb,nullzero"`

	Bucket           *Bucket         `bun:"rel:belongs-to,join:bucket_id=id"`
	CreatedByContent *StorageContent `bun:"rel:belongs-to,join:created_by_content_id=id"`
}

// StorageCopy places one content payload on one data set generation. Store
// progress belongs to the concrete transfer, not the shared content. Its
// content, bucket, slot, provider, and data set are bound at creation and
// never change.
type StorageCopy struct {
	bun.BaseModel `bun:"table:storage_copies"`

	ID        int64 `bun:",pk,autoincrement,identity"`
	ContentID int64 `bun:",notnull"`
	BucketID  int64 `bun:",notnull"`
	// ContentSize repeats the content size so the Store bound stays a local
	// check; a composite foreign key keeps the repetition from drifting.
	ContentSize      int64                     `bun:",notnull"`
	StorageDataSetID int64                     `bun:",notnull"`
	CopyIndex        int                       `bun:"type:integer,notnull"`
	ProviderID       types.OnChainID           `bun:"type:text,notnull"`
	PieceID          *types.OnChainID          `bun:"type:text"`
	TransferMethod   StorageCopyTransferMethod `bun:"type:text,notnull"`
	Status           StorageCopyStatus         `bun:"type:text,notnull,default:'pending'"`
	RetrievalURL     *string                   `bun:"type:text,nullzero"`
	// IsNewDataSet is derived by repository reads from the data set's creator.
	IsNewDataSet  bool       `bun:",scanonly"`
	CommitReadyAt *time.Time `bun:",nullzero"`
	// CommitRequestID names the commit request the copy belongs to, and
	// CommitPosition its place once that request is signed. A committed copy
	// repeats its request's confirmed status in CommitRequestStatus, which a
	// composite foreign key ties to the request.
	CommitRequestID         *string    `bun:"type:text,nullzero"`
	CommitPosition          *int       `bun:"type:integer"`
	CommitRequestStatus     *string    `bun:"type:text,nullzero"`
	IngressBytesTransferred int64      `bun:",notnull,default:0"`
	IngressStoreAttempt     int        `bun:"type:integer,notnull,default:0"`
	ProgressUpdatedAt       *time.Time `bun:",nullzero"`
	WorkGeneration          int64      `bun:",notnull,default:0"`
	ActiveTaskID            *int64     `bun:",nullzero"`
	LastError               *string    `bun:"type:text,nullzero"`
	CreatedAt               time.Time  `bun:",nullzero,notnull"`
	UpdatedAt               time.Time  `bun:",nullzero,notnull"`

	DataSetID *types.OnChainID `bun:"type:text,scanonly"`

	// UnstartedUploadBucket identifies encrypted uploads without transfer evidence.
	UnstartedUploadBucket string `bun:",scanonly"`

	// The copy's commit request is projected by repository reads. These fields
	// are not columns on the copy table.
	CommitState           *string    `bun:",scanonly"`
	CommitTaskID          *int64     `bun:",scanonly"`
	CommitPieceCount      *int       `bun:",scanonly"`
	CommitSentAt          *time.Time `bun:",scanonly"`
	CommitTxHash          *string    `bun:",scanonly"`
	CommitSubmitError     *string    `bun:",scanonly"`
	CommitConfirmedTxHash *string    `bun:",scanonly"`
	CommitAttentionCode   *string    `bun:",scanonly"`
	CommitAttentionAt     *time.Time `bun:",scanonly"`

	Content    *StorageContent `bun:"rel:belongs-to,join:content_id=id"`
	StorageSet *StorageDataSet `bun:"rel:belongs-to,join:storage_data_set_id=id"`
}

// CommitSealed reports whether the copy has a position in a signed commit
// request.
func (c StorageCopy) CommitSealed() bool { return c.CommitPosition != nil }

// CommitPinned reports whether the copy belongs to a signed commit request that
// is not settled. Until it is, only the request decides the copy's outcome: a
// signed request can be sent whole or not at all.
func (c StorageCopy) CommitPinned() bool {
	return c.CommitSealed() &&
		c.Status != StorageCopyStatusCommitted && c.Status != StorageCopyStatusFailed &&
		(c.CommitState == nil || (*c.CommitState != "confirmed" && *c.CommitState != "abandoned"))
}

// CommitDecidedByRequest reports whether only the copy's request may settle it.
func (c StorageCopy) CommitDecidedByRequest() bool {
	return c.CommitPinned()
}

// WorkTaskID is the task currently responsible for the copy: its own transfer
// task, or, while it waits in a commit request, that request's task.
func (c StorageCopy) WorkTaskID() *int64 {
	if c.ActiveTaskID != nil {
		return c.ActiveTaskID
	}
	if c.CommitRequestID != nil && (c.CommitPinned() || c.Status == StorageCopyStatusPieceReady || c.Status == StorageCopyStatusCommitting) {
		return c.CommitTaskID
	}
	return nil
}

type CopyContinuationKind uint8

const (
	CopyContinuationNone CopyContinuationKind = iota
	CopyContinuationTransfer
	CopyContinuationRegistration
)

// ContinuationKind identifies which owner resumes incomplete copy work.
func (c StorageCopy) ContinuationKind() CopyContinuationKind {
	if c.ActiveTaskID != nil {
		return CopyContinuationTransfer
	}
	if c.WorkTaskID() != nil {
		return CopyContinuationRegistration
	}
	//exhaustive:enforce
	switch c.Status {
	case StorageCopyStatusPending:
		return CopyContinuationTransfer
	case StorageCopyStatusPieceReady, StorageCopyStatusCommitting:
		return CopyContinuationRegistration
	case StorageCopyStatusCommitted, StorageCopyStatusFailed:
		return CopyContinuationNone
	default:
		return CopyContinuationNone
	}
}

var _ bun.BeforeAppendModelHook = (*StorageContent)(nil)

// BeforeAppendModel stamps the audit columns on insert. The database has no
// timestamp default, so every row is written with one encoding instead of two
// that sort against each other inside the same second.
func (s *StorageContent) BeforeAppendModel(_ context.Context, query bun.Query) error {
	if _, ok := query.(*bun.InsertQuery); !ok {
		return nil
	}
	now := time.Now().UTC()
	if s.CreatedAt.IsZero() {
		s.CreatedAt = now
	}
	if s.UpdatedAt.IsZero() {
		s.UpdatedAt = now
	}
	return nil
}

var _ bun.BeforeAppendModelHook = (*StorageDataSet)(nil)

// BeforeAppendModel stamps the audit columns on insert. The database has no
// timestamp default, so every row is written with one encoding instead of two
// that sort against each other inside the same second.
func (s *StorageDataSet) BeforeAppendModel(_ context.Context, query bun.Query) error {
	if _, ok := query.(*bun.InsertQuery); !ok {
		return nil
	}
	now := time.Now().UTC()
	if s.CreatedAt.IsZero() {
		s.CreatedAt = now
	}
	if s.UpdatedAt.IsZero() {
		s.UpdatedAt = now
	}
	return nil
}

var _ bun.BeforeAppendModelHook = (*StorageCopy)(nil)

// BeforeAppendModel stamps the audit columns on insert. The database has no
// timestamp default, so every row is written with one encoding instead of two
// that sort against each other inside the same second.
func (s *StorageCopy) BeforeAppendModel(_ context.Context, query bun.Query) error {
	if _, ok := query.(*bun.InsertQuery); !ok {
		return nil
	}
	now := time.Now().UTC()
	if s.CreatedAt.IsZero() {
		s.CreatedAt = now
	}
	if s.UpdatedAt.IsZero() {
		s.UpdatedAt = now
	}
	return nil
}
