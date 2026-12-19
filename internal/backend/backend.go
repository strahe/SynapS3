package backend

import (
	"log/slog"

	"github.com/strahe/synaps3/internal/bucketlifecycle"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/cacheaccess"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/objectcrypt"
	"github.com/strahe/synaps3/internal/objectreader"
	"github.com/strahe/synaps3/internal/observability"
	"github.com/strahe/synaps3/internal/synapse"
	taskengine "github.com/strahe/synaps3/internal/worker"
	"github.com/versity/versitygw/backend"
)

// SynapseBackend implements the VersityGW backend.Backend interface,
// bridging S3 operations to Filecoin via the Synapse SDK.
type SynapseBackend struct {
	backend.BackendUnsupported // provides ErrNotImplemented for unimplemented methods

	repos                 *repository.Repositories
	cache                 cache.Cache
	objectReader          *objectreader.Reader
	cacheGate             *cacheaccess.Gate
	cacheAccessTracker    *cacheaccess.Tracker
	crypt                 *objectcrypt.Service
	bucketLifecycle       *bucketlifecycle.Service
	storage               synapse.StorageClient
	transferCounters      *observability.TransferCounters
	taskService           *taskengine.Service
	cacheEvictionMessages *taskengine.Messenger
	evictionPolicy        cache.EvictionPolicy
	defaultCopies         int
	maxBucketsPerUser     int
	encryptNewBuckets     bool
	logger                *slog.Logger
}

// Option configures SynapseBackend runtime behavior.
type Option func(*SynapseBackend)

func WithTransferCounters(counters *observability.TransferCounters) Option {
	return func(b *SynapseBackend) {
		b.transferCounters = counters
	}
}

// WithTaskService configures the sole task creation boundary.
func WithTaskService(service *taskengine.Service) Option {
	return func(b *SynapseBackend) {
		b.taskService = service
	}
}

func WithCacheEvictionMessages(messages *taskengine.Messenger) Option {
	return func(b *SynapseBackend) {
		b.cacheEvictionMessages = messages
	}
}

// WithDefaultCopies sets the replica target recorded on content the first time
// its bytes are written. A bucket override still wins.
func WithDefaultCopies(copies int) Option {
	return func(b *SynapseBackend) {
		b.defaultCopies = copies
	}
}

func WithMaxBucketsPerUser(limit int) Option {
	return func(b *SynapseBackend) {
		b.maxBucketsPerUser = limit
	}
}

// WithEncryptNewBuckets sets whether CreateBucket creates encrypted buckets.
func WithEncryptNewBuckets(encrypt bool) Option {
	return func(b *SynapseBackend) {
		b.encryptNewBuckets = encrypt
	}
}

// WithEvictionPolicy configures automatic local cache eviction.
func WithEvictionPolicy(policy cache.EvictionPolicy) Option {
	return func(b *SynapseBackend) {
		b.evictionPolicy = policy
	}
}

// New creates a new SynapseBackend.
func New(
	repos *repository.Repositories,
	c cache.Cache,
	sc synapse.StorageClient,
	cacheGate *cacheaccess.Gate,
	cacheAccessTracker *cacheaccess.Tracker,
	crypt *objectcrypt.Service,
	logger *slog.Logger,
	opts ...Option,
) *SynapseBackend {
	if cacheGate == nil {
		panic("backend requires a cache access gate")
	}
	if cacheAccessTracker == nil {
		panic("backend requires a cache access tracker")
	}
	if crypt == nil {
		panic("backend requires an object encryption service")
	}
	b := &SynapseBackend{
		repos:              repos,
		cache:              c,
		cacheGate:          cacheGate,
		cacheAccessTracker: cacheAccessTracker,
		crypt:              crypt,
		storage:            sc,
		evictionPolicy:     cache.EvictionPolicyNone,
		logger:             logger,
	}
	for _, opt := range opts {
		opt(b)
	}
	b.bucketLifecycle = bucketlifecycle.New(repos, c, b.defaultCopies, logger)
	b.bucketLifecycle.SetObjectCrypt(crypt)
	b.bucketLifecycle.SetEncryptNewBuckets(b.encryptNewBuckets)
	b.bucketLifecycle.SetTaskService(b.taskService)
	b.objectReader = objectreader.New(
		repos,
		c,
		sc,
		cacheGate,
		cacheAccessTracker,
		b.evictionPolicy,
		crypt,
		logger,
	)
	return b
}

func (b *SynapseBackend) String() string {
	return "SynapS3/Filecoin"
}

func (b *SynapseBackend) Shutdown() {
	b.logger.Info("shutting down SynapS3 backend")
}

func (b *SynapseBackend) StoresDotSegmentKeys() bool {
	return true
}
