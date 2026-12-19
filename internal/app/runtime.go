// Package app owns the production application composition and lifecycle.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/strahe/synaps3/internal/admin"
	"github.com/strahe/synaps3/internal/backend"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/cacheaccess"
	"github.com/strahe/synaps3/internal/cacheeviction"
	"github.com/strahe/synaps3/internal/config"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/errtext"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/objectcrypt"
	"github.com/strahe/synaps3/internal/objectlimits"
	"github.com/strahe/synaps3/internal/observability"
	"github.com/strahe/synaps3/internal/providerbenchmark"
	"github.com/strahe/synaps3/internal/providerselect"
	"github.com/strahe/synaps3/internal/s3access"
	"github.com/strahe/synaps3/internal/s3iam"
	"github.com/strahe/synaps3/internal/s3listener"
	"github.com/strahe/synaps3/internal/storagepipeline"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/systemtask"
	"github.com/strahe/synaps3/internal/task"
	cachetask "github.com/strahe/synaps3/internal/task/cache"
	"github.com/strahe/synaps3/internal/task/wallet"
	taskengine "github.com/strahe/synaps3/internal/worker"
	"github.com/uptrace/bun"
	"github.com/versity/versitygw/auth"
	"github.com/versity/versitygw/iamapi"
	"github.com/versity/versitygw/s3api"
	"github.com/versity/versitygw/s3api/middlewares"
	"github.com/versity/versitygw/s3log"
	"golang.org/x/sync/errgroup"
)

const (
	defaultS3MultipartMaxParts = 10000
	defaultShutdownTimeout     = 10 * time.Second
)

// ReadinessProbe provides runtime and draft Filecoin readiness checks.
type ReadinessProbe interface {
	CheckRuntime(context.Context) synapse.ReadinessResult
	CheckDraft(context.Context, synapse.ReadinessConfig) synapse.ReadinessResult
}

// FilecoinServices contains the externally owned Filecoin integrations used by
// the application runtime.
type FilecoinServices struct {
	Market            admin.WarmStorageMarket
	ApprovedProviders observability.ApprovedProviderSource
	Endorsements      observability.EndorsedProviderSource
	ChainID           uint64
	USDFCAddress      string
	Storage           synapse.StorageClient
	WalletQuery       synapse.WalletQuerier
	Wallet            synapse.WalletOperator
	Receipts          wallet.WalletReceiptChecker
	Readiness         ReadinessProbe
	Observability     observability.RefreshChecker
	// Terminator ends a replaced storage service. Epochs observes the chain so
	// the gateway can tell an accepted termination from a completed one.
	Terminator synapse.ServiceTerminator
	Epochs     synapse.ChainEpochReader
	// CommitNonces reads the chain record that settles a storage commit the
	// provider never confirmed.
	CommitNonces synapse.CommitNonceReader
	ParkedPieces synapse.ParkedPieceChecker
	RemovalChain synapse.RemovalChainReader
	// ObjectCrypt encrypts and decrypts objects with the wallet key the other
	// services sign with.
	ObjectCrypt *objectcrypt.Service
}

// RuntimeOptions configures the application composition root. Database,
// settings, and Filecoin services remain owned by the caller.
type RuntimeOptions struct {
	Config              *config.Config
	Database            *bun.DB
	Settings            *admin.SettingsService
	Filecoin            FilecoinServices
	ProviderIdentity    *admin.ProviderIdentityResolver
	UploadSpeedProbe    providerbenchmark.UploadProbe
	DecorateTaskHandler func(taskengine.Handler) taskengine.Handler
	S3Addresses         []string
	Logger              *slog.Logger
	ShutdownTimeout     time.Duration
}

// Runtime owns all resources assembled by NewRuntime.
type Runtime struct {
	adminListener net.Listener
	adminServer   *admin.Server
	s3Server      *s3api.S3ApiServer
	backend       *backend.SynapseBackend
	cache         cache.Cache
	cacheGate     *cacheaccess.Gate
	accessTracker *cacheaccess.Tracker
	monitoring    *observability.RuntimeMonitor
	iam           auth.IAMService
	workers       *taskengine.Manager
	s3Addresses   []string
	logger        *slog.Logger
	shutdown      time.Duration
	startedAt     time.Time

	mu      sync.Mutex
	running bool
	closed  bool
}

// NewRuntime validates dependencies and assembles the complete application.
// Its caller holds the database's instance lock.
func NewRuntime(ctx context.Context, opts RuntimeOptions) (_ *Runtime, err error) {
	if err := validateOptions(opts); err != nil {
		return nil, err
	}

	startedAt := time.Now()
	cfg := opts.Config
	logger := opts.Logger
	errtext.Configure(cfg.Filecoin.RPCURL, cfg.Filecoin.PrivateKey, cfg.Admin.Auth.SessionSecret, cfg.Admin.Auth.PasswordHash)
	repos := repository.NewRepositories(opts.Database)
	if err := validateFilecoinIdentity(cfg.Filecoin.Network, opts.Filecoin); err != nil {
		return nil, err
	}
	identity := opts.Filecoin.Storage.ContextIdentity()
	if err := bindCacheDirectory(ctx, repos.DeploymentIdentity, cfg.Cache.Dir, identity.Payer.Hex(), int64(identity.ChainID)); err != nil {
		return nil, err
	}
	maxCacheBytes := int64(cfg.Cache.MaxSizeGB) * 1024 * 1024 * 1024
	localCache, err := cache.NewFilesystem(cfg.Cache.Dir, maxCacheBytes)
	if err != nil {
		return nil, fmt.Errorf("initializing cache: %w", err)
	}

	evictionPolicy, ok := cache.ParseEvictionPolicy(cfg.Cache.EvictionPolicy)
	if !ok {
		return nil, fmt.Errorf("initializing cache eviction policy: unsupported value %q", cfg.Cache.EvictionPolicy)
	}
	cacheGate := cacheaccess.NewGate()
	accessTracker := cacheaccess.NewTracker(cacheaccess.DefaultPersistenceInterval, repos.Objects)
	events := admin.NewEventHub()
	observabilityService := newObservabilityService(cfg, repos, opts.Filecoin.Observability, opts.Filecoin.ApprovedProviders, opts.Filecoin.Endorsements)
	transferCounters := observability.NewTransferCounters()
	monitoring := observability.NewRuntimeMonitor(transferCounters)
	uploadSpeedProbe := opts.UploadSpeedProbe
	if uploadSpeedProbe == nil {
		uploadSpeedProbe = synapse.NewPDPBatchUploadProbe(cfg.Filecoin.AllowPrivateNetworks)
	}
	parkedPieces := opts.Filecoin.ParkedPieces
	if parkedPieces == nil {
		parkedPieces = synapse.NewPDPStatusChecker(synapse.PDPStatusCheckerOptions{
			Timeout:              15 * time.Second,
			AllowPrivateNetworks: cfg.Filecoin.AllowPrivateNetworks,
		})
	}
	if adapter, ok := opts.Filecoin.Storage.(*synapse.StorageServiceAdapter); ok {
		adapter.ConfigureProviderHTTPClient(cfg.Filecoin.AllowPrivateNetworks)
		adapter.SetTransferCounters(transferCounters)
	}
	registry := taskengine.NewRegistry()
	taskService, err := taskengine.NewService(registry, repos)
	if err != nil {
		return nil, fmt.Errorf("initializing task service: %w", err)
	}
	points, err := task.Register(registry, taskService, task.Dependencies{
		Repositories:                  repos,
		DecorateTaskHandler:           opts.DecorateTaskHandler,
		Events:                        events,
		Cache:                         localCache,
		CacheGate:                     cacheGate,
		CacheTracker:                  accessTracker,
		Storage:                       opts.Filecoin.Storage,
		Wallet:                        opts.Filecoin.Wallet,
		Receipts:                      opts.Filecoin.Receipts,
		Terminator:                    opts.Filecoin.Terminator,
		Epochs:                        opts.Filecoin.Epochs,
		RemovalChain:                  opts.Filecoin.RemovalChain,
		Observability:                 observabilityService,
		UploadSpeedProbe:              uploadSpeedProbe,
		UploadSpeedTestAutoScope:      cfg.Filecoin.UploadSpeedTest.AutoScope,
		UploadSpeedTestRetestInterval: cfg.Filecoin.UploadSpeedTest.RetestInterval,
		ParkedPieces:                  parkedPieces,
		CommitNonces:                  opts.Filecoin.CommitNonces,
		EvictionPolicy:                evictionPolicy,
		MaxCacheBytes:                 maxCacheBytes,
		MaxWriteBytes:                 objectlimits.MaxFOCUploadSize,
		LRUHighPercent:                cfg.Cache.LRUHighWatermarkPercent,
		LRULowPercent:                 cfg.Cache.LRULowWatermarkPercent,
		DefaultCopies:                 cfg.Filecoin.DefaultCopies,
		UploadConcurrency:             cfg.Worker.Tasks.UploadConcurrency,
		AnchorProviderTier:            providerselect.Tier(cfg.Filecoin.AnchorProviderTier),
		CommitMaxPieces:               cfg.Worker.Tasks.CommitMaxPieces,
		CommitMaxWait:                 cfg.Worker.Tasks.CommitMaxWait,
		CommitMaxBacklog:              cfg.Worker.Tasks.CommitMaxBacklog,
		CommitSealOnCachePressure:     cfg.Worker.Tasks.CommitSealOnCachePressure,
		RemovalMaxPieces:              cfg.Worker.Tasks.RemovalMaxPieces,
		RemovalMaxWait:                cfg.Worker.Tasks.RemovalMaxWait,
		LegacyPieceStorageIDLimit:     synapse.LegacyPieceStorageIDLimit(cfg.Filecoin.Network),
		Logger:                        logger,
	})
	if err != nil {
		return nil, fmt.Errorf("initializing task handlers: %w", err)
	}
	capacityInterval := 5 * time.Second
	if evictionPolicy == cache.EvictionPolicyNone ||
		(evictionPolicy == cache.EvictionPolicyAfterUpload && !cfg.Worker.Tasks.CommitSealOnCachePressure) {
		capacityInterval = time.Hour
	}
	for _, schedule := range []taskengine.ScheduleDefinition{
		{Key: systemtask.CacheCapacityKey, Type: model.TaskTypeCacheCapacityReconcile, Interval: capacityInterval},
		{Key: systemtask.CacheLocalKey, Type: model.TaskTypeCacheLocalReconcile, Interval: cachetask.LocalReconcileInterval},
		{Key: "system:observability-refresh", Type: model.TaskTypeObservabilityRefresh, Interval: observabilityService.RefreshInterval()},
		{Key: "system:approved-provider-refresh", Type: model.TaskTypeApprovedProviderRefresh, Interval: observabilityService.RefreshInterval()},
		{Key: "system:endorsed-provider-refresh", Type: model.TaskTypeEndorsedProviderRefresh, Interval: observabilityService.RefreshInterval()},
	} {
		if err := registry.RegisterSchedule(schedule); err != nil {
			return nil, fmt.Errorf("registering task schedule: %w", err)
		}
	}
	engine, err := taskengine.NewEngine(taskengine.EngineConfig{
		Concurrency:   cfg.Worker.Tasks.Concurrency,
		PollInterval:  cfg.Worker.Tasks.PollInterval,
		LeaseDuration: cfg.Worker.Tasks.LeaseDuration,
		OnTaskSettled: taskSettlementHook(events),
	}, repos, registry, logger)
	if err != nil {
		return nil, fmt.Errorf("initializing task engine: %w", err)
	}
	appBackend := backend.New(repos, localCache, opts.Filecoin.Storage, cacheGate, accessTracker, opts.Filecoin.ObjectCrypt, logger,
		backend.WithTransferCounters(transferCounters),
		backend.WithTaskService(taskService),
		backend.WithCacheEvictionMessages(points.BackendCacheEviction),
		backend.WithEvictionPolicy(evictionPolicy),
		backend.WithDefaultCopies(cfg.Filecoin.DefaultCopies),
		backend.WithMaxBucketsPerUser(cfg.S3.MaxBucketsPerUser),
		backend.WithEncryptNewBuckets(cfg.S3.EncryptNewBuckets),
	)
	iamService := s3iam.NewService(repos)
	rootAccount, err := iamService.EnsureRootAccount(ctx)
	if err != nil {
		return nil, fmt.Errorf("initializing S3 IAM: %w", err)
	}
	cleanup := func() {
		appBackend.Shutdown()
		_ = iamService.Shutdown()
	}
	defer func() {
		if err != nil {
			cleanup()
		}
	}()

	s3Options, err := s3ServerOptions(cfg.Server)
	if err != nil {
		return nil, err
	}
	s3Server, err := s3api.New(
		appBackend,
		middlewares.RootUserConfig{Access: rootAccount.Access, Secret: rootAccount.Secret},
		cfg.S3.Region,
		iamService,
		s3AccessLogger(logger, cfg.Logging.S3Access),
		nil,
		nil,
		nil,
		s3Options...,
	)
	if err != nil {
		return nil, fmt.Errorf("creating S3 server: %w", err)
	}

	manager := taskengine.NewManager(engine, logger)

	adminServer := admin.New(cfg.Admin.Addr, opts.Database, localCache, cacheGate, accessTracker, maxCacheBytes, repos, manager,
		opts.Filecoin.WalletQuery, cfg.Filecoin.DefaultCopies, logger).
		WithEventHub(events).
		WithObjectUploader(appBackend).
		WithObjectVersionRestorer(appBackend).
		WithObjectStorage(opts.Filecoin.Storage).
		WithObjectCrypt(opts.Filecoin.ObjectCrypt).
		WithEncryptNewBuckets(cfg.S3.EncryptNewBuckets).
		WithEvictionPolicy(evictionPolicy).
		WithSettings(opts.Settings).
		WithCommitPolicy(cfg.Worker.Tasks, synapse.LegacyPieceStorageIDLimit(cfg.Filecoin.Network)).
		WithFilecoinReadiness(opts.Filecoin.Readiness).
		WithObservability(observabilityService).
		WithMonitoring(monitoring, transferCounters).
		WithProviderTier(providerselect.Tier(cfg.Filecoin.AnchorProviderTier)).
		WithUploadSpeedTest(cfg.Filecoin.UploadSpeedTest).
		WithWarmStorageMarket(opts.Filecoin.Market, opts.Filecoin.ChainID, opts.Filecoin.USDFCAddress).
		WithTaskService(taskService).
		WithTaskMessages(points.AdminReplacement, points.AdminCopyRetry).
		WithS3IAM(iamService, rootAccount.Access)
	if opts.ProviderIdentity != nil {
		adminServer.WithProviderIdentityResolver(opts.ProviderIdentity)
	}
	if observabilityService != nil {
		// Replacement offers the same providers the storage topology reports,
		// which is the same service that reports them.
		adminServer.WithProviderReplacement(admin.NewStorageProviderSelector(observabilityService))
	}
	if err := adminServer.WithTrustedProxies(cfg.Admin.TrustedProxies); err != nil {
		return nil, fmt.Errorf("initializing admin trusted proxies: %w", err)
	}
	if err := adminServer.WithAuthConfig(cfg.Admin.Auth); err != nil {
		return nil, fmt.Errorf("initializing admin auth: %w", err)
	}

	adminListener, err := net.Listen("tcp", cfg.Admin.Addr)
	if err != nil {
		return nil, fmt.Errorf("listening for admin server on %s: %w", cfg.Admin.Addr, err)
	}
	shutdownTimeout := opts.ShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = defaultShutdownTimeout
	}
	s3Addresses := append([]string(nil), opts.S3Addresses...)
	if len(s3Addresses) == 0 {
		s3Addresses = []string{cfg.Server.Port}
	}

	return &Runtime{
		adminListener: adminListener,
		adminServer:   adminServer,
		s3Server:      s3Server,
		backend:       appBackend,
		cache:         localCache,
		cacheGate:     cacheGate,
		accessTracker: accessTracker,
		monitoring:    monitoring,
		iam:           iamService,
		workers:       manager,
		s3Addresses:   s3Addresses,
		logger:        logger,
		shutdown:      shutdownTimeout,
		startedAt:     startedAt,
	}, nil
}

// discardOrphanedContents removes content that writes of earlier processes
// created but never named. It runs beside live writes: each discard rechecks
// under the content's deletion gate and row lock that no version names the
// content, so a write of the same bytes never loses content it named and at
// worst is asked to retry.
func (r *Runtime) discardOrphanedContents(ctx context.Context) {
	discarded, failed, err := r.backend.DiscardOrphanedContents(ctx, r.startedAt)
	if err != nil {
		if ctx.Err() == nil {
			r.logger.Warn("scanning content left by interrupted writes", "error", err)
		}
		return
	}
	if discarded > 0 || failed > 0 {
		r.logger.Info("discarded content left by interrupted writes", "discarded", discarded, "failed", failed)
	}
}

// releaseInterruptedMultipartCompletions runs before the S3 server starts. A
// failure leaves those uploads for the next start.
func (r *Runtime) releaseInterruptedMultipartCompletions(ctx context.Context) {
	released, err := r.backend.ReleaseInterruptedMultipartCompletions(ctx)
	if err != nil {
		r.logger.Warn("releasing multipart uploads left completing by a stopped process", "error", err)
		return
	}
	if released > 0 {
		r.logger.Info("released multipart uploads left completing by a stopped process", "uploads", released)
	}
}

// taskSettlementHook publishes upload pipeline settlements and counts task runs
// that left cached data in place because it was in use.
func taskSettlementHook(events admin.EventPublisher) func(*model.Task, repository.TaskTransition) {
	return func(taskRow *model.Task, transition repository.TaskTransition) {
		publishUploadTaskSettlement(events, taskRow, transition)
		if taskRow != nil && transition.Status == model.TaskStatusPending &&
			transition.WaitReason != nil && *transition.WaitReason == cacheeviction.BusyWaitReason {
			admin.CacheDeletionDeferredTotal.WithLabelValues(string(taskRow.Type)).Inc()
		}
	}
}

func publishUploadTaskSettlement(events admin.EventPublisher, taskRow *model.Task, transition repository.TaskTransition) {
	if events == nil || taskRow == nil || transition.Status == model.TaskStatusPending || !uploadPipelineTask(taskRow.Type) {
		return
	}
	payload := map[string]any{
		"task_id":      taskRow.ID,
		"task_type":    taskRow.Type,
		"status":       transition.Status,
		"subject_type": taskRow.SubjectType,
		"subject_key":  taskRow.SubjectKey,
	}
	events.Publish("upload_state_changed", payload)
}

func uploadPipelineTask(taskType model.TaskType) bool {
	switch taskType {
	case model.TaskTypeUploadPlan,
		model.TaskTypeStorageDataSetEnsure,
		model.TaskTypeStorageTransferPlan,
		model.TaskTypeStorageStore,
		model.TaskTypeStoragePull,
		model.TaskTypeStorageCommit,
		model.TaskTypeProviderReplacementCoordinate,
		model.TaskTypeStorageDataSetRetire:
		return true
	default:
		return false
	}
}

func validateOptions(opts RuntimeOptions) error {
	var missing []string
	dependencies := []struct {
		name  string
		value any
	}{
		{name: "config", value: opts.Config},
		{name: "database", value: opts.Database},
		{name: "settings", value: opts.Settings},
		{name: "logger", value: opts.Logger},
		{name: "filecoin storage", value: opts.Filecoin.Storage},
		{name: "filecoin wallet query", value: opts.Filecoin.WalletQuery},
		{name: "filecoin wallet operator", value: opts.Filecoin.Wallet},
		{name: "filecoin receipts", value: opts.Filecoin.Receipts},
		{name: "filecoin readiness", value: opts.Filecoin.Readiness},
		{name: "filecoin observability", value: opts.Filecoin.Observability},
		{name: "filecoin service terminator", value: opts.Filecoin.Terminator},
		{name: "filecoin chain epochs", value: opts.Filecoin.Epochs},
		{name: "filecoin commit nonces", value: opts.Filecoin.CommitNonces},
		{name: "filecoin removal chain", value: opts.Filecoin.RemovalChain},
		{name: "filecoin object encryption", value: opts.Filecoin.ObjectCrypt},
	}
	for _, dependency := range dependencies {
		if isNil(dependency.value) {
			missing = append(missing, dependency.name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("runtime dependencies are required: %s", strings.Join(missing, ", "))
	}
	if strings.TrimSpace(opts.Config.Server.Port) == "" {
		return errors.New("runtime S3 address is required")
	}
	for _, address := range opts.S3Addresses {
		if strings.TrimSpace(address) == "" {
			return errors.New("runtime S3 addresses must not be empty")
		}
	}
	if strings.TrimSpace(opts.Config.Admin.Addr) == "" {
		return errors.New("runtime admin address is required")
	}
	fieldErrors := opts.Config.FieldValidationErrors()
	if len(fieldErrors) > 0 {
		errorsToJoin := make([]error, 0, len(fieldErrors))
		for _, fieldError := range fieldErrors {
			errorsToJoin = append(errorsToJoin, fieldError)
		}
		return fmt.Errorf("runtime config is invalid: %w", errors.Join(errorsToJoin...))
	}
	return nil
}

func isNil(value any) bool {
	if value == nil {
		return true
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

// AdminAddr returns the actual bound admin address, including an allocated
// dynamic port when configured with port zero.
func (r *Runtime) AdminAddr() string {
	if r == nil || r.adminListener == nil {
		return ""
	}
	return r.adminListener.Addr().String()
}

func (r *Runtime) CacheCapacity() cache.CapacitySnapshot {
	return r.cache.CapacitySnapshot()
}

// Run serves all components and blocks until ctx is cancelled or a component
// fails. It may be called once.
func (r *Runtime) Run(ctx context.Context) error {
	if r == nil {
		return errors.New("runtime is nil")
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return errors.New("runtime is closed")
	}
	if r.running {
		r.mu.Unlock()
		return errors.New("runtime is already running")
	}
	r.running = true
	r.mu.Unlock()

	r.releaseInterruptedMultipartCompletions(ctx)
	r.monitoring.Capture()
	runCtx, cancel := context.WithCancel(ctx)
	group, groupCtx := errgroup.WithContext(runCtx)
	group.Go(func() error {
		r.adminServer.RunMetrics(groupCtx)
		return nil
	})
	group.Go(func() error {
		r.adminServer.RunWalletMetrics(groupCtx)
		return nil
	})
	group.Go(func() error {
		r.monitoring.Run(groupCtx)
		return nil
	})
	group.Go(func() error {
		r.workers.Start(groupCtx)
		if groupCtx.Err() == nil {
			return errors.New("workers stopped unexpectedly")
		}
		return nil
	})
	group.Go(func() error {
		r.accessTracker.Run(groupCtx, r.cacheGate, r.logger)
		return nil
	})
	group.Go(func() error {
		r.discardOrphanedContents(groupCtx)
		return nil
	})
	group.Go(func() error {
		err := r.adminServer.Serve(groupCtx, r.adminListener)
		if err == nil && groupCtx.Err() == nil {
			return errors.New("admin server stopped unexpectedly")
		}
		if groupCtx.Err() != nil {
			return nil
		}
		return fmt.Errorf("admin server: %w", err)
	})
	group.Go(func() error {
		r.logger.Info("S3 server listening", "addresses", r.s3Addresses)
		err := r.s3Server.ServeMultiPort(r.s3Addresses)
		if err == nil && groupCtx.Err() == nil {
			return errors.New("S3 server stopped unexpectedly")
		}
		if groupCtx.Err() != nil {
			return nil
		}
		return fmt.Errorf("S3 server: %w", err)
	})

	select {
	case <-ctx.Done():
	case <-groupCtx.Done():
	}
	cancel()

	var shutdownErrors []error
	if err := r.s3Server.ShutDown(); err != nil {
		shutdownErrors = append(shutdownErrors, fmt.Errorf("shutting down S3 server: %w", err))
	}

	wait := make(chan error, 1)
	go func() { wait <- group.Wait() }()
	timer := time.NewTimer(r.shutdown)
	select {
	case err := <-wait:
		if err != nil {
			shutdownErrors = append(shutdownErrors, err)
		}
		if !timer.Stop() {
			<-timer.C
		}
	case <-timer.C:
		shutdownErrors = append(shutdownErrors, fmt.Errorf("runtime shutdown exceeded %s", r.shutdown))
	}

	r.backend.Shutdown()
	if err := r.iam.Shutdown(); err != nil {
		shutdownErrors = append(shutdownErrors, fmt.Errorf("shutting down S3 IAM: %w", err))
	}
	r.mu.Lock()
	r.running = false
	r.closed = true
	r.mu.Unlock()
	r.logger.Info("SynapS3 stopped")
	return errors.Join(shutdownErrors...)
}

// Close releases a runtime that was constructed but never started. A running
// runtime must be stopped by cancelling the context passed to Run.
func (r *Runtime) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if r.running {
		r.mu.Unlock()
		return errors.New("cannot close a running runtime; cancel its context")
	}
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.mu.Unlock()

	var closeErrors []error
	if err := r.adminListener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		closeErrors = append(closeErrors, fmt.Errorf("closing admin listener: %w", err))
	}
	r.backend.Shutdown()
	if err := r.iam.Shutdown(); err != nil {
		closeErrors = append(closeErrors, fmt.Errorf("shutting down S3 IAM: %w", err))
	}
	return errors.Join(closeErrors...)
}

func newObservabilityService(cfg *config.Config, repos *repository.Repositories, checker observability.RefreshChecker, approved observability.ApprovedProviderSource, endorsed observability.EndorsedProviderSource) *observability.Service {
	return observability.NewService(observability.ServiceOptions{
		ApprovedProviders: approved,
		EndorsedProviders: endorsed,
		Checker:           checker,
		LocalDataSets: observability.LocalDataSetSourceFunc(func(ctx context.Context) ([]observability.LocalDataSet, error) {
			summaries, err := repos.Contents.ListDataSetSummaries(ctx, 0)
			if err != nil {
				return nil, err
			}
			out := make([]observability.LocalDataSet, 0, len(summaries))
			for _, summary := range summaries {
				out = append(out, observability.LocalDataSet{
					ID: summary.ID, BucketID: summary.BucketID, BucketName: summary.BucketName,
					CopyIndex: summary.CopyIndex, ProviderID: summary.ProviderID, DataSetID: summary.DataSetID,
					ClientDataSetID: summary.ClientDataSetID, Status: summary.Status,
				})
			}
			return out, nil
		}),
		LocalDataSetCount: observability.LocalDataSetCountSourceFunc(func(ctx context.Context) (int, error) {
			return repos.Buckets.CountStorageDataSets(ctx)
		}),
		Store:           repos.Observability,
		RefreshInterval: cfg.Filecoin.Observability.Interval,
	})
}

func s3ServerOptions(cfg config.ServerConfig) ([]s3api.Option, error) {
	opts := []s3api.Option{
		s3api.WithHealth("/health"),
		s3api.WithConcurrencyLimiter(cfg.MaxConnections, cfg.MaxRequests),
		s3api.WithMpMaxParts(defaultS3MultipartMaxParts),
		s3api.WithQuiet(),
		s3api.WithWrapListener(s3listener.Wrap(cfg.ReadStallTimeout, cfg.WriteStallTimeout)),
	}
	if cfg.TLS.Enabled {
		certificates := iamapi.NewCertStorage()
		if err := certificates.SetCertificate(cfg.TLS.CertFile, cfg.TLS.KeyFile); err != nil {
			return nil, fmt.Errorf("loading S3 TLS certificate: %w", err)
		}
		opts = append(opts, s3api.WithTLS(certificates))
	}
	return opts, nil
}

func s3AccessLogger(logger *slog.Logger, cfg config.LoggingS3AccessConfig) s3log.AuditLogger {
	if !cfg.Enabled {
		return nil
	}
	return s3access.NewLogger(logger, cfg.Level)
}

func validateFilecoinIdentity(network string, services FilecoinServices) error {
	identity := services.Storage.ContextIdentity()
	if !storagepipeline.NewExecutionIdentity(identity, services.Storage.PDPVerifierAddress()).Complete() {
		return errors.New("storage signing identity is incomplete")
	}
	if err := synapse.ValidateNetworkChainID(network, int64(identity.ChainID)); err != nil {
		return err
	}
	if services.ChainID != uint64(identity.ChainID) {
		return errors.New("filecoin services disagree on their network")
	}
	if err := services.Wallet.WalletIdentity().Match(services.WalletQuery.WalletIdentity()); err != nil {
		return err
	}
	if *services.Wallet.WalletIdentity().Identity != identity {
		return errors.New("filecoin services disagree on their wallet")
	}
	if services.ObjectCrypt.Owner() != identity.Payer {
		return errors.New("object encryption does not use the storage wallet")
	}
	return nil
}
