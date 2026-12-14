//go:build systemtest

package systemtest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/strahe/synaps3/internal/admin"
	"github.com/strahe/synaps3/internal/app"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/config"
	"github.com/strahe/synaps3/internal/db"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/s3iam"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/testpg"
	"github.com/strahe/synaps3/internal/testutil"
	taskengine "github.com/strahe/synaps3/internal/worker"
	"github.com/uptrace/bun"
	"github.com/versity/versitygw/auth"
	"golang.org/x/crypto/bcrypt"
)

const (
	AdminUsername = "admin"
	AdminPassword = "system-test-admin-password"
	OwnerAccess   = "SYSTEMTESTOWNER"
	OwnerSecret   = "system-test-owner-secret"
)

// Harness owns one complete application runtime and its external resources.
// The database, its instance lock, the cache directory and the in-memory
// Filecoin outlive Stop and Start.
type Harness struct {
	AdminURL string
	s3Socket string

	cfg                *config.Config
	settings           *admin.SettingsService
	filecoin           *MemoryFilecoin
	storage            synapse.StorageClient
	logger             *slog.Logger
	uploadPlanningHeld atomic.Bool
	db                 *bun.DB
	lockCtx            context.Context
	releaseLock        func()
	dropSchema         func(context.Context) error
	tempDir            string

	runtime *app.Runtime
	cancel  context.CancelFunc
	done    chan struct{}
	runErr  error

	cleanupOnce sync.Once
	cleanupErr  error
}

type HarnessOptions struct {
	CommitMaxWait   *time.Duration
	CommitMaxPieces *int
	Storage         synapse.StorageClient
	ServerTLS       config.TLSConfig
	// ServerReadStallTimeout and ServerWriteStallTimeout replace the defaults when set.
	ServerReadStallTimeout  time.Duration
	ServerWriteStallTimeout time.Duration
	// EncryptNewBuckets encrypts buckets created without a choice.
	EncryptNewBuckets bool
}

// NewHarness creates and starts an isolated production runtime.
func NewHarness(ctx context.Context, logger *slog.Logger, options ...HarnessOptions) (_ *Harness, err error) {
	return newHarness(ctx, logger, "", options...)
}

func newHarness(ctx context.Context, logger *slog.Logger, s3Address string, options ...HarnessOptions) (_ *Harness, err error) {
	if logger == nil {
		return nil, errors.New("systemtest logger is required")
	}
	tempDir, err := os.MkdirTemp("", "synaps3-system-")
	if err != nil {
		return nil, fmt.Errorf("creating systemtest directory: %w", err)
	}
	cleanupDir := true
	defer func() {
		if cleanupDir {
			_ = os.RemoveAll(tempDir)
		}
	}()

	socketPath := s3Address
	if socketPath == "" {
		socketPath, err = shortSocketPath()
		if err != nil {
			return nil, err
		}
	}
	cleanupSocket := true
	defer func() {
		if cleanupSocket {
			_ = os.Remove(socketPath)
		}
	}()

	cfg, err := config.DefaultConfig()
	if err != nil {
		return nil, fmt.Errorf("creating systemtest config: %w", err)
	}
	cfg.Server.Port = "127.0.0.1:18080"
	cfg.Server.MaxConnections = 64
	cfg.Server.MaxRequests = 32
	if len(options) > 0 {
		cfg.Server.TLS = options[0].ServerTLS
		if options[0].ServerReadStallTimeout > 0 {
			cfg.Server.ReadStallTimeout = options[0].ServerReadStallTimeout
		}
		if options[0].ServerWriteStallTimeout > 0 {
			cfg.Server.WriteStallTimeout = options[0].ServerWriteStallTimeout
		}
	}
	cfg.Admin.Addr = "127.0.0.1:0"
	cfg.Cache.Dir = filepath.Join(tempDir, "cache")
	// A write of undeclared size reserves the largest object, so the cache
	// holds one beside the objects not yet evicted.
	cfg.Cache.MaxSizeGB = 2
	cfg.Cache.EvictionPolicy = "after_upload"
	baseDSN, err := testpg.BaseDSN()
	if err != nil {
		return nil, fmt.Errorf("starting systemtest PostgreSQL: %w", err)
	}
	schemaDSN, dropSchema, err := testpg.CreateSchema(ctx, baseDSN)
	if err != nil {
		return nil, err
	}
	cleanupSchema := true
	defer func() {
		if cleanupSchema {
			dropCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			_ = dropSchema(dropCtx)
		}
	}()
	// A private schema and a pool with several connections, as production uses.
	cfg.Database = config.DatabaseConfig{Driver: "postgres", DSN: schemaDSN, MaxOpenConns: 8, MaxIdleConns: 2}
	cfg.Filecoin.DefaultCopies = config.DefaultFilecoinCopies
	cfg.Filecoin.PrivateKey = testutil.WalletPrivateKey
	cfg.Filecoin.Observability.Interval = 2 * time.Second
	cfg.Filecoin.Observability.Timeout = time.Second
	cfg.Filecoin.Observability.Concurrency = 3
	cfg.Worker.Tasks = config.TaskWorkerConfig{
		Concurrency:       4,
		PollInterval:      testutil.TaskPollInterval,
		LeaseDuration:     testutil.TaskLeaseDuration,
		UploadConcurrency: 4,
		CommitMaxPieces:   config.DefaultCommitMaxPieces,
		// Uploads made together still register together, without the
		// production wait for stragglers.
		CommitMaxWait:    time.Second,
		CommitMaxBacklog: config.DefaultCommitMaxBacklog,
		RemovalMaxPieces: config.DefaultRemovalMaxPieces,
		RemovalMaxWait:   time.Second,
	}
	if len(options) > 0 && options[0].CommitMaxWait != nil {
		cfg.Worker.Tasks.CommitMaxWait = *options[0].CommitMaxWait
	}
	if len(options) > 0 && options[0].CommitMaxPieces != nil {
		cfg.Worker.Tasks.CommitMaxPieces = *options[0].CommitMaxPieces
	}
	if len(options) > 0 {
		cfg.S3.EncryptNewBuckets = options[0].EncryptNewBuckets
	}
	passwordHash, err := bcrypt.GenerateFromPassword([]byte(AdminPassword), bcrypt.MinCost)
	if err != nil {
		return nil, fmt.Errorf("hashing systemtest admin password: %w", err)
	}
	cfg.Admin.Auth = config.AdminAuthConfig{
		Enabled: true, Username: AdminUsername, PasswordHash: string(passwordHash),
		SessionSecret: "system-test-session-secret-with-enough-entropy", SessionTTL: time.Hour,
	}

	database, err := db.New(cfg.Database)
	if err != nil {
		return nil, fmt.Errorf("opening systemtest database: %w", err)
	}
	releaseLock := func() {}
	cleanupDB := true
	defer func() {
		if cleanupDB {
			_ = database.Close()
			releaseLock()
		}
	}()
	lockCtx, release, err := db.LockInstance(ctx, cfg.Database)
	if err != nil {
		return nil, fmt.Errorf("locking systemtest database: %w", err)
	}
	releaseLock = release
	if err := db.Ping(lockCtx, database); err != nil {
		return nil, fmt.Errorf("pinging systemtest database: %w", err)
	}
	if err := db.RunMigrations(lockCtx, database); err != nil {
		return nil, fmt.Errorf("migrating systemtest database: %w", err)
	}

	configPath := filepath.Join(tempDir, "config.toml")
	if err := os.WriteFile(configPath, nil, 0o600); err != nil {
		return nil, fmt.Errorf("creating systemtest settings file: %w", err)
	}
	settings, err := admin.NewSettingsService(cfg, config.Source{Path: configPath, Explicit: true, Exists: true})
	if err != nil {
		return nil, fmt.Errorf("creating systemtest settings: %w", err)
	}

	filecoin := NewMemoryFilecoin()
	var storageClient synapse.StorageClient = filecoin
	if len(options) > 0 && options[0].Storage != nil {
		storageClient = options[0].Storage
	}
	harness := &Harness{
		s3Socket: socketPath, cfg: cfg, settings: settings, filecoin: filecoin, storage: storageClient, logger: logger,
		db: database, lockCtx: lockCtx, releaseLock: release, dropSchema: dropSchema, tempDir: tempDir,
	}
	runtime, err := harness.newRuntime()
	if err != nil {
		return nil, err
	}

	iam := s3iam.NewService(repository.NewRepositories(database))
	if err := iam.CreateAccount(auth.Account{Access: OwnerAccess, Secret: OwnerSecret, Role: auth.RoleUserPlus}); err != nil {
		return nil, fmt.Errorf("creating systemtest S3 owner: %w", err)
	}
	if err := harness.run(ctx, runtime); err != nil {
		return nil, err
	}

	cleanupDB = false
	cleanupSchema = false
	cleanupDir = false
	cleanupSocket = false
	return harness, nil
}

func (h *Harness) newRuntime() (*app.Runtime, error) {
	market := memoryWarmStorageMarket{filecoin: h.filecoin}
	runtime, err := app.NewRuntime(h.lockCtx, app.RuntimeOptions{
		Config: h.cfg, Database: h.db, Settings: h.settings, Logger: h.logger,
		DecorateTaskHandler: h.decorateTaskHandler,
		UploadSpeedProbe:    h.filecoin,
		Filecoin: app.FilecoinServices{
			Market: market, ApprovedProviders: market, Endorsements: market, ChainID: 314159, USDFCAddress: memoryUSDFCAddress.Hex(),
			Storage: h.storage, WalletQuery: h.filecoin, Wallet: h.filecoin, Receipts: h.filecoin,
			Readiness: h.filecoin, Observability: h.filecoin,
			Terminator: h.filecoin, Epochs: h.filecoin, CommitNonces: h.filecoin, ParkedPieces: h.filecoin, RemovalChain: h.filecoin,
			ObjectCrypt: testutil.ObjectCrypt(),
		},
		S3Addresses: []string{h.s3Socket}, ShutdownTimeout: 5 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("creating systemtest runtime: %w", err)
	}
	return runtime, nil
}

func (h *Harness) decorateTaskHandler(handler taskengine.Handler) taskengine.Handler {
	definition := handler.Definition()
	definition.Policy.ObservationInterval = testutil.TaskPollInterval
	execute, recoverTask := handler.Execute, handler.Recover
	if definition.Type == model.TaskTypeUploadPlan {
		execute, recoverTask = h.holdableUploadPlanning(execute), h.holdableUploadPlanning(recoverTask)
	}
	return taskengine.NewFuncHandler(definition, execute, recoverTask)
}

func (h *Harness) holdableUploadPlanning(run func(context.Context, taskengine.Execution) taskengine.Result) func(context.Context, taskengine.Execution) taskengine.Result {
	return func(ctx context.Context, execution taskengine.Execution) taskengine.Result {
		if h.uploadPlanningHeld.Load() {
			return taskengine.Wait(execution.Mode(), "held_by_test", "Upload planning is held by the system test", nil)
		}
		return run(ctx, execution)
	}
}

// run serves runtime until Stop or Close and returns once its listeners are up.
func (h *Harness) run(ctx context.Context, runtime *app.Runtime) error {
	runCtx, cancel := context.WithCancel(h.lockCtx)
	done := make(chan struct{})
	h.AdminURL = "http://" + runtime.AdminAddr()
	h.runtime, h.cancel, h.done, h.runErr = runtime, cancel, done, nil
	go func() {
		h.runErr = runtime.Run(runCtx)
		close(done)
	}()
	if err := h.waitReady(ctx, 5*time.Second); err != nil {
		cancel()
		select {
		case <-done:
			err = errors.Join(err, h.runErr)
			h.runtime, h.cancel, h.done, h.runErr = nil, nil, nil, nil
		case <-time.After(5 * time.Second):
			err = errors.Join(err, errors.New("systemtest runtime did not stop after startup failure"))
		}
		return err
	}
	return nil
}

func shortSocketPath() (string, error) {
	base := "/tmp"
	if info, err := os.Stat(base); err != nil || !info.IsDir() {
		base = os.TempDir()
	}
	file, err := os.CreateTemp(base, "s3st-")
	if err != nil {
		return "", fmt.Errorf("reserving systemtest socket path: %w", err)
	}
	path := file.Name()
	if closeErr := file.Close(); closeErr != nil {
		_ = os.Remove(path)
		return "", fmt.Errorf("closing socket reservation: %w", closeErr)
	}
	if err := os.Remove(path); err != nil {
		return "", fmt.Errorf("releasing socket reservation: %w", err)
	}
	return path + ".sock", nil
}

func (h *Harness) waitReady(ctx context.Context, timeout time.Duration) error {
	readyCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		adminConn, adminErr := net.DialTimeout("tcp", h.runtime.AdminAddr(), 100*time.Millisecond)
		if adminErr == nil {
			_ = adminConn.Close()
		}
		_, socketErr := os.Stat(h.s3Socket)
		if adminErr == nil && socketErr == nil {
			return nil
		}
		select {
		case <-h.done:
			return fmt.Errorf("systemtest runtime stopped during startup: %w", h.runErr)
		case <-readyCtx.Done():
			return fmt.Errorf("waiting for systemtest listeners: admin=%v s3=%v: %w", adminErr, socketErr, readyCtx.Err())
		case <-ticker.C:
		}
	}
}

// Done is closed when the application runtime stops.
func (h *Harness) Done() <-chan struct{} { return h.done }

// Err returns the runtime result after Done is closed.
func (h *Harness) Err() error { return h.runErr }

func (h *Harness) CacheCapacity() cache.CapacitySnapshot { return h.runtime.CacheCapacity() }

// S3SocketPath returns the runtime's Unix socket path for black-box S3 clients.
func (h *Harness) S3SocketPath() string { return h.s3Socket }

// S3Client returns a SigV4 client connected to the runtime's Unix socket.
func (h *Harness) S3Client(accessKey, secretKey string) *awss3.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", h.s3Socket)
	}
	awsConfig := aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
		HTTPClient:  &http.Client{Transport: transport},
	}
	return awss3.NewFromConfig(awsConfig, func(options *awss3.Options) {
		options.BaseEndpoint = aws.String("http://synaps3.system.test")
		options.UsePathStyle = true
	})
}

// Filecoin returns the storage providers and chain the harness runs against.
func (h *Harness) Filecoin() *MemoryFilecoin { return h.filecoin }

// CacheDir returns the runtime's cache directory.
func (h *Harness) CacheDir() string { return h.cfg.Cache.Dir }

// HoldUploadPlanning makes upload planning wait while hold is true, so new
// objects stay unstored.
func (h *Harness) HoldUploadPlanning(hold bool) { h.uploadPlanningHeld.Store(hold) }

// Stop stops the runtime and returns its result. A stopped harness can Start
// again.
func (h *Harness) Stop(ctx context.Context) error {
	if h.runtime == nil {
		return nil
	}
	h.cancel()
	select {
	case <-h.done:
	case <-ctx.Done():
		return fmt.Errorf("waiting for systemtest runtime shutdown: %w", ctx.Err())
	}
	err := h.runErr
	h.runtime, h.cancel, h.done, h.runErr = nil, nil, nil, nil
	if socketErr := os.Remove(h.s3Socket); socketErr != nil && !errors.Is(socketErr, os.ErrNotExist) {
		err = errors.Join(err, socketErr)
	}
	return err
}

// Start starts a stopped harness on the same database, cache directory and
// in-memory Filecoin, and returns the error that kept the runtime from
// starting. AdminURL changes.
func (h *Harness) Start(ctx context.Context) error {
	if h.runtime != nil {
		return errors.New("systemtest runtime is already running")
	}
	runtime, err := h.newRuntime()
	if err != nil {
		return err
	}
	return h.run(ctx, runtime)
}

// TakeOverCache runs the cache takeover of a stopped harness.
func (h *Harness) TakeOverCache(ctx context.Context, confirm func(*repository.CacheLossReport) (bool, error)) (bool, error) {
	if h.runtime != nil {
		return false, errors.New("stop the systemtest runtime before taking over its cache")
	}
	return app.TakeOverCache(ctx, app.CacheTakeoverOptions{Database: h.db, CacheDir: h.cfg.Cache.Dir, Confirm: confirm})
}

// Close stops the runtime, closes its database, and removes temporary state.
func (h *Harness) Close(ctx context.Context) error {
	if h == nil {
		return nil
	}
	runErr := h.Stop(ctx)
	if h.runtime != nil {
		return runErr
	}
	h.cleanupOnce.Do(func() {
		socketErr := os.Remove(h.s3Socket)
		if errors.Is(socketErr, os.ErrNotExist) {
			socketErr = nil
		}
		dbErr := h.db.Close()
		h.releaseLock()
		h.cleanupErr = errors.Join(dbErr, h.dropSchema(ctx), socketErr, os.RemoveAll(h.tempDir))
	})
	return errors.Join(runErr, h.cleanupErr)
}
