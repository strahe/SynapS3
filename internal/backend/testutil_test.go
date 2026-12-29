package backend_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/backend"
	"github.com/strahe/synaps3/internal/bucketlifecycle"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/cacheaccess"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/objectlimits"
	"github.com/strahe/synaps3/internal/storagecleanup"
	"github.com/strahe/synaps3/internal/storagepipeline"
	"github.com/strahe/synaps3/internal/synapse"
	cachetask "github.com/strahe/synaps3/internal/task/cache"
	"github.com/strahe/synaps3/internal/testutil"
	taskengine "github.com/strahe/synaps3/internal/worker"
	"github.com/uptrace/bun"
	"github.com/versity/versitygw/auth"
	"github.com/versity/versitygw/s3err"
)

// testBackend holds all components needed to test the SynapseBackend.
type testBackend struct {
	backend *backend.SynapseBackend
	repos   *repository.Repositories
	cache   cache.Cache
	gate    *cacheaccess.Gate
	storage *testutil.MockStorageClient
	db      *bun.DB
	tasks   *taskengine.Service
}

// newTestBackend constructs a SynapseBackend backed by a test database and a
// real filesystem cache rooted at t.TempDir().
func newTestBackend(t *testing.T) *testBackend {
	return newTestBackendWithOptions(t)
}

func reopenTestBackend(t *testing.T, tb *testBackend, opts ...backend.Option) {
	t.Helper()
	fsCache, err := cache.NewFilesystem(tb.cache.(*cache.Filesystem).RootDir(), 1<<30)
	if err != nil {
		t.Fatalf("reopening cache: %v", err)
	}
	tb.repos = repository.NewRepositories(tb.db)
	tb.cache = fsCache
	gate, accessTracker := newBackendCacheAccess(tb.repos)
	tb.gate = gate
	tasks, messages := newBackendTaskRuntime(t, tb.repos)
	tb.tasks = tasks
	opts = append(opts, backend.WithTaskService(tasks), backend.WithCacheEvictionMessages(messages))
	tb.backend = backend.New(tb.repos, fsCache, tb.storage, gate, accessTracker, testutil.ObjectCrypt(), slog.Default(), opts...)
}

func newTestBackendWithOptions(t *testing.T, opts ...backend.Option) *testBackend {
	t.Helper()
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	fsCache := newTestCache(t, 1<<30) // 1 GB
	sc := &testutil.MockStorageClient{}
	logger := slog.Default()
	cacheGate, accessTracker := newBackendCacheAccess(repos)
	taskService, messages := newBackendTaskRuntime(t, repos)
	opts = append(opts, backend.WithTaskService(taskService), backend.WithCacheEvictionMessages(messages))

	b := backend.New(
		repos,
		fsCache,
		sc,
		cacheGate,
		accessTracker,
		testutil.ObjectCrypt(),
		logger,
		opts...,
	)
	return &testBackend{
		backend: b,
		repos:   repos,
		cache:   fsCache,
		gate:    cacheGate,
		storage: sc,
		db:      db,
		tasks:   taskService,
	}
}

// newTestBackendWithMockCache constructs a SynapseBackend using a mock cache
// for fault injection tests.
func newTestBackendWithMockCache(t *testing.T, mc *testutil.MockCache) *testBackend {
	t.Helper()
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	sc := &testutil.MockStorageClient{}
	logger := slog.Default()
	cacheGate, accessTracker := newBackendCacheAccess(repos)

	taskService, messages := newBackendTaskRuntime(t, repos)
	b := backend.New(repos, mc, sc, cacheGate, accessTracker, testutil.ObjectCrypt(), logger, backend.WithTaskService(taskService), backend.WithCacheEvictionMessages(messages))
	return &testBackend{
		backend: b,
		repos:   repos,
		cache:   mc,
		gate:    cacheGate,
		storage: sc,
		db:      db,
		tasks:   taskService,
	}
}

func newTestBackendWithCache(t *testing.T, c cache.Cache) *testBackend {
	t.Helper()
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	sc := &testutil.MockStorageClient{}
	logger := slog.Default()
	cacheGate, accessTracker := newBackendCacheAccess(repos)

	taskService, messages := newBackendTaskRuntime(t, repos)
	b := backend.New(repos, c, sc, cacheGate, accessTracker, testutil.ObjectCrypt(), logger, backend.WithTaskService(taskService), backend.WithCacheEvictionMessages(messages))
	return &testBackend{
		backend: b,
		repos:   repos,
		cache:   c,
		gate:    cacheGate,
		storage: sc,
		db:      db,
		tasks:   taskService,
	}
}

// newTestBackendWithSDK constructs a SynapseBackend with a custom SDK client.
func newTestBackendWithSDK(t *testing.T, sc synapse.StorageClient) *testBackend {
	t.Helper()
	db := testutil.NewTestDB(t)
	repos := repository.NewRepositories(db)
	fsCache := newTestCache(t, 1<<30)
	logger := slog.Default()
	cacheGate, accessTracker := newBackendCacheAccess(repos)

	taskService, messages := newBackendTaskRuntime(t, repos)
	b := backend.New(repos, fsCache, sc, cacheGate, accessTracker, testutil.ObjectCrypt(), logger, backend.WithTaskService(taskService), backend.WithCacheEvictionMessages(messages))
	return &testBackend{
		backend: b,
		repos:   repos,
		cache:   fsCache,
		gate:    cacheGate,
		db:      db,
		tasks:   taskService,
	}
}

type backendTestTaskHandler struct {
	definition taskengine.Definition
}

func (h backendTestTaskHandler) Definition() taskengine.Definition { return h.definition }
func (backendTestTaskHandler) Execute(context.Context, taskengine.Execution) taskengine.Result {
	return taskengine.Complete("", nil)
}

func (backendTestTaskHandler) Recover(context.Context, taskengine.Execution) taskengine.Result {
	return taskengine.Complete("", nil)
}

func newBackendTaskRuntime(t *testing.T, repos *repository.Repositories) (*taskengine.Service, *taskengine.Messenger) {
	t.Helper()
	registry := taskengine.NewRegistry()
	// The stubs keep the production identities that the backend's lookups use.
	for taskType, identity := range map[model.TaskType]taskengine.IdentityFunc{
		model.TaskTypeBucketProvision: taskengine.IdentityFromInput("bucket", func(input bucketlifecycle.ProvisionInput) (int64, int64) {
			return input.BucketID, int64(input.Copies)
		}),
		model.TaskTypeUploadPlan: taskengine.IdentityFromInput(model.TaskSubjectStorageContent, func(input storagepipeline.UploadPlanInput) (int64, int64) {
			return input.ContentID, 0
		}),
		model.TaskTypeStorageCleanup: taskengine.IdentityFromInput(model.TaskSubjectStorageContent, func(input storagecleanup.Input) (int64, int64) {
			return input.ContentID, input.Generation
		}),
	} {
		err := registry.Register(backendTestTaskHandler{definition: taskengine.Definition{
			Type: taskType, InputVersion: 1, WorkStart: taskengine.WorkStartOnEffect,
			Codec: taskengine.StrictJSONCodec[map[string]any](nil), Identity: identity,
			Policy: taskengine.ExecutionPolicy{MaxAttempts: 6, Backoff: taskengine.DefaultBackoffPolicy()}, AllowRetry: true,
		}})
		if err != nil {
			t.Fatalf("registering test task type %s: %v", taskType, err)
		}
	}
	service, err := taskengine.NewService(registry, repos)
	if err != nil {
		t.Fatalf("creating task service: %v", err)
	}
	evict, err := cachetask.NewEvictHandler(cachetask.EvictDependencies{Repositories: repos, State: cachetask.NewState()})
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.Register(evict); err != nil {
		t.Fatal(err)
	}
	scheduler, err := service.Scheduler("backend.cache", model.TaskTypeCacheEvict)
	if err != nil {
		t.Fatal(err)
	}
	receiver, err := cachetask.NewEvictCacheContentReceiver(cachetask.EvictionDependencies{Scheduler: scheduler})
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.OwnHandover("cache.evict", storagepipeline.MessageEvictCacheContent, receiver); err != nil {
		t.Fatal(err)
	}
	messages, err := registry.Messenger("backend", []string{storagepipeline.MessageEvictCacheContent}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := taskengine.NewEngine(taskengine.EngineConfig{
		Concurrency: 1, PollInterval: time.Second, LeaseDuration: time.Minute,
	}, repos, registry, nil); err != nil {
		t.Fatal(err)
	}
	return service, messages
}

func newBackendCacheAccess(
	repos *repository.Repositories,
) (*cacheaccess.Gate, *cacheaccess.Tracker) {
	return cacheaccess.NewGate(),
		cacheaccess.NewTracker(cacheaccess.DefaultPersistenceInterval, repos.Objects)
}

// newTestCache creates a real filesystem cache with the given max size.
func newTestCache(t *testing.T, maxBytes int64) cache.Cache {
	t.Helper()
	dir := t.TempDir()
	c, err := cache.NewFilesystem(dir, maxBytes)
	if err != nil {
		t.Fatalf("creating test cache: %v", err)
	}
	return c
}

func validTestObjectBody(seed string) string {
	if len(seed) >= objectlimits.MinFOCUploadSize {
		return seed
	}
	return seed + strings.Repeat(".", objectlimits.MinFOCUploadSize-len(seed))
}

func testSHA256Hex(body string) string {
	sum := sha256.Sum256([]byte(body))
	return hex.EncodeToString(sum[:])
}

const testInvalidArgumentDescription = "Invalid request argument."

func requireInvalidArgumentError(t *testing.T, err error, wantArgumentName string) {
	t.Helper()
	if err == nil {
		t.Fatal("error = nil, want InvalidArgument")
	}
	var invalidArg s3err.InvalidArgumentError
	if !errors.As(err, &invalidArg) {
		t.Fatalf("error = %T %v, want InvalidArgumentError", err, err)
	}
	baseErr := invalidArg.BaseError()
	if baseErr.Code != "InvalidArgument" {
		t.Fatalf("error code = %q, want InvalidArgument", baseErr.Code)
	}
	if invalidArg.StatusCode() != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", invalidArg.StatusCode(), http.StatusBadRequest)
	}
	if invalidArg.ArgumentName != wantArgumentName {
		t.Fatalf("argument name = %q, want %q", invalidArg.ArgumentName, wantArgumentName)
	}
	if invalidArg.Description != testInvalidArgumentDescription {
		t.Fatalf("description = %q, want %q", invalidArg.Description, testInvalidArgumentDescription)
	}
}

func requireAPIErrorCode(t *testing.T, err error, want s3err.APIError) {
	t.Helper()
	if err == nil {
		t.Fatalf("error = nil, want %s", want.Code)
	}
	apiErr, ok := err.(s3err.APIError)
	if !ok {
		t.Fatalf("error = %T %v, want APIError", err, err)
	}
	if apiErr.Code != want.Code {
		t.Fatalf("error code = %q, want %q", apiErr.Code, want.Code)
	}
}

func seedS3Account(t *testing.T, tb *testBackend, accessKey string) {
	t.Helper()
	if err := tb.repos.S3Accounts.Create(t.Context(), &model.S3Account{
		AccessKey: accessKey,
		SecretKey: "secret-" + accessKey,
		Role:      auth.RoleUserPlus,
	}); err != nil {
		t.Fatalf("S3Accounts.Create(%s): %v", accessKey, err)
	}
}
