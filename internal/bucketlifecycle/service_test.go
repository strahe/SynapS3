package bucketlifecycle

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strconv"
	"testing"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/objectcrypt"
	"github.com/strahe/synaps3/internal/testutil"
	taskengine "github.com/strahe/synaps3/internal/worker"
	"github.com/versity/versitygw/auth"
)

type provisionTestHandler struct{ definition taskengine.Definition }

func (h provisionTestHandler) Definition() taskengine.Definition { return h.definition }
func (provisionTestHandler) Execute(context.Context, taskengine.Execution) taskengine.Result {
	return taskengine.Complete("", nil)
}

func (provisionTestHandler) Recover(context.Context, taskengine.Execution) taskengine.Result {
	return taskengine.Complete("", nil)
}

func newLifecycleTestService(t *testing.T, repos *repository.Repositories, c *testutil.MockCache, logger *slog.Logger) *Service {
	t.Helper()
	registry := taskengine.NewRegistry()
	err := registry.Register(provisionTestHandler{definition: taskengine.Definition{
		Type: model.TaskTypeBucketProvision, InputVersion: 1, WorkStart: taskengine.WorkStartOnHandler,
		Codec: taskengine.StrictJSONCodec(func(input *ProvisionInput) error {
			return ValidateProvisionInput(*input)
		}),
		Identity: taskengine.IdentityFromInput("bucket", func(input ProvisionInput) (int64, int64) { return input.BucketID, int64(input.Copies) }),
		Policy:   taskengine.ExecutionPolicy{MaxAttempts: 6, Backoff: taskengine.DefaultBackoffPolicy()}, AllowRetry: true,
	}})
	if err != nil {
		t.Fatalf("register bucket provision handler: %v", err)
	}
	tasks, err := taskengine.NewService(registry, repos)
	if err != nil {
		t.Fatalf("create task service: %v", err)
	}
	service := New(repos, c, 2, logger)
	service.SetTaskService(tasks)
	return service
}

func TestServiceCreatePrecreatesCacheBucketDir(t *testing.T) {
	repos := testutil.NewTestRepos(t)
	ctx := context.Background()
	var cacheCalled bool
	mockCache := &testutil.MockCache{
		CreateBucketDirFunc: func(_ context.Context, bucket string) error {
			cacheCalled = true
			if bucket != "test-bucket" {
				t.Fatalf("cache bucket = %q, want %q", bucket, "test-bucket")
			}
			return nil
		},
	}
	s := newLifecycleTestService(t, repos, mockCache, slog.Default())

	bucket, err := s.Create(ctx, "test-bucket")
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	if bucket.Name != "test-bucket" {
		t.Fatalf("bucket name = %q, want %q", bucket.Name, "test-bucket")
	}
	if bucket.Status != model.BucketStatusProvisioning {
		t.Fatalf("bucket status = %s, want %s", bucket.Status, model.BucketStatusProvisioning)
	}
	if !cacheCalled {
		t.Fatal("cache directory was not pre-created")
	}
	persisted, err := repos.Buckets.GetByName(ctx, "test-bucket")
	if err != nil {
		t.Fatalf("Buckets.GetByName: %v", err)
	}
	if persisted == nil {
		t.Fatal("persisted bucket is nil")
	}
	if persisted.Status != model.BucketStatusProvisioning {
		t.Fatalf("persisted bucket status = %s, want %s", persisted.Status, model.BucketStatusProvisioning)
	}
	taskRow, err := repos.Tasks.GetByIdentity(ctx, model.TaskTypeBucketProvision, "bucket", strconv.FormatInt(bucket.ID, 10), int64(bucket.DefaultCopies))
	if err != nil || taskRow == nil || taskRow.Status != model.TaskStatusPending {
		t.Fatalf("bucket provision task = %#v, err=%v", taskRow, err)
	}
}

func TestServiceCreateKeepsBucketWhenCacheDirPrecreateFails(t *testing.T) {
	repos := testutil.NewTestRepos(t)
	ctx := context.Background()
	mockCache := &testutil.MockCache{
		CreateBucketDirFunc: func(context.Context, string) error {
			return errors.New("cache error")
		},
	}
	var logBuf bytes.Buffer
	s := newLifecycleTestService(t, repos, mockCache, slog.New(slog.NewTextHandler(&logBuf, nil)))

	bucket, err := s.Create(ctx, "test-bucket-cache-error")
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	if bucket.Name != "test-bucket-cache-error" {
		t.Fatalf("bucket name = %q, want %q", bucket.Name, "test-bucket-cache-error")
	}
	if !bytes.Contains(logBuf.Bytes(), []byte("pre-creating cache dir failed (non-fatal)")) {
		t.Fatalf("warning log = %q, want cache dir precreate warning", logBuf.String())
	}
	persisted, err := repos.Buckets.GetByName(ctx, "test-bucket-cache-error")
	if err != nil {
		t.Fatalf("Buckets.GetByName: %v", err)
	}
	if persisted == nil {
		t.Fatal("persisted bucket is nil")
	}
	if persisted.Status != model.BucketStatusProvisioning {
		t.Fatalf("persisted bucket status = %s, want %s", persisted.Status, model.BucketStatusProvisioning)
	}
}

func TestServiceCreateWithACLPersistsACL(t *testing.T) {
	repos := testutil.NewTestRepos(t)
	ctx := context.Background()
	s := newLifecycleTestService(t, repos, &testutil.MockCache{}, slog.Default())
	acl := []byte(`{"Owner":"owner-access"}`)

	bucket, err := s.CreateWithACL(ctx, "test-bucket-acl", acl)
	if err != nil {
		t.Fatalf("CreateWithACL: %v", err)
	}

	if !bytes.Equal(bucket.ACL, acl) {
		t.Fatalf("bucket ACL = %q, want %q", bucket.ACL, acl)
	}
	persisted, err := repos.Buckets.GetByName(ctx, "test-bucket-acl")
	if err != nil {
		t.Fatalf("Buckets.GetByName: %v", err)
	}
	if persisted == nil {
		t.Fatal("persisted bucket is nil")
	}
	if !bytes.Equal(persisted.ACL, acl) {
		t.Fatalf("persisted ACL = %q, want %q", persisted.ACL, acl)
	}
}

func TestServiceCreateReturnsErrorWhenBucketCreateFails(t *testing.T) {
	repos := testutil.NewTestRepos(t)
	ctx := context.Background()
	if err := repos.Buckets.Create(ctx, &model.Bucket{Name: "test-bucket-duplicate", Status: model.BucketStatusActive, DefaultCopies: 8, MinimumDurableCopies: 8}); err != nil {
		t.Fatalf("seed bucket: %v", err)
	}
	var cacheCalled bool
	mockCache := &testutil.MockCache{
		CreateBucketDirFunc: func(context.Context, string) error {
			cacheCalled = true
			return nil
		},
	}
	s := newLifecycleTestService(t, repos, mockCache, slog.Default())

	_, err := s.Create(ctx, "test-bucket-duplicate")
	if !errors.Is(err, repository.ErrAlreadyExists) {
		t.Fatalf("Create error = %v, want %v", err, repository.ErrAlreadyExists)
	}
	if cacheCalled {
		t.Fatal("cache directory was pre-created after bucket create failed")
	}
}

func TestServiceCreateRollsBackBucketWhenProvisionTaskCannotBeEnqueued(t *testing.T) {
	repos := testutil.NewTestRepos(t)
	registry := taskengine.NewRegistry()
	tasks, err := taskengine.NewService(registry, repos)
	if err != nil {
		t.Fatalf("create task service: %v", err)
	}
	var cacheCalled bool
	mockCache := &testutil.MockCache{CreateBucketDirFunc: func(context.Context, string) error {
		cacheCalled = true
		return nil
	}}
	service := New(repos, mockCache, 2, slog.Default())
	service.SetTaskService(tasks)

	_, err = service.Create(t.Context(), "atomic-create")
	if !errors.Is(err, taskengine.ErrUnknownType) {
		t.Fatalf("Create error = %v, want unknown task type", err)
	}
	stored, getErr := repos.Buckets.GetByName(t.Context(), "atomic-create")
	if getErr != nil || stored != nil {
		t.Fatalf("rolled-back bucket = %#v, err=%v", stored, getErr)
	}
	if cacheCalled {
		t.Fatal("cache directory was created after transaction rollback")
	}
}

func TestServiceEnsureCacheBucketDirCallsCache(t *testing.T) {
	repos := testutil.NewTestRepos(t)
	var cacheCalled bool
	mockCache := &testutil.MockCache{
		CreateBucketDirFunc: func(_ context.Context, bucket string) error {
			cacheCalled = true
			if bucket != "test-bucket" {
				t.Fatalf("cache bucket = %q, want %q", bucket, "test-bucket")
			}
			return nil
		},
	}
	s := newLifecycleTestService(t, repos, mockCache, slog.Default())

	s.EnsureCacheBucketDir(context.Background(), "test-bucket")

	if !cacheCalled {
		t.Fatal("cache directory was not ensured")
	}
}

func TestServiceDeleteReturnsUnsupported(t *testing.T) {
	repos := testutil.NewTestRepos(t)
	s := newLifecycleTestService(t, repos, &testutil.MockCache{}, slog.Default())

	_, err := s.Delete(context.Background(), "test-bucket", DeleteOptions{})
	if !errors.Is(err, ErrDeleteNotSupported) {
		t.Fatalf("Delete error = %v, want %v", err, ErrDeleteNotSupported)
	}
}

func seedLifecycleOwner(t *testing.T, repos *repository.Repositories, accessKey string, role auth.Role) *string {
	t.Helper()
	if err := repos.S3Accounts.Create(t.Context(), &model.S3Account{
		AccessKey: accessKey, SecretKey: "secret-" + accessKey, Role: role,
	}); err != nil {
		t.Fatalf("S3Accounts.Create(%s): %v", accessKey, err)
	}
	return &accessKey
}

func lifecycleTaskCount(t *testing.T, repos *repository.Repositories) int64 {
	t.Helper()
	counts, err := repos.Tasks.CountByScope(t.Context(), repository.TaskScopeWork)
	if err != nil {
		t.Fatalf("CountByScope: %v", err)
	}
	var total int64
	for _, count := range counts {
		total += count.Count
	}
	return total
}

func TestServiceCreateRefusesUserPlusOwnerOverBucketLimit(t *testing.T) {
	repos := testutil.NewTestRepos(t)
	var cacheDirs []string
	mockCache := &testutil.MockCache{CreateBucketDirFunc: func(_ context.Context, bucket string) error {
		cacheDirs = append(cacheDirs, bucket)
		return nil
	}}
	s := newLifecycleTestService(t, repos, mockCache, slog.Default())
	owner := seedLifecycleOwner(t, repos, "limited-owner", auth.RoleUserPlus)
	create := func(name string) error {
		_, err := s.CreateWithOptions(t.Context(), CreateOptions{Name: name, OwnerAccessKey: owner, OwnerBucketLimit: 1})
		return err
	}

	if err := create("limit-first"); err != nil {
		t.Fatalf("first create: %v", err)
	}
	tasksBefore := lifecycleTaskCount(t, repos)

	if err := create("limit-second"); !errors.Is(err, ErrBucketLimitReached) {
		t.Fatalf("second create error = %v, want ErrBucketLimitReached", err)
	}
	stored, err := repos.Buckets.GetByName(t.Context(), "limit-second")
	if err != nil || stored != nil {
		t.Fatalf("refused bucket = %#v, err=%v", stored, err)
	}
	if got := lifecycleTaskCount(t, repos); got != tasksBefore {
		t.Fatalf("tasks after refused create = %d, want %d", got, tasksBefore)
	}
	if len(cacheDirs) != 1 || cacheDirs[0] != "limit-first" {
		t.Fatalf("cache dirs = %v, want only limit-first", cacheDirs)
	}

	if err := create("limit-first"); !errors.Is(err, repository.ErrAlreadyExists) {
		t.Fatalf("duplicate create at the limit error = %v, want ErrAlreadyExists", err)
	}
}

func TestServiceCreateBucketLimitAppliesOnlyToUserPlusOwners(t *testing.T) {
	repos := testutil.NewTestRepos(t)
	mockCache := &testutil.MockCache{CreateBucketDirFunc: func(context.Context, string) error { return nil }}
	s := newLifecycleTestService(t, repos, mockCache, slog.Default())
	admin := seedLifecycleOwner(t, repos, "admin-owner", auth.RoleAdmin)
	uncapped := seedLifecycleOwner(t, repos, "uncapped-owner", auth.RoleUserPlus)

	for _, tc := range []struct {
		name  string
		owner *string
		limit int
	}{
		{"admin-a", admin, 1},
		{"admin-b", admin, 1},
		{"uncapped-a", uncapped, 0},
		{"uncapped-b", uncapped, 0},
	} {
		if _, err := s.CreateWithOptions(t.Context(), CreateOptions{Name: tc.name, OwnerAccessKey: tc.owner, OwnerBucketLimit: tc.limit}); err != nil {
			t.Fatalf("create %s: %v", tc.name, err)
		}
	}
}

func TestServiceCreateEncryptsByChoiceOrByDefault(t *testing.T) {
	repos := testutil.NewTestRepos(t)
	ctx := t.Context()
	s := newLifecycleTestService(t, repos, &testutil.MockCache{}, slog.Default())
	yes, no := true, false

	s.SetObjectCrypt(testutil.ObjectCrypt())
	groupKeys := map[string]bool{}
	for _, tc := range []struct {
		name      string
		byDefault bool
		choice    *bool
		want      bool
	}{
		{name: "default-off", want: false},
		{name: "chosen-on", choice: &yes, want: true},
		{name: "default-on", byDefault: true, want: true},
		{name: "chosen-off", byDefault: true, choice: &no, want: false},
	} {
		s.SetEncryptNewBuckets(tc.byDefault)
		if _, err := s.CreateWithOptions(ctx, CreateOptions{Name: tc.name, Encrypted: tc.choice}); err != nil {
			t.Fatalf("CreateWithOptions(%s): %v", tc.name, err)
		}
		bucket, err := repos.Buckets.GetByName(ctx, tc.name)
		if err != nil || bucket == nil || bucket.Encrypted() != tc.want {
			t.Fatalf("bucket %s = %+v, err=%v; want encrypted=%t", tc.name, bucket, err, tc.want)
		}
		if !tc.want {
			continue
		}
		// The wallet key derives the recorded key, and no two buckets share one.
		sealed, err := testutil.ObjectCrypt().Seal(*objectcrypt.KeyOf(bucket), bytes.NewReader(nil), 0)
		if err != nil {
			t.Fatalf("Seal with the key of %s: %v", tc.name, err)
		}
		_ = sealed.Body.Close()
		if groupKeys[*bucket.EncryptionGroupKeyID] {
			t.Fatalf("bucket %s reuses a group key", tc.name)
		}
		groupKeys[*bucket.EncryptionGroupKeyID] = true
	}
}
