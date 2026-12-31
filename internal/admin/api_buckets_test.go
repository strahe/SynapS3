package admin

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ipfs/go-cid"
	mh "github.com/multiformats/go-multihash"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/config"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/objectlimits"
	"github.com/strahe/synaps3/internal/objectreader"
	"github.com/strahe/synaps3/internal/observability"
	"github.com/strahe/synaps3/internal/providerbenchmark"
	"github.com/strahe/synaps3/internal/s3iam"
	"github.com/strahe/synaps3/internal/storagecommit"
	"github.com/strahe/synaps3/internal/storagepipeline"
	"github.com/strahe/synaps3/internal/task"
	"github.com/strahe/synaps3/internal/testutil"
	idtypes "github.com/strahe/synaps3/internal/types"
	taskengine "github.com/strahe/synaps3/internal/worker"
	"github.com/strahe/synapse-go/storage"
	"github.com/uptrace/bun"
	"github.com/versity/versitygw/auth"
	"github.com/versity/versitygw/s3err"
	"github.com/versity/versitygw/s3response"
)

func newBucketAPITestServer(t *testing.T) (*Server, *repository.Repositories) {
	return newBucketAPITestServerWithRuntimeCopies(t, config.DefaultFilecoinCopies)
}

func insertAdminStorageContentSnapshot(
	t *testing.T,
	db bun.IDB,
	bucketID int64,
	originVersionID string,
	contentSize int64,
	checksum string,
	requestedCopies int,
) *model.StorageContent {
	t.Helper()
	upload := &model.StorageContent{
		BucketID:        bucketID,
		ContentSize:     contentSize,
		Checksum:        testutil.StorageChecksum(checksum),
		RequestedCopies: requestedCopies,
	}
	if _, err := db.NewInsert().Model(upload).Exec(t.Context()); err != nil {
		t.Fatalf("insert historical storage upload snapshot: %v", err)
	}
	return upload
}

func newBucketAPITestServerWithRuntimeCopies(t *testing.T, filecoinDefaultCopies int) (*Server, *repository.Repositories) {
	t.Helper()

	db := testutil.NewTestDB(t)
	localCache, err := cache.NewFilesystem(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatalf("creating test cache: %v", err)
	}

	repos := repository.NewRepositories(db)
	srv := newTestServer("127.0.0.1:0", db, localCache, 1<<20, repos, nil, nil, filecoinDefaultCopies, testLogger())
	registry := taskengine.NewRegistry()
	service, err := taskengine.NewService(registry, repos)
	if err != nil {
		t.Fatal(err)
	}
	entryPoints, err := task.Register(registry, service, task.Dependencies{
		Repositories: repos, Cache: localCache, CacheGate: srv.cacheGate, CacheTracker: srv.cacheAccessTracker,
		Storage:       &testutil.MockStorageClient{},
		DefaultCopies: filecoinDefaultCopies, Logger: testLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := taskengine.NewEngine(taskengine.EngineConfig{
		Concurrency: 1, PollInterval: time.Second, LeaseDuration: time.Minute,
	}, repos, registry, nil); err != nil {
		t.Fatal(err)
	}
	srv.WithTaskService(service).WithTaskMessages(entryPoints.AdminReplacement, entryPoints.AdminCopyRetry)
	return srv, repos
}

func newBucketAPITestServerWithS3Users(t *testing.T, accessKeys ...string) (*Server, *repository.Repositories) {
	return newBucketAPITestServerWithS3UsersAndRuntimeCopies(t, config.DefaultFilecoinCopies, accessKeys...)
}

func newBucketAPITestServerWithS3UsersAndRuntimeCopies(t *testing.T, filecoinDefaultCopies int, accessKeys ...string) (*Server, *repository.Repositories) {
	t.Helper()

	srv, repos := newBucketAPITestServerWithRuntimeCopies(t, filecoinDefaultCopies)
	iamSvc := s3iam.NewService(repos)
	root, err := iamSvc.EnsureRootAccount(t.Context())
	if err != nil {
		t.Fatalf("EnsureRootAccount: %v", err)
	}
	t.Cleanup(func() { _ = iamSvc.Shutdown() })
	for _, accessKey := range accessKeys {
		if err := iamSvc.CreateAccount(auth.Account{Access: accessKey, Secret: "secret-" + accessKey, Role: auth.RoleUserPlus}); err != nil {
			t.Fatalf("CreateAccount(%s): %v", accessKey, err)
		}
	}
	srv.WithS3IAM(iamSvc, root.Access)
	return srv, repos
}

func newBucketAPIMux(srv *Server) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/buckets", srv.handleAPIListBuckets)
	mux.HandleFunc("POST /api/v1/buckets", srv.handleAPICreateBucket)
	mux.HandleFunc("GET /api/v1/buckets/{name}", srv.handleAPIGetBucket)
	mux.HandleFunc("PUT /api/v1/buckets/{name}/owner", srv.handleAPIUpdateBucketOwner)
	mux.HandleFunc("PUT /api/v1/buckets/{name}/copy-policy", srv.handleAPIUpdateBucketCopyPolicy)
	mux.HandleFunc("DELETE /api/v1/buckets/{name}", srv.handleAPIDeleteBucket)
	mux.HandleFunc("GET /api/v1/buckets/{name}/objects", srv.handleAPIBucketObjects)
	mux.HandleFunc("DELETE /api/v1/buckets/{name}/objects", srv.handleAPIDeleteBucketObject)
	mux.HandleFunc("GET /api/v1/buckets/{name}/storage-health/affected-versions", srv.handleAPIBucketStorageHealthAffectedVersions)
	mux.HandleFunc("GET /api/v1/buckets/{name}/objects/deleted", srv.handleAPIBucketDeletedObjects)
	mux.HandleFunc("POST /api/v1/buckets/{name}/objects/deleted/permanent-delete", srv.handleAPIPermanentDeleteDeletedBucketObject)
	mux.HandleFunc("GET /api/v1/buckets/{name}/objects/deletions", srv.handleAPIBucketObjectDeletions)
	mux.HandleFunc("POST /api/v1/buckets/{name}/objects/permanent-delete", srv.handleAPIPermanentDeleteBucketObject)
	mux.HandleFunc("POST /api/v1/buckets/{name}/objects/restore", srv.handleAPIRestoreBucketObject)
	mux.HandleFunc("GET /api/v1/buckets/{name}/objects/status-detail", srv.handleAPIBucketObjectStatusDetail)
	mux.HandleFunc("GET /api/v1/buckets/{name}/objects/provenance", srv.handleAPIBucketObjectProvenance)
	mux.HandleFunc("GET /api/v1/buckets/{name}/objects/versions", srv.handleAPIBucketObjectVersions)
	mux.HandleFunc("POST /api/v1/buckets/{name}/objects/versions/restore", srv.handleAPIRestoreObjectVersion)
	mux.HandleFunc("GET /api/v1/buckets/{name}/objects/download", srv.handleAPIDownloadObject)
	mux.HandleFunc("POST /api/v1/buckets/{name}/objects/upload", srv.handleAPIUploadObject)
	mux.HandleFunc("POST /api/v1/buckets/{name}/data-sets/{id}/replacement", srv.handleAPIStartDataSetReplacement)
	mux.HandleFunc("GET /api/v1/buckets/{name}/data-sets/{id}/replacement/providers", srv.handleAPIListDataSetReplacementProviders)
	mux.HandleFunc("POST /api/v1/tasks/{id}/retry", srv.handleAPITaskRetry)
	return mux
}

func setBucketWriteHeaders(req *http.Request) {
}

type writeDeadlineRecorder struct {
	*httptest.ResponseRecorder
	deadlines []time.Time
}

type failingBucketStorageHealthUploadRepo struct {
	repository.StorageContentRepository
}

func (r failingBucketStorageHealthUploadRepo) ListBucketStorageHealthSummaries(context.Context, int64, time.Time, int) ([]repository.BucketStorageHealthSummary, error) {
	return nil, errors.New("database password leaked storage health")
}

type apiCopyHealthBody struct {
	Status           string                     `json:"status"`
	ReasonCodes      []observability.ReasonCode `json:"reason_codes"`
	Stale            bool                       `json:"stale"`
	LastCheckedAt    string                     `json:"last_checked_at"`
	LastError        string                     `json:"last_error"`
	TotalObjects     int                        `json:"total_objects"`
	UnhealthyObjects int                        `json:"unhealthy_objects"`
	RequestedCopies  int                        `json:"requested_copies"`
	ReadableCopies   int                        `json:"readable_copies"`
	PendingCopies    int                        `json:"pending_copies"`
	FailedCopies     int                        `json:"failed_copies"`
	UnknownCopies    int                        `json:"unknown_copies"`
}

type apiBucketStorageHealthBody struct {
	Status                     string                     `json:"status"`
	ReasonCodes                []observability.ReasonCode `json:"reason_codes"`
	Stale                      bool                       `json:"stale"`
	LastCheckedAt              string                     `json:"last_checked_at"`
	LastError                  string                     `json:"last_error"`
	AbnormalDataSets           int                        `json:"abnormal_data_sets"`
	AffectedVersionsCapped     int                        `json:"affected_versions_capped"`
	AffectedVersionsCap        int                        `json:"affected_versions_cap"`
	AffectedVersionsExceedsCap bool                       `json:"affected_versions_exceeds_cap"`
}

func (r *writeDeadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	r.deadlines = append(r.deadlines, deadline)
	return nil
}

type recordingObjectUploader struct {
	calls            int
	bucket           string
	key              string
	contentType      string
	contentLength    int64
	hasContentLength bool
	body             string
	output           s3response.PutObjectOutput
	err              error
}

func (u *recordingObjectUploader) PutObject(_ context.Context, input s3response.PutObjectInput) (s3response.PutObjectOutput, error) {
	u.calls++
	if input.Bucket != nil {
		u.bucket = *input.Bucket
	}
	if input.Key != nil {
		u.key = *input.Key
	}
	if input.ContentType != nil {
		u.contentType = *input.ContentType
	}
	if input.ContentLength != nil {
		u.contentLength = *input.ContentLength
		u.hasContentLength = true
	}
	if input.Body != nil {
		data, err := io.ReadAll(input.Body)
		if err != nil {
			return s3response.PutObjectOutput{}, err
		}
		u.body = string(data)
	}
	return u.output, u.err
}

type cacheBackedObjectUploader struct {
	t     *testing.T
	cache cache.Cache
	repos *repository.Repositories
}

func (u *cacheBackedObjectUploader) PutObject(ctx context.Context, input s3response.PutObjectInput) (s3response.PutObjectOutput, error) {
	u.t.Helper()
	if input.Bucket == nil {
		return s3response.PutObjectOutput{}, s3err.InvalidArgumentError{ArgumentName: "Bucket"}
	}
	if input.Key == nil {
		return s3response.PutObjectOutput{}, s3err.InvalidArgumentError{ArgumentName: "Key"}
	}
	bucket, err := u.repos.Buckets.GetByName(ctx, *input.Bucket)
	if err != nil {
		return s3response.PutObjectOutput{}, err
	}
	versionID := model.NewVersionID()
	body, err := io.ReadAll(input.Body)
	if err != nil {
		return s3response.PutObjectOutput{}, err
	}
	sum := sha256.Sum256(body)
	content, err := u.repos.Contents.EnsureContent(ctx, repository.EnsureContentInput{
		BucketID:        bucket.ID,
		ContentSize:     int64(len(body)),
		Checksum:        hex.EncodeToString(sum[:]),
		RequestedCopies: 1,
	})
	if err != nil {
		return s3response.PutObjectOutput{}, err
	}
	info, err := u.cache.Put(ctx, *input.Bucket, model.ContentCacheKey(content.ID), bytes.NewReader(body), int64(len(body)))
	if err != nil {
		return s3response.PutObjectOutput{}, err
	}
	contentType := "application/octet-stream"
	if input.ContentType != nil && *input.ContentType != "" {
		contentType = *input.ContentType
	}
	if _, err := u.repos.Objects.CreateVersionAndSetCurrent(ctx, &model.ObjectVersion{
		VersionID:   versionID,
		BucketID:    bucket.ID,
		Key:         *input.Key,
		ContentID:   &content.ID,
		Size:        info.Size,
		ETag:        info.ETag,
		ContentType: contentType,
	}); err != nil {
		return s3response.PutObjectOutput{}, err
	}
	etag := `"` + info.ETag + `"`
	return s3response.PutObjectOutput{ETag: etag, VersionID: versionID, Size: &info.Size}, nil
}

type cancelingDeleteCache struct {
	cache.Cache
	cancel    context.CancelFunc
	deletes   atomic.Int32
	deleteErr error
}

func (c *cancelingDeleteCache) Delete(context.Context, string, string) error {
	c.deletes.Add(1)
	if c.cancel != nil {
		c.cancel()
	}
	return c.deleteErr
}

type contextRecordingDeleteCache struct {
	cache.Cache
	mu       sync.Mutex
	contexts []context.Context
}

func (c *contextRecordingDeleteCache) Delete(ctx context.Context, _, _ string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.contexts = append(c.contexts, ctx)
	return nil
}

func (c *contextRecordingDeleteCache) recordedContexts() []context.Context {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]context.Context(nil), c.contexts...)
}

type selectiveFailingDeleteCache struct {
	cache.Cache
	failKey string
	deletes atomic.Int32
}

func (c *selectiveFailingDeleteCache) Delete(_ context.Context, _, key string) error {
	c.deletes.Add(1)
	if key == c.failKey {
		return errors.New("cache error")
	}
	return nil
}

type storageUploadSelectCounter struct {
	selects atomic.Int32
}

func (c *storageUploadSelectCounter) BeforeQuery(ctx context.Context, event *bun.QueryEvent) context.Context {
	query := strings.ToLower(strings.TrimSpace(event.Query))
	if strings.HasPrefix(query, "select") && (strings.Contains(query, `from "storage_contents"`) || strings.Contains(query, "from storage_contents")) {
		c.selects.Add(1)
	}
	return ctx
}

func (c *storageUploadSelectCounter) AfterQuery(context.Context, *bun.QueryEvent) {}

type fakeAPIProviderIdentityResolver struct {
	identities map[string]*providerIdentityResponse
	requests   [][]string
}

func (f *fakeAPIProviderIdentityResolver) EnrichActors(identities map[string]*providerIdentityResponse) map[string]*providerIdentityResponse {
	ids := make([]string, 0, len(identities))
	out := make(map[string]*providerIdentityResponse)
	for key, identity := range identities {
		ids = append(ids, key)
		out[key] = cloneProviderIdentity(identity)
		if cached := f.identities[key]; cached != nil {
			out[key].FilecoinAddress = cached.FilecoinAddress
			out[key].FilecoinActorID = cached.FilecoinActorID
		}
	}
	f.requests = append(f.requests, ids)
	return out
}

func TestProviderIdentitiesUseSavedRegistryProfile(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	id := onChainID(t, "501")
	if err := repos.Observability.UpsertProviderObservation(context.Background(), time.Now().UTC(), observability.ProviderState{
		ProviderID: id, Status: observability.StatusAvailable,
		Profile: &observability.ProviderProfile{ProviderID: id, Name: "Saved provider", ServiceURL: "https://saved.example", RegistrySnapshot: json.RawMessage(`{"version":1,"pdp_offering":{"location":"C=US","extra_capabilities_hex":{"status":"0x70726f64","binary":"0x00ff"}}}`)},
	}); err != nil {
		t.Fatal(err)
	}
	srv.WithProviderIdentityResolver(&fakeAPIProviderIdentityResolver{identities: map[string]*providerIdentityResponse{"501": {RegistryProviderID: "501", Name: "Stale resolver"}}})
	identity := srv.providerIdentities(context.Background(), []idtypes.OnChainID{id})["501"]
	if identity == nil || identity.Name != "Saved provider" || identity.ServiceURL != "https://saved.example" || identity.Location != "C=US" || identity.ExtraCapabilities["status"] != "prod" || identity.ExtraCapabilities["binary"] != "0x00ff" {
		t.Fatalf("identity = %#v, want saved Registry values", identity)
	}
}

func seedAdminObjectVersion(t *testing.T, db *bun.DB, repos *repository.Repositories, bucket *model.Bucket, key string, size int64, etag, checksum, contentType string, state model.ObjectState) (int64, string) {
	t.Helper()
	versionID := model.NewVersionID()
	version := &model.ObjectVersion{
		VersionID:   versionID,
		BucketID:    bucket.ID,
		Key:         key,
		Size:        size,
		ETag:        etag,
		ContentType: contentType,
	}
	if size > 0 {
		if checksum == "" {
			checksum = "checksum-" + versionID
		}
		requestedCopies := bucket.DefaultCopies
		content, err := repos.Contents.EnsureContent(context.Background(), repository.EnsureContentInput{
			BucketID:        bucket.ID,
			ContentSize:     size,
			Checksum:        testutil.StorageChecksum(checksum),
			RequestedCopies: requestedCopies,
		})
		if err != nil {
			t.Fatalf("Contents.EnsureContent: %v", err)
		}
		version.ContentID = &content.ID
	}
	objID, err := repos.Objects.CreateVersionAndSetCurrent(context.Background(), version)
	if err != nil {
		t.Fatalf("Objects.CreateVersionAndSetCurrent: %v", err)
	}
	if state == model.ObjectStateStored {
		acceptAdminVersionUpload(t, db, repos, versionID, "piece-"+versionID, "https://provider.example/piece/"+versionID)
	}
	return objID, versionID
}

type adminStorageCopySeed struct {
	CopyIndex      int
	ProviderID     idtypes.OnChainID
	DataSetID      idtypes.OnChainID
	PieceID        *idtypes.OnChainID
	TransferMethod model.StorageCopyTransferMethod
	RetrievalURL   string
}

func seedAdminCommittedCopies(t *testing.T, db *bun.DB, repos *repository.Repositories, bucketID int64, contentID int64, pieceCID string, copies []adminStorageCopySeed) {
	t.Helper()
	ctx := context.Background()
	inputs := make([]repository.UploadCopyBindingInput, 0, len(copies))
	for i, copySeed := range copies {
		copyIndex := copySeed.CopyIndex
		if i > 0 && copyIndex == 0 {
			copyIndex = i
		}
		binding, err := repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{
			BucketID:           bucketID,
			ProviderID:         copySeed.ProviderID,
			CopyIndex:          copyIndex,
			CreatedByContentID: contentID,
		})
		if err != nil {
			t.Fatalf("ensure dataset binding: %v", err)
		}
		if err := repos.Contents.MarkDataSetReady(ctx, repository.MarkDataSetReadyInput{ID: binding.ID, DataSetID: copySeed.DataSetID}); err != nil {
			t.Fatalf("mark dataset ready: %v", err)
		}
		transferMethod := copySeed.TransferMethod
		if transferMethod == "" {
			transferMethod = model.StorageCopyTransferMethodPeerPull
			if i == 0 {
				transferMethod = model.StorageCopyTransferMethodIngress
			}
		}
		inputs = append(inputs, repository.UploadCopyBindingInput{
			StorageDataSetID: binding.ID,
			CopyIndex:        copyIndex,
			TransferMethod:   transferMethod,
			ProviderID:       copySeed.ProviderID,
		})
		copies[i].CopyIndex = copyIndex
	}
	if err := repos.Contents.CreateUploadCopiesForBindings(ctx, contentID, inputs); err != nil {
		t.Fatalf("create upload copies: %v", err)
	}
	for _, copySeed := range copies {
		testutil.CommitStorageCopy(t, db, repos, testutil.CommitCopyInput{
			ContentID:    contentID,
			CopyIndex:    copySeed.CopyIndex,
			PieceCID:     pieceCID,
			PieceID:      copySeed.PieceID,
			RetrievalURL: copySeed.RetrievalURL,
		})
	}
}

// adminVersionCacheKey is the content-addressed cache key backing one version.
func adminVersionCacheKey(t *testing.T, repos *repository.Repositories, versionID string) string {
	t.Helper()
	version, err := repos.Objects.GetVersionByID(context.Background(), versionID)
	if err != nil || version == nil {
		t.Fatalf("get version %s: version=%v err=%v", versionID, version, err)
	}
	return version.CacheKey()
}

// adminContentForVersion returns the content a seeded version points at. The
// bytes own their row now, so upload seeding attaches copies to it rather than
// minting a second identity for the same version.
func adminContentForVersion(t *testing.T, repos *repository.Repositories, version *model.ObjectVersion) *model.StorageContent {
	t.Helper()
	if version.ContentID == nil {
		t.Fatalf("version %s has no content", version.VersionID)
	}
	content, err := repos.Contents.GetByID(context.Background(), *version.ContentID)
	if err != nil || content == nil {
		t.Fatalf("get content %d: content=%v err=%v", *version.ContentID, content, err)
	}
	return content
}

// adminSlotBinding returns the data set bound to one of the bucket's replica
// slots, creating it on the given provider only when the slot is still free.
// Slots belong to the bucket, so several contents share the same data sets.
func adminSlotBinding(t *testing.T, repos *repository.Repositories, bucketID int64, copyIndex int, provider string, contentID int64) *model.StorageDataSet {
	t.Helper()
	ctx := context.Background()
	binding, err := repos.Contents.GetDataSetBindingByCopyIndex(ctx, bucketID, copyIndex)
	if err != nil {
		t.Fatalf("load dataset binding %d: %v", copyIndex, err)
	}
	if binding == nil {
		binding, err = repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{
			BucketID: bucketID, ProviderID: onChainID(t, provider), CopyIndex: copyIndex, CreatedByContentID: contentID,
		})
		if err != nil {
			t.Fatalf("ensure dataset binding %d: %v", copyIndex, err)
		}
	}
	return binding
}

func acceptAdminVersionUpload(t *testing.T, db *bun.DB, repos *repository.Repositories, versionID string, pieceCID string, retrievalURL string) *model.StorageContent {
	t.Helper()
	ctx := context.Background()
	version, err := repos.Objects.GetVersionByID(ctx, versionID)
	if err != nil || version == nil {
		t.Fatalf("get version for upload accept: version=%v err=%v", version, err)
	}
	upload := adminContentForVersion(t, repos, version)
	// Accepting content means every requested replica is committed, so the seed
	// follows the content's own durability target rather than assuming one.
	for copyIndex := range max(upload.RequestedCopies, 1) {
		pieceID := onChainIDPtr(t, fmt.Sprintf("1%d", copyIndex))
		binding := adminSlotBinding(t, repos, version.BucketID, copyIndex, fmt.Sprintf("10%d", copyIndex+1), upload.ID)
		providerID := binding.ProviderID
		if binding.DataSetID == nil {
			dataSetID := onChainID(t, fmt.Sprintf("1001%d%d", upload.ID, copyIndex))
			if err := repos.Contents.MarkDataSetReady(ctx, repository.MarkDataSetReadyInput{ID: binding.ID, DataSetID: dataSetID}); err != nil {
				t.Fatalf("mark dataset %d ready: %v", copyIndex, err)
			}
		}
		transferMethod := model.StorageCopyTransferMethodPeerPull
		if copyIndex == 0 {
			transferMethod = model.StorageCopyTransferMethodIngress
		}
		if err := repos.Contents.CreateUploadCopiesForBindings(ctx, upload.ID, []repository.UploadCopyBindingInput{{
			StorageDataSetID: binding.ID,
			CopyIndex:        copyIndex,
			TransferMethod:   transferMethod,
			ProviderID:       providerID,
		}}); err != nil {
			t.Fatalf("create upload copy %d: %v", copyIndex, err)
		}
		testutil.CommitStorageCopy(t, db, repos, testutil.CommitCopyInput{
			ContentID:    upload.ID,
			CopyIndex:    copyIndex,
			PieceCID:     pieceCID,
			PieceID:      pieceID,
			RetrievalURL: retrievalURL,
		})
	}
	if _, err := repos.Contents.BindReadableUploadForContent(ctx, repository.BindReadableUploadInput{
		ContentID: upload.ID,
		BucketID:  version.BucketID,
	}); err != nil {
		t.Fatalf("bind readable upload: %v", err)
	}
	if finalized, _, err := repos.Contents.FinalizeUploadIfTargetCopiesMet(ctx, repository.FinalizeUploadInput{ContentID: upload.ID}); err != nil {
		t.Fatalf("finalize upload: %v", err)
	} else if !finalized {
		t.Fatal("finalize upload = false, want true")
	}
	return upload
}

func bindAdminPartialUpload(t *testing.T, db *bun.DB, repos *repository.Repositories, versionID string) *model.StorageContent {
	t.Helper()
	ctx := context.Background()
	version, err := repos.Objects.GetVersionByID(ctx, versionID)
	if err != nil || version == nil {
		t.Fatalf("get version for partial upload: version=%v err=%v", version, err)
	}
	upload := adminContentForVersion(t, repos, version)
	primary := adminSlotBinding(t, repos, version.BucketID, 0, "101", upload.ID)
	secondary := adminSlotBinding(t, repos, version.BucketID, 1, "202", upload.ID)
	if primary.DataSetID == nil {
		if err := repos.Contents.MarkDataSetReady(ctx, repository.MarkDataSetReadyInput{ID: primary.ID, DataSetID: onChainID(t, "1001"), ClientDataSetID: onChainIDPtr(t, "9001")}); err != nil {
			t.Fatalf("primary dataset ready: %v", err)
		}
	}
	if secondary.DataSetID == nil {
		if err := repos.Contents.MarkDataSetReady(ctx, repository.MarkDataSetReadyInput{ID: secondary.ID, DataSetID: onChainID(t, "1002"), ClientDataSetID: onChainIDPtr(t, "9002")}); err != nil {
			t.Fatalf("secondary dataset ready: %v", err)
		}
	}
	if err := repos.Contents.CreateUploadCopiesForBindings(ctx, upload.ID, []repository.UploadCopyBindingInput{
		{StorageDataSetID: primary.ID, CopyIndex: 0, TransferMethod: model.StorageCopyTransferMethodIngress, ProviderID: primary.ProviderID},
		{StorageDataSetID: secondary.ID, CopyIndex: 1, TransferMethod: model.StorageCopyTransferMethodPeerPull, ProviderID: secondary.ProviderID},
	}); err != nil {
		t.Fatalf("create upload copies: %v", err)
	}
	pieceCID := "piece-partial-" + versionID
	testutil.CommitStorageCopy(t, db, repos, testutil.CommitCopyInput{
		ContentID:    upload.ID,
		CopyIndex:    0,
		PieceCID:     pieceCID,
		PieceID:      onChainIDPtr(t, "301"),
		RetrievalURL: "https://primary.example/piece/" + versionID,
	})
	if _, err := repos.Contents.BindReadableUploadForContent(ctx, repository.BindReadableUploadInput{
		ContentID: upload.ID,
		BucketID:  version.BucketID,
	}); err != nil {
		t.Fatalf("bind primary committed upload: %v", err)
	}
	if err := repos.Contents.MarkUploadCopyFailed(ctx, repository.MarkUploadCopyFailedInput{ContentID: upload.ID, CopyIndex: 1, LastError: "secondary pull: timeout"}); err != nil {
		t.Fatalf("mark secondary failed: %v", err)
	}
	return upload
}

func markAdminStoredOnPrimaryUpload(t *testing.T, db *bun.DB, repos *repository.Repositories, versionID string) *model.StorageContent {
	t.Helper()
	ctx := context.Background()
	version, err := repos.Objects.GetVersionByID(ctx, versionID)
	if err != nil || version == nil {
		t.Fatalf("get version for stored-on-primary upload: version=%v err=%v", version, err)
	}
	upload, err := repos.Contents.EnsureContent(ctx, repository.EnsureContentInput{
		BucketID:        version.BucketID,
		ContentSize:     version.Size,
		Checksum:        testutil.StorageChecksum("checksum-" + version.VersionID),
		RequestedCopies: 3,
	})
	if err != nil {
		t.Fatalf("start stored-on-primary upload attempt: %v", err)
	}
	primary, err := repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{BucketID: version.BucketID, ProviderID: onChainID(t, "101"), CopyIndex: 0, CreatedByContentID: upload.ID})
	if err != nil {
		t.Fatalf("primary binding: %v", err)
	}
	if err := repos.Contents.MarkDataSetReady(ctx, repository.MarkDataSetReadyInput{ID: primary.ID, DataSetID: onChainID(t, "1001"), ClientDataSetID: onChainIDPtr(t, "9001")}); err != nil {
		t.Fatalf("primary dataset ready: %v", err)
	}
	if err := repos.Contents.CreateUploadCopiesForBindings(ctx, upload.ID, []repository.UploadCopyBindingInput{
		{StorageDataSetID: primary.ID, CopyIndex: 0, TransferMethod: model.StorageCopyTransferMethodIngress, ProviderID: onChainID(t, "101")},
	}); err != nil {
		t.Fatalf("create upload copy: %v", err)
	}
	if err := repos.Contents.MarkUploadCopyPieceReady(ctx, repository.MarkUploadCopyPieceReadyInput{
		ContentID:    upload.ID,
		CopyIndex:    0,
		PieceCID:     "piece-primary-" + versionID,
		RetrievalURL: "https://primary.example/piece/" + versionID,
	}); err != nil {
		t.Fatalf("mark primary piece ready: %v", err)
	}
	return upload
}

func markAdminFailedUpload(t *testing.T, db *bun.DB, repos *repository.Repositories, versionID string, message string) *model.StorageContent {
	t.Helper()
	ctx := context.Background()
	version, err := repos.Objects.GetVersionByID(ctx, versionID)
	if err != nil || version == nil {
		t.Fatalf("get version for failed upload: version=%v err=%v", version, err)
	}
	upload := adminContentForVersion(t, repos, version)
	binding, err := repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{
		BucketID:           version.BucketID,
		ProviderID:         onChainID(t, "101"),
		CopyIndex:          0,
		CreatedByContentID: upload.ID,
	})
	if err != nil {
		t.Fatalf("ensure failed upload dataset: %v", err)
	}
	if err := repos.Contents.CreateUploadCopiesForBindings(ctx, upload.ID, []repository.UploadCopyBindingInput{{
		StorageDataSetID: binding.ID,
		CopyIndex:        0,
		TransferMethod:   model.StorageCopyTransferMethodIngress,
		ProviderID:       onChainID(t, "101"),
	}}); err != nil {
		t.Fatalf("create failed upload copy: %v", err)
	}
	if err := repos.Contents.MarkUploadCopyFailed(ctx, repository.MarkUploadCopyFailedInput{ContentID: upload.ID, CopyIndex: 0, LastError: message}); err != nil {
		t.Fatalf("mark failed upload copy: %v", err)
	}
	// Ingest failure is reported to operators from the content, so the copy
	// error is recorded there too, the way the pipeline does it.
	if _, err := db.NewUpdate().Model((*model.StorageContent)(nil)).
		Set("error_message = ?", message).
		Where("id = ?", upload.ID).
		Exec(ctx); err != nil {
		t.Fatalf("record content failure: %v", err)
	}
	return upload
}

func seedCachedDownloadObject(t *testing.T, srv *Server, repos *repository.Repositories, bucketName, key, body string) *cache.ObjectInfo {
	t.Helper()
	ctx := context.Background()
	bucket := &model.Bucket{Name: bucketName, Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	versionID := model.NewVersionID()
	sum := sha256.Sum256([]byte(body))
	content, err := repos.Contents.EnsureContent(ctx, repository.EnsureContentInput{
		BucketID:        bucket.ID,
		ContentSize:     int64(len(body)),
		Checksum:        hex.EncodeToString(sum[:]),
		RequestedCopies: 1,
	})
	if err != nil {
		t.Fatalf("Contents.EnsureContent: %v", err)
	}
	info, err := srv.cache.Put(ctx, bucket.Name, model.ContentCacheKey(content.ID), strings.NewReader(body), int64(len(body)))
	if err != nil {
		t.Fatalf("cache.Put: %v", err)
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, &model.ObjectVersion{
		VersionID:   versionID,
		BucketID:    bucket.ID,
		Key:         key,
		ContentID:   &content.ID,
		Size:        info.Size,
		ETag:        info.ETag,
		ContentType: "text/plain",
	}); err != nil {
		t.Fatalf("Objects.CreateVersionAndSetCurrent: %v", err)
	}
	return info
}

type recordingObjectListRepo struct {
	repository.ObjectRepository

	keys           []string
	listCalls      int
	atOrAfterCalls int
}

func (r *recordingObjectListRepo) scanCalls() int {
	return r.listCalls + r.atOrAfterCalls
}

func (r *recordingObjectListRepo) ListCurrentVersionsByBucket(ctx context.Context, bucketID int64, prefix string, afterKey string, maxKeys int) ([]model.ObjectVersion, error) {
	r.listCalls++
	return r.list(prefix, func(key string) bool {
		return afterKey == "" || key > afterKey
	}, maxKeys), nil
}

func (r *recordingObjectListRepo) ListCurrentVersionsByBucketAtOrAfter(ctx context.Context, bucketID int64, prefix string, fromKey string, maxKeys int) ([]model.ObjectVersion, error) {
	r.atOrAfterCalls++
	return r.list(prefix, func(key string) bool {
		return fromKey == "" || key >= fromKey
	}, maxKeys), nil
}

func (r *recordingObjectListRepo) list(prefix string, include func(string) bool, maxKeys int) []model.ObjectVersion {
	objects := make([]model.ObjectVersion, 0)
	for _, key := range r.keys {
		if prefix != "" && !strings.HasPrefix(key, prefix) {
			continue
		}
		if !include(key) {
			continue
		}
		objects = append(objects, model.ObjectVersion{Key: key})
		if maxKeys > 0 && len(objects) >= maxKeys {
			break
		}
	}
	return objects
}

func TestHandleAPIBuckets_CreateBucket(t *testing.T) {
	srv, repos := newBucketAPITestServerWithS3UsersAndRuntimeCopies(t, 2, "owner-access")

	req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets", strings.NewReader(`{"name":"admin-create-bucket","owner_access_key":"owner-access","default_copies":4,"minimum_durable_copies":2,"provider_selection_strategy":"speed"}`))
	req.Header.Set("Content-Type", "application/json")
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()

	srv.handleAPICreateBucket(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusCreated, rr.Body.String())
	}

	ctx := context.Background()
	bucket, err := repos.Buckets.GetByName(ctx, "admin-create-bucket")
	if err != nil {
		t.Fatalf("GetByName: %v", err)
	}
	if bucket == nil {
		t.Fatal("expected bucket to be created")
	}
	if bucket.Status != model.BucketStatusProvisioning {
		t.Fatalf("bucket status = %s, want %s", bucket.Status, model.BucketStatusProvisioning)
	}
	provisionTask, err := repos.Tasks.GetByIdentity(ctx, model.TaskTypeBucketProvision, "bucket", strconv.FormatInt(bucket.ID, 10), int64(bucket.DefaultCopies))
	if err != nil || provisionTask == nil || provisionTask.Status != model.TaskStatusPending {
		t.Fatalf("bucket provision task = %#v, err=%v", provisionTask, err)
	}
	acl, err := auth.ParseACL(bucket.ACL)
	if err != nil {
		t.Fatalf("ParseACL: %v", err)
	}
	if acl.Owner != "owner-access" {
		t.Fatalf("owner = %q, want owner-access", acl.Owner)
	}
	if bucket.DefaultCopies != 4 {
		t.Fatalf("bucket default_copies = %v, want 4", bucket.DefaultCopies)
	}
	if bucket.ProviderSelectionStrategy != "speed" {
		t.Fatalf("provider preference = %q, want speed", bucket.ProviderSelectionStrategy)
	}
	if bucket.MinimumDurableCopies != 2 {
		t.Fatalf("bucket minimum_durable_copies = %v, want 2", bucket.MinimumDurableCopies)
	}

	var body struct {
		Name           string  `json:"name"`
		OwnerAccessKey *string `json:"owner_access_key"`
		DefaultCopies  int     `json:"default_copies"`
		MinimumCopies  int     `json:"minimum_durable_copies"`
		Strategy       string  `json:"provider_selection_strategy"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("Decode response: %v", err)
	}
	if body.OwnerAccessKey == nil || *body.OwnerAccessKey != "owner-access" {
		t.Fatalf("owner_access_key = %v, want owner-access", body.OwnerAccessKey)
	}
	if body.DefaultCopies != 4 {
		t.Fatalf("copy policy response = %d, want 4", body.DefaultCopies)
	}
	if body.MinimumCopies != 2 {
		t.Fatalf("minimum copy policy response = %d, want 2", body.MinimumCopies)
	}
	if body.Strategy != "speed" {
		t.Fatalf("provider preference response = %q, want speed", body.Strategy)
	}
}

func TestHandleAPIBucketsReportEncryption(t *testing.T) {
	srv, _ := newBucketAPITestServerWithS3Users(t, "owner-access")
	mux := newBucketAPIMux(srv)
	type bucketBody struct {
		Name          string `json:"name"`
		Encrypted     *bool  `json:"encrypted"`
		MaxObjectSize int64  `json:"max_object_size"`
	}
	call := func(method, path, body string, wantStatus int, out any) {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		setBucketWriteHeaders(req)
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, req)
		if rr.Code != wantStatus {
			t.Fatalf("%s %s status = %d, want %d, body=%s", method, path, rr.Code, wantStatus, rr.Body.String())
		}
		if out != nil {
			if err := json.NewDecoder(rr.Body).Decode(out); err != nil {
				t.Fatalf("decoding %s %s: %v", method, path, err)
			}
		}
	}
	requireBucket := func(what string, got bucketBody, encrypted bool) {
		t.Helper()
		if got.Encrypted == nil || *got.Encrypted != encrypted || got.MaxObjectSize != objectlimits.MaxObjectSize(encrypted) {
			t.Fatalf("%s = %+v, want encrypted=%t with its object size limit", what, got, encrypted)
		}
	}

	srv.WithObjectCrypt(testutil.ObjectCrypt())
	var created bucketBody
	call(http.MethodPost, "/api/v1/buckets", `{"name":"encrypted-bucket","owner_access_key":"owner-access","encrypted":true}`, http.StatusCreated, &created)
	requireBucket("created encrypted bucket", created, true)
	call(http.MethodPost, "/api/v1/buckets", `{"name":"plain-bucket","owner_access_key":"owner-access"}`, http.StatusCreated, &created)
	requireBucket("created plain bucket", created, false)
	srv.WithEncryptNewBuckets(true)
	call(http.MethodPost, "/api/v1/buckets", `{"name":"default-bucket","owner_access_key":"owner-access"}`, http.StatusCreated, &created)
	requireBucket("bucket created with encryption by default", created, true)

	// Changing a bucket's policy does not change whether it is encrypted.
	var updated bucketBody
	call(http.MethodPut, "/api/v1/buckets/encrypted-bucket/copy-policy", `{"minimum_durable_copies":1}`, http.StatusOK, &updated)
	requireBucket("updated encrypted bucket", updated, true)

	var detail bucketBody
	call(http.MethodGet, "/api/v1/buckets/encrypted-bucket", "", http.StatusOK, &detail)
	requireBucket("encrypted bucket detail", detail, true)
	var list []bucketBody
	call(http.MethodGet, "/api/v1/buckets", "", http.StatusOK, &list)
	listed := map[string]bucketBody{}
	for _, item := range list {
		listed[item.Name] = item
	}
	requireBucket("listed encrypted bucket", listed["encrypted-bucket"], true)
	requireBucket("listed plain bucket", listed["plain-bucket"], false)
}

func TestHandleAPIBuckets_CreateBucketAllowsInternalRootOwner(t *testing.T) {
	srv, repos := newBucketAPITestServerWithS3Users(t)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets", strings.NewReader(`{"name":"root-owned-bucket","owner_access_key":"`+internalRootOwnerAccessKey+`"}`))
	req.Header.Set("Content-Type", "application/json")
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()

	srv.handleAPICreateBucket(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusCreated, rr.Body.String())
	}
	bucket, err := repos.Buckets.GetByName(context.Background(), "root-owned-bucket")
	if err != nil {
		t.Fatalf("GetByName: %v", err)
	}
	if bucket.OwnerAccessKey == nil || *bucket.OwnerAccessKey != srv.s3RootAccess {
		t.Fatalf("stored owner = %v, want root access", bucket.OwnerAccessKey)
	}
	acl, err := auth.ParseACL(bucket.ACL)
	if err != nil {
		t.Fatalf("ParseACL: %v", err)
	}
	if acl.Owner != srv.s3RootAccess {
		t.Fatalf("ACL owner = %q, want root access", acl.Owner)
	}
	var body struct {
		OwnerAccessKey *string `json:"owner_access_key"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("Decode response: %v", err)
	}
	if body.OwnerAccessKey == nil || *body.OwnerAccessKey != internalRootOwnerAccessKey {
		t.Fatalf("response owner = %v, want internal root token", body.OwnerAccessKey)
	}
}

func TestHandleAPIBuckets_CreateBucketRequiresOwner(t *testing.T) {
	srv, _ := newBucketAPITestServerWithS3Users(t, "owner-access")

	req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets", strings.NewReader(`{"name":"ownerless-bucket"}`))
	req.Header.Set("Content-Type", "application/json")
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()

	srv.handleAPICreateBucket(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusBadRequest, rr.Body.String())
	}
}

func TestHandleAPIBuckets_CreateBucketRejectsUnknownOwner(t *testing.T) {
	srv, _ := newBucketAPITestServerWithS3Users(t, "owner-access")

	req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets", strings.NewReader(`{"name":"unknown-owner-bucket","owner_access_key":"missing-owner"}`))
	req.Header.Set("Content-Type", "application/json")
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()

	srv.handleAPICreateBucket(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusBadRequest, rr.Body.String())
	}
}

func TestHandleAPIBuckets_CreateBucketRejectsMalformedStrictJSON(t *testing.T) {
	srv, _ := newBucketAPITestServerWithS3Users(t, "owner-access")

	for _, tc := range []struct {
		name string
		body string
	}{
		{name: "unknown field", body: `{"name":"strict-bucket","owner_access_key":"owner-access","extra":true}`},
		{name: "trailing object", body: `{"name":"strict-bucket","owner_access_key":"owner-access"} {}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			setBucketWriteHeaders(req)
			rr := httptest.NewRecorder()

			srv.handleAPICreateBucket(rr, req)

			if rr.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusBadRequest, rr.Body.String())
			}
		})
	}
}

func TestHandleAPIBuckets_CreateBucketRejectsInvalidPolicyAndPreference(t *testing.T) {
	srv, repos := newBucketAPITestServerWithS3UsersAndRuntimeCopies(t, 3, "owner-access")
	for _, body := range []string{
		`{"name":"invalid-explicit-minimum","owner_access_key":"owner-access","default_copies":2,"minimum_durable_copies":3}`,
		`{"name":"invalid-inherited-minimum","owner_access_key":"owner-access","minimum_durable_copies":4}`,
		`{"name":"invalid-preference","owner_access_key":"owner-access","provider_selection_strategy":"fastest"}`,
	} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		setBucketWriteHeaders(req)
		rr := httptest.NewRecorder()
		srv.handleAPICreateBucket(rr, req)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("status = %d body=%s, want bad request", rr.Code, rr.Body.String())
		}
	}
	buckets, err := repos.Buckets.List(context.Background())
	if err != nil {
		t.Fatalf("Buckets.List: %v", err)
	}
	if len(buckets) != 0 {
		t.Fatalf("invalid requests created buckets: %#v", buckets)
	}
}

func TestAPIBucketObjects_ActiveBucket(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "objects-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, versionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "kept.txt", 4, "etag-kept", "checksum-kept", "text/plain", model.ObjectStateCached)
	acceptAdminVersionUpload(t, srv.db, repos, versionID, "piece-kept", "https://provider.example/kept")

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/objects-bucket/objects")
	if err != nil {
		t.Fatalf("GET bucket objects: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	var body struct {
		Objects []struct {
			Key              string         `json:"key"`
			CurrentVersionID string         `json:"current_version_id"`
			State            string         `json:"state"`
			Status           string         `json:"status"`
			Location         objectLocation `json:"location"`
		} `json:"objects"`
		Folders []objectFolderItem `json:"folders"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(body.Objects) != 1 {
		t.Fatalf("objects len = %d, want 1", len(body.Objects))
	}
	if body.Objects[0].Key != "kept.txt" {
		t.Fatalf("key = %q, want %q", body.Objects[0].Key, "kept.txt")
	}
	if body.Objects[0].CurrentVersionID == "" {
		t.Fatal("expected current version id")
	}
	if body.Objects[0].Status != "success" {
		t.Fatalf("status = %q, want success", body.Objects[0].Status)
	}
	if body.Objects[0].State != string(model.ObjectStateStored) {
		t.Fatalf("state = %q, want stored", body.Objects[0].State)
	}
	if !body.Objects[0].Location.Cache || !body.Objects[0].Location.Filecoin {
		t.Fatalf("location = %#v, want cache and filecoin", body.Objects[0].Location)
	}
	if len(body.Folders) != 0 {
		t.Fatalf("folders len = %d, want 0 for flat object list", len(body.Folders))
	}
	if body.Folders == nil {
		t.Fatal("folders should be an empty array, not null")
	}

	resp, err = http.Get(ts.URL + "/api/v1/buckets/objects-bucket/objects")
	if err != nil {
		t.Fatalf("GET bucket objects raw: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var raw struct {
		Objects []map[string]any `json:"objects"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		t.Fatalf("Decode raw: %v", err)
	}
	if raw.Objects[0]["state"] != string(model.ObjectStateStored) {
		t.Fatalf("object list state = %#v, want stored", raw.Objects[0]["state"])
	}
	if _, ok := raw.Objects[0]["storage"]; ok {
		t.Fatal("object list exposed storage instead of location")
	}
	if _, ok := raw.Objects[0]["attention"]; ok {
		t.Fatal("object list exposed attention")
	}
}

func TestAPIBucketDetail(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "detail-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}

	for _, tc := range []struct {
		key  string
		size int64
	}{
		{key: "a.txt", size: 5},
		{key: "b.txt", size: 7},
	} {
		seedAdminObjectVersion(t, srv.db, repos, bucket, tc.key, tc.size, tc.key, tc.key, "text/plain", model.ObjectStateCached)
	}

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/detail-bucket")
	if err != nil {
		t.Fatalf("GET bucket detail: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	var body struct {
		ID             int64  `json:"id"`
		Name           string `json:"name"`
		Status         string `json:"status"`
		ObjectCount    int64  `json:"object_count"`
		TotalSizeBytes int64  `json:"total_size_bytes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}

	if body.ID != bucket.ID {
		t.Fatalf("id = %d, want %d", body.ID, bucket.ID)
	}
	if body.Name != bucket.Name {
		t.Fatalf("name = %q, want %q", body.Name, bucket.Name)
	}
	if body.Status != string(bucket.Status) {
		t.Fatalf("status = %q, want %q", body.Status, bucket.Status)
	}
	if body.ObjectCount != 2 {
		t.Fatalf("object_count = %d, want 2", body.ObjectCount)
	}
	if body.TotalSizeBytes != 12 {
		t.Fatalf("total_size_bytes = %d, want 12", body.TotalSizeBytes)
	}
}

func TestAPIBucketSetupMessagesUseProvisioningTaskReasons(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	mux := newBucketAPIMux(srv)
	cases := []struct {
		name   string
		reason string
		failed bool
		ready  bool
		want   string
	}{
		{"speed", "provider_speed_tests", false, false, "Waiting for provider speed tests"},
		{"providers", "providers", false, false, "Waiting for available storage providers"},
		{"funding", "funding", false, false, "Waiting for Filecoin funding"},
		{"storage", "storage_service", false, false, "Preparing bucket storage"},
		{"unknown", "private_internal_reason", false, false, "Preparing bucket storage"},
		{"failed", "providers", true, false, "Bucket setup failed. Use Retry in Tasks."},
		{"ready", "provider_speed_tests", false, true, ""},
	}
	for _, tc := range cases {
		bucket := &model.Bucket{Name: "setup-" + tc.name, Status: model.BucketStatusProvisioning, DefaultCopies: 1, MinimumDurableCopies: 1}
		if tc.ready {
			bucket.Status = model.BucketStatusReady
		}
		if err := repos.Buckets.Create(t.Context(), bucket); err != nil {
			t.Fatal(err)
		}
		now := time.Now().UTC()
		raw := "private task error and message"
		task := &model.Task{
			Type: model.TaskTypeBucketProvision, InputVersion: 1, SubjectType: "bucket", SubjectKey: strconv.FormatInt(bucket.ID, 10),
			Input: json.RawMessage(`{}`), Runtime: json.RawMessage(`{}`), Status: model.TaskStatusPending,
			ResumeMode: model.TaskResumeModeExecute, AvailableAt: now, WaitReason: &tc.reason, LastError: &raw, StatusMessage: &raw,
		}
		if tc.failed {
			task.Status, task.FinishedAt = model.TaskStatusFailed, &now
		}
		if _, err := srv.db.NewInsert().Model(task).Exec(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	list := httptest.NewRecorder()
	mux.ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/api/v1/buckets", nil))
	if list.Code != http.StatusOK {
		t.Fatalf("list status=%d, body=%s", list.Code, list.Body.String())
	}
	var items []bucketListItem
	if err := json.Unmarshal(list.Body.Bytes(), &items); err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		i := slices.IndexFunc(items, func(item bucketListItem) bool { return item.Name == "setup-"+tc.name })
		if i < 0 || items[i].SetupMessage != tc.want {
			t.Fatalf("list bucket %s setup message, want %q: %#v", tc.name, tc.want, items)
		}
		detail := httptest.NewRecorder()
		mux.ServeHTTP(detail, httptest.NewRequest(http.MethodGet, "/api/v1/buckets/setup-"+tc.name, nil))
		if detail.Code != http.StatusOK {
			t.Fatalf("detail status=%d, body=%s", detail.Code, detail.Body.String())
		}
		var body bucketDetailResponse
		if err := json.Unmarshal(detail.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if body.SetupMessage != tc.want {
			t.Fatalf("detail bucket %s setup message=%q, want %q", tc.name, body.SetupMessage, tc.want)
		}
		if tc.ready && bytes.Contains(detail.Body.Bytes(), []byte(`"setup_message"`)) {
			t.Fatal("ready bucket exposed a setup message")
		}
	}
	if strings.Contains(list.Body.String(), "private") {
		t.Fatalf("bucket list exposed task internals: %s", list.Body.String())
	}
}

func TestAPIBucketDetail_IncludesProviderDataSets(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	identityResolver := &fakeAPIProviderIdentityResolver{
		identities: map[string]*providerIdentityResponse{
			"101": {
				RegistryProviderID:     "101",
				Name:                   "alpha-pdp",
				ServiceProviderAddress: "0x1111111111111111111111111111111111111111",
				FilecoinActorID:        "f01234",
				ServiceURL:             "https://alpha.example",
				Location:               "C=US;ST=California;L=San Francisco",
				ExtraCapabilities:      map[string]string{"serviceStatus": "prod"},
			},
		},
	}
	srv.WithProviderIdentityResolver(identityResolver)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "detail-datasets-bucket", Status: model.BucketStatusActive, DefaultCopies: 2, MinimumDurableCopies: 2}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	upload := insertAdminStorageContentSnapshot(t, srv.db, bucket.ID, "01J000000000000000DATASET1", 1, "checksum-dataset-detail", 3)
	pieceCID := "bafk2bzacedatasetdetail"
	seedAdminCommittedCopies(t, srv.db, repos, bucket.ID, upload.ID, pieceCID, []adminStorageCopySeed{
		{ProviderID: onChainID(t, "101"), DataSetID: onChainID(t, "1001"), PieceID: onChainIDPtr(t, "2001"), TransferMethod: model.StorageCopyTransferMethodIngress, RetrievalURL: "https://provider.example/1"},
		{ProviderID: onChainID(t, "202"), DataSetID: onChainID(t, "2002"), PieceID: onChainIDPtr(t, "3001"), TransferMethod: model.StorageCopyTransferMethodPeerPull, RetrievalURL: "https://provider.example/2"},
	})
	summaries, err := repos.Contents.ListDataSetSummaries(ctx, bucket.ID)
	if err != nil {
		t.Fatalf("ListDataSetSummaries: %v", err)
	}
	if _, err := srv.db.NewUpdate().Model((*model.StorageDataSet)(nil)).
		Set("tx_hash = ?", "0xdataset-submitted").Set("confirmed_tx_hash = ?", "0xdataset-confirmed").
		Where("id = ?", summaries[0].ID).Exec(ctx); err != nil {
		t.Fatal(err)
	}
	checkedAt := time.Now().UTC()
	if err := repos.Observability.ReplaceDataSetStates(ctx, checkedAt, []observability.DataSetState{
		{
			LocalDataSetID: summaries[0].ID,
			BucketID:       bucket.ID,
			BucketName:     bucket.Name,
			CopyIndex:      summaries[0].CopyIndex,
			ProviderID:     summaries[0].ProviderID,
			ChainDataSetID: summaries[0].DataSetID,
			LocalStatus:    summaries[0].Status,
			Status:         observability.StatusDegraded,
			ReasonCodes:    []observability.ReasonCode{observability.ReasonChainDataSetUnmanaged},
			LastCheckedAt:  checkedAt,
			Evidence:       map[string]any{},
		},
	}); err != nil {
		t.Fatalf("ReplaceDataSetStates: %v", err)
	}
	srv.WithObservability(observability.NewService(observability.ServiceOptions{
		Store:           repos.Observability,
		RefreshInterval: time.Hour,
	}))

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/detail-datasets-bucket")
	if err != nil {
		t.Fatalf("GET bucket detail: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	payload, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	var raw struct {
		DataSets []map[string]json.RawMessage `json:"data_sets"`
	}
	if err := json.Unmarshal(payload, &raw); err != nil {
		t.Fatalf("Unmarshal raw: %v", err)
	}
	if len(raw.DataSets) != 2 {
		t.Fatalf("raw data_sets length = %d, want 2", len(raw.DataSets))
	}
	if string(raw.DataSets[0]["tx_hash"]) != `"0xdataset-submitted"` || string(raw.DataSets[0]["confirmed_tx_hash"]) != `"0xdataset-confirmed"` ||
		string(raw.DataSets[1]["tx_hash"]) != "null" || string(raw.DataSets[1]["confirmed_tx_hash"]) != "null" {
		t.Fatalf("dataset transaction fields = %s", payload)
	}
	if _, ok := raw.DataSets[0]["avail"+"ability"]; ok {
		t.Fatalf("legacy data set field is present: %s", payload)
	}
	if _, ok := raw.DataSets[0]["observability"]; ok {
		t.Fatalf("internal data set field is present: %s", payload)
	}
	for _, dataSet := range raw.DataSets {
		if _, ok := dataSet["upload_speed_test"]; ok {
			t.Fatalf("unrecorded upload speed has a result: %s", payload)
		}
		if _, ok := dataSet["upload_speed_unavailable_reason"]; ok {
			t.Fatalf("available upload speed lookup has an error: %s", payload)
		}
	}

	var body struct {
		DataSets []struct {
			CopyIndex        int                       `json:"copy_index"`
			ProviderID       string                    `json:"provider_id"`
			ProviderIdentity *providerIdentityResponse `json:"provider_identity"`
			DataSetID        string                    `json:"data_set_id"`
			Status           string                    `json:"status"`
			StorageHealth    *struct {
				Status      string                     `json:"status"`
				ReasonCodes []observability.ReasonCode `json:"reason_codes"`
				Stale       bool                       `json:"stale"`
			} `json:"storage_health"`
		} `json:"data_sets"`
	}
	if err := json.Unmarshal(payload, &body); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if len(body.DataSets) != 2 {
		t.Fatalf("data_sets len = %d, want 2", len(body.DataSets))
	}
	if body.DataSets[0].CopyIndex != 0 || body.DataSets[0].ProviderID != "101" || body.DataSets[0].DataSetID != "1001" || body.DataSets[0].Status != string(model.StorageDataSetStatusReady) {
		t.Fatalf("first data set = %#v, want provider scoped data set", body.DataSets[0])
	}
	if body.DataSets[0].ProviderIdentity != nil {
		t.Fatalf("provider_identity = %#v, want no identity without a saved Registry profile", body.DataSets[0].ProviderIdentity)
	}
	if body.DataSets[0].StorageHealth == nil ||
		body.DataSets[0].StorageHealth.Status != string(observability.StatusDegraded) ||
		!reflect.DeepEqual(body.DataSets[0].StorageHealth.ReasonCodes, []observability.ReasonCode{observability.ReasonChainDataSetUnmanaged}) ||
		body.DataSets[0].StorageHealth.Stale {
		t.Fatalf("storage_health = %#v, want fresh degraded data set storage health", body.DataSets[0].StorageHealth)
	}
	if body.DataSets[1].ProviderID != "202" || body.DataSets[1].ProviderIdentity != nil {
		t.Fatalf("second data set = %#v, want provider_id compatibility without identity when lookup fails", body.DataSets[1])
	}
	if len(identityResolver.requests) != 0 {
		t.Fatalf("provider identity requests = %#v, want no Registry fallback", identityResolver.requests)
	}
	for _, provider := range []struct{ id, serviceURL string }{{"101", "https://alpha.example"}, {"202", "https://beta.example"}} {
		id := onChainID(t, provider.id)
		if err := repos.Observability.UpsertProviderObservation(ctx, checkedAt, observability.ProviderState{
			ProviderID: id, Status: observability.StatusAvailable,
			Profile: &observability.ProviderProfile{ProviderID: id, ServiceURL: provider.serviceURL, RegistrySnapshot: json.RawMessage(`{"version":1}`)},
		}); err != nil {
			t.Fatal(err)
		}
	}
	seedReplacementProviderSpeed(t, srv, "101", "https://alpha.example")
	seedReplacementProviderSpeed(t, srv, "202", "https://previous-beta.example")
	loadDataSets := func(t *testing.T) []storageDataSetSummaryResponse {
		t.Helper()
		rr := httptest.NewRecorder()
		newBucketAPIMux(srv).ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/v1/buckets/detail-datasets-bucket", nil))
		var speeds struct {
			DataSets []storageDataSetSummaryResponse `json:"data_sets"`
		}
		decodeJSON(t, rr, &speeds)
		if rr.Code != http.StatusOK || len(speeds.DataSets) != 2 {
			t.Fatalf("data set speeds = %d %s", rr.Code, rr.Body.String())
		}
		return speeds.DataSets
	}
	speeds := loadDataSets(t)
	current, stale := speeds[0].UploadSpeedTest, speeds[1].UploadSpeedTest
	if current == nil || current.State != "succeeded" || current.BytesPerSecond == nil || *current.BytesPerSecond != providerbenchmark.SampleBytes {
		t.Fatalf("current provider speed = %#v", current)
	}
	if stale == nil || stale.State != "stale" || stale.BytesPerSecond != nil {
		t.Fatalf("changed provider URL speed = %#v", stale)
	}
	profiles, speedTests := repos.Observability, repos.ProviderUploadSpeed
	for _, scenario := range []struct {
		name     string
		profiles repository.ObservabilityRepository
		speeds   repository.ProviderUploadSpeedRepository
	}{
		{name: "profile lookup failed", profiles: unavailableTaskProviderProfiles{ObservabilityRepository: profiles}, speeds: speedTests},
		{name: "speed lookup failed", profiles: profiles, speeds: failingUploadSpeedList{ProviderUploadSpeedRepository: speedTests}},
		{name: "profile repository missing", speeds: speedTests},
		{name: "speed repository missing", profiles: profiles},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			repos.Observability, repos.ProviderUploadSpeed = scenario.profiles, scenario.speeds
			t.Cleanup(func() { repos.Observability, repos.ProviderUploadSpeed = profiles, speedTests })
			for _, dataSet := range loadDataSets(t) {
				if dataSet.UploadSpeedTest != nil || dataSet.UploadSpeedUnavailableReason != "Could not load upload speed. Refresh to try again." {
					t.Fatalf("unavailable upload speed = %#v", dataSet)
				}
			}
		})
	}
	for i, dataSet := range loadDataSets(t) {
		if dataSet.UploadSpeedUnavailableReason != "" || dataSet.UploadSpeedTest == nil || dataSet.UploadSpeedTest.State != speeds[i].UploadSpeedTest.State {
			t.Fatalf("recovered upload speed = %#v", dataSet)
		}
	}
}

func TestAPIBucketDetail_DataSetStorageHealthQueryFailureReturnsUnknownPlaceholder(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "detail-datasets-storage-health-error", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	upload := insertAdminStorageContentSnapshot(t, srv.db, bucket.ID, "01J000000000000000AVAILERR", 1, "checksum-dataset-storage-health-error", 1)
	seedAdminCommittedCopies(t, srv.db, repos, bucket.ID, upload.ID, "bafk2bzacestoragehealtherror", []adminStorageCopySeed{
		{ProviderID: onChainID(t, "101"), DataSetID: onChainID(t, "1001"), PieceID: onChainIDPtr(t, "2001"), TransferMethod: model.StorageCopyTransferMethodIngress, RetrievalURL: "https://provider.example/1"},
	})
	srv.WithObservability(observability.NewService(observability.ServiceOptions{
		Store: &bucketStorageHealthErrorStore{err: errors.New("database password leaked detail")},
	}))

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/detail-datasets-storage-health-error")
	if err != nil {
		t.Fatalf("GET bucket detail: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	var body struct {
		DataSets []struct {
			StorageHealth *struct {
				Status      string                     `json:"status"`
				ReasonCodes []observability.ReasonCode `json:"reason_codes"`
				LastError   string                     `json:"last_error"`
			} `json:"storage_health"`
		} `json:"data_sets"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(body.DataSets) != 1 {
		t.Fatalf("data_sets len = %d, want 1", len(body.DataSets))
	}
	info := body.DataSets[0].StorageHealth
	if info == nil || info.Status != string(observability.StatusUnknown) || len(info.ReasonCodes) != 0 || info.LastError != "storage health query failed" {
		t.Fatalf("storage_health = %#v, want sanitized unknown placeholder", info)
	}
	if strings.Contains(info.LastError, "password") {
		t.Fatalf("storage health last_error leaked detail: %q", info.LastError)
	}
}

func TestDataSetStorageHealthInfoEncodesEmptyReasonCodesArray(t *testing.T) {
	checkedAt := time.Date(2026, 5, 24, 12, 0, 0, 123456789, time.UTC)
	hasActivePieces := true
	srv := (&Server{logger: testLogger()}).
		WithObservability(observability.NewService(observability.ServiceOptions{RefreshInterval: time.Hour}))

	info := srv.dataSetStorageHealthInfo(observability.DataSetObservation{
		Facts: observability.DataSetFacts{
			LocalDataSetID:  1,
			HasActivePieces: &hasActivePieces,
		},
		Signal: observability.Signal{
			Status:      observability.StatusAvailable,
			ReasonCodes: []observability.ReasonCode{},
			Freshness: observability.Freshness{
				LastCheckedAt: &checkedAt,
				Warnings:      []observability.FreshnessWarning{},
			},
		},
	})
	body, err := json.Marshal(info)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if strings.Contains(string(body), `"reason_codes":null`) {
		t.Fatalf("storage health reason_codes encoded as null: %s", body)
	}
	if !strings.Contains(string(body), `"reason_codes":[]`) {
		t.Fatalf("storage health reason_codes should be an empty array: %s", body)
	}
	if !strings.Contains(string(body), `"has_active_pieces":true`) {
		t.Fatalf("storage health should include active piece presence: %s", body)
	}
}

func TestAPIBucketsStorageHealthSummaryUsesRetainedVersionRisk(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "storage-health-summary-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	testutil.OpenBucketReplicaSlots(t, srv.db, bucket.ID, 2)
	seedAdminObjectVersion(t, srv.db, repos, bucket, "stored.txt", 4, "etag-storage-health", "checksum-storage-health", "text/plain", model.ObjectStateStored)
	unreferencedUpload := insertAdminStorageContentSnapshot(t, srv.db, bucket.ID, "01J0000000000000000APISH0", 1, "checksum-unreferenced-storage-health", 1)
	if _, err := repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{
		BucketID:           bucket.ID,
		ProviderID:         onChainID(t, "202"),
		CopyIndex:          1,
		CreatedByContentID: unreferencedUpload.ID,
	}); err != nil {
		t.Fatalf("EnsureDataSetBinding unreferenced: %v", err)
	}
	checkedAt := time.Now().UTC()
	replaceBucketDataSetObservability(t, repos, bucket.ID, observability.StatusUnavailable, []observability.ReasonCode{observability.ReasonChainDataSetMissing}, checkedAt)
	srv.WithObservability(observability.NewService(observability.ServiceOptions{
		Store:           repos.Observability,
		RefreshInterval: time.Hour,
	}))

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets")
	if err != nil {
		t.Fatalf("GET buckets: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	var rawList []map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&rawList); err != nil {
		t.Fatalf("Decode raw list: %v", err)
	}
	var rawBucket map[string]any
	for _, item := range rawList {
		if item["name"] == bucket.Name {
			rawBucket = item
			break
		}
	}
	if rawBucket == nil {
		t.Fatalf("bucket list missing %s: %#v", bucket.Name, rawList)
	}
	if _, ok := rawBucket["copy_health"]; ok {
		t.Fatalf("list includes legacy copy_health: %#v", rawBucket)
	}
	assertNoLegacyBucketStorageHealthFields(t, rawBucket)
	rawBytes, err := json.Marshal(rawList)
	if err != nil {
		t.Fatalf("Marshal raw list: %v", err)
	}
	var listBody []struct {
		Name          string                     `json:"name"`
		StorageHealth apiBucketStorageHealthBody `json:"storage_health"`
	}
	if err := json.Unmarshal(rawBytes, &listBody); err != nil {
		t.Fatalf("Decode list: %v", err)
	}
	var listHealth *apiBucketStorageHealthBody
	for i := range listBody {
		if listBody[i].Name == bucket.Name {
			listHealth = &listBody[i].StorageHealth
		}
	}
	if listHealth == nil {
		t.Fatalf("bucket list missing %s: %#v", bucket.Name, listBody)
	}
	assertUnavailableBucketStorageHealth(t, *listHealth, observability.ReasonChainDataSetMissing)

	resp, err = http.Get(ts.URL + "/api/v1/buckets/" + bucket.Name)
	if err != nil {
		t.Fatalf("GET bucket detail: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("detail status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	var rawDetail map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&rawDetail); err != nil {
		t.Fatalf("Decode raw detail: %v", err)
	}
	if _, ok := rawDetail["copy_health"]; ok {
		t.Fatalf("detail includes legacy copy_health: %#v", rawDetail)
	}
	assertNoLegacyBucketStorageHealthFields(t, rawDetail)
	rawDetailBytes, err := json.Marshal(rawDetail)
	if err != nil {
		t.Fatalf("Marshal raw detail: %v", err)
	}
	var detailBody struct {
		StorageHealth apiBucketStorageHealthBody `json:"storage_health"`
		DataSets      []struct {
			StorageHealth *struct {
				Status string `json:"status"`
			} `json:"storage_health"`
		} `json:"data_sets"`
	}
	if err := json.Unmarshal(rawDetailBytes, &detailBody); err != nil {
		t.Fatalf("Decode detail: %v", err)
	}
	assertUnavailableBucketStorageHealth(t, detailBody.StorageHealth, observability.ReasonChainDataSetMissing)
	if len(detailBody.DataSets) == 0 || detailBody.DataSets[0].StorageHealth == nil {
		t.Fatalf("detail data set storage health missing: %#v", detailBody.DataSets)
	}
}

func TestCopyHealthSummaryIgnoresExtraCopyRowsAfterRequestedCopiesMet(t *testing.T) {
	checkedAt := time.Now().UTC()
	staleCheckedAt := checkedAt.Add(-3 * time.Hour)
	bucketID := int64(1)
	contentID := int64(10)
	requestedCopies := 2
	versionID := "01J0000000000000000COPYOK"
	firstLocalDataSetID := int64(101)
	secondLocalDataSetID := int64(102)
	staleLocalDataSetID := int64(103)
	firstProviderID := idtypes.NewOnChainID(1001)
	secondProviderID := idtypes.NewOnChainID(1002)
	staleProviderID := idtypes.NewOnChainID(1003)
	firstDataSetID := idtypes.NewOnChainID(2001)
	secondDataSetID := idtypes.NewOnChainID(2002)
	staleDataSetID := idtypes.NewOnChainID(2003)
	firstPieceID := idtypes.NewOnChainID(3001)
	secondPieceID := idtypes.NewOnChainID(3002)
	stalePieceID := idtypes.NewOnChainID(3003)
	firstRetrievalURL := "https://provider.example/one"
	secondRetrievalURL := "https://provider.example/two"
	staleRetrievalURL := "https://provider.example/stale"
	failedStatus := model.StorageCopyStatusFailed
	committedStatus := model.StorageCopyStatusCommitted
	failedCopyIndex := 2
	staleCopyIndex := 3
	firstCopyIndex := 0
	secondCopyIndex := 1

	summaries := copyHealthSummariesByBucket([]copyHealthFact{
		{
			BucketID:        bucketID,
			VersionID:       versionID,
			ContentID:       &contentID,
			RequestedCopies: requestedCopies,
			CopyIndex:       &firstCopyIndex,
			CopyStatus:      &committedStatus,
			ProviderID:      &firstProviderID,
			LocalDataSetID:  &firstLocalDataSetID,
			ChainDataSetID:  &firstDataSetID,
			PieceID:         &firstPieceID,
			RetrievalURL:    &firstRetrievalURL,
		},
		{
			BucketID:        bucketID,
			VersionID:       versionID,
			ContentID:       &contentID,
			RequestedCopies: requestedCopies,
			CopyIndex:       &secondCopyIndex,
			CopyStatus:      &committedStatus,
			ProviderID:      &secondProviderID,
			LocalDataSetID:  &secondLocalDataSetID,
			ChainDataSetID:  &secondDataSetID,
			PieceID:         &secondPieceID,
			RetrievalURL:    &secondRetrievalURL,
		},
		{
			BucketID:        bucketID,
			VersionID:       versionID,
			ContentID:       &contentID,
			RequestedCopies: requestedCopies,
			CopyIndex:       &failedCopyIndex,
			CopyStatus:      &failedStatus,
		},
		{
			BucketID:        bucketID,
			VersionID:       versionID,
			ContentID:       &contentID,
			RequestedCopies: requestedCopies,
			CopyIndex:       &staleCopyIndex,
			CopyStatus:      &committedStatus,
			ProviderID:      &staleProviderID,
			LocalDataSetID:  &staleLocalDataSetID,
			ChainDataSetID:  &staleDataSetID,
			PieceID:         &stalePieceID,
			RetrievalURL:    &staleRetrievalURL,
		},
	}, map[int64]observability.DataSetObservation{
		firstLocalDataSetID:  copyHealthDataSetObservationForTest(firstLocalDataSetID, checkedAt),
		secondLocalDataSetID: copyHealthDataSetObservationForTest(secondLocalDataSetID, checkedAt),
		staleLocalDataSetID:  copyHealthDataSetObservationForTest(staleLocalDataSetID, staleCheckedAt),
	}, false, time.Hour)

	health := summaries[bucketID]
	if health.Status != string(observability.StatusAvailable) ||
		health.TotalObjects != 1 ||
		health.UnhealthyObjects != 0 ||
		health.RequestedCopies != 2 ||
		health.ReadableCopies != 2 ||
		health.PendingCopies != 0 ||
		health.FailedCopies != 0 ||
		health.UnknownCopies != 0 ||
		health.Stale ||
		health.LastCheckedAt != checkedAt.Format(time.RFC3339) ||
		len(health.ReasonCodes) != 0 {
		t.Fatalf("copy_health = %#v, want requested copies met without extra failed row counted", health)
	}
}

func TestCopyHealthSummaryTreatsUnobservedCommittedCopyAsNotVerified(t *testing.T) {
	bucketID := int64(1)
	contentID := int64(10)
	requestedCopies := 1
	versionID := "01J0000000000000000COPYNV"
	localDataSetID := int64(101)
	providerID := idtypes.NewOnChainID(1001)
	dataSetID := idtypes.NewOnChainID(2001)
	pieceID := idtypes.NewOnChainID(3001)
	retrievalURL := "https://provider.example/unverified"
	copyIndex := 0
	committedStatus := model.StorageCopyStatusCommitted

	summaries := copyHealthSummariesByBucket([]copyHealthFact{{
		BucketID:        bucketID,
		VersionID:       versionID,
		ContentID:       &contentID,
		RequestedCopies: requestedCopies,
		CopyIndex:       &copyIndex,
		CopyStatus:      &committedStatus,
		ProviderID:      &providerID,
		LocalDataSetID:  &localDataSetID,
		ChainDataSetID:  &dataSetID,
		PieceID:         &pieceID,
		RetrievalURL:    &retrievalURL,
	}}, nil, false, time.Hour)

	health := summaries[bucketID]
	if health.Status != string(observability.StatusUnknown) ||
		health.TotalObjects != 1 ||
		health.UnhealthyObjects != 1 ||
		health.RequestedCopies != 1 ||
		health.ReadableCopies != 0 ||
		health.UnknownCopies != 1 ||
		hasReason(health.ReasonCodes, observability.ReasonCopyUnderReplicated) ||
		!hasReason(health.ReasonCodes, observability.ReasonCopyObservationMissing) {
		t.Fatalf("copy_health = %#v, want unobserved committed copy marked not verified without under-replication", health)
	}
}

func TestAPIBucketsCopyHealthObservabilityFailureReturnsUnknown(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "copy-health-observability-error", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, versionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "file.txt", 1, "etag-copy-health-error", "checksum-copy-health-error", "text/plain", model.ObjectStateStored)
	srv.WithObservability(observability.NewService(observability.ServiceOptions{
		Store: &bucketStorageHealthErrorStore{err: errors.New("database password leaked copy health")},
	}))

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/" + bucket.Name + "/objects/provenance?version_id=" + url.QueryEscape(versionID))
	if err != nil {
		t.Fatalf("GET provenance: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	var body struct {
		CopyHealth apiCopyHealthBody `json:"copy_health"`
		Copies     []struct {
			Health apiCopyHealthBody `json:"health"`
		} `json:"copies"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if body.CopyHealth.Status != string(observability.StatusUnknown) || body.CopyHealth.LastError != "copy health query failed" {
		t.Fatalf("copy_health = %#v, want sanitized unknown placeholder", body.CopyHealth)
	}
	if strings.Contains(body.CopyHealth.LastError, "password") {
		t.Fatalf("copy health last_error leaked detail: %q", body.CopyHealth.LastError)
	}
	if len(body.Copies) == 0 || body.Copies[0].Health.Status != string(observability.StatusUnknown) {
		t.Fatalf("copy health = %#v, want unknown copy health", body.Copies)
	}
}

func TestAPIBucketObjectProvenanceUsesStoredCopyHealthObservations(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "stored-copy-health-observation", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, versionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "file.txt", 1, "etag-stored-copy-health", "checksum-stored-copy-health", "text/plain", model.ObjectStateStored)
	replaceBucketDataSetObservability(t, repos, bucket.ID, observability.StatusAvailable, nil, time.Now().UTC())

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/" + bucket.Name + "/objects/provenance?version_id=" + url.QueryEscape(versionID))
	if err != nil {
		t.Fatalf("GET provenance: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	var body struct {
		CopyHealth apiCopyHealthBody `json:"copy_health"`
		Copies     []struct {
			Health apiCopyHealthBody `json:"health"`
		} `json:"copies"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if body.CopyHealth.Status != string(observability.StatusAvailable) ||
		body.CopyHealth.TotalObjects != 1 ||
		body.CopyHealth.UnhealthyObjects != 0 ||
		body.CopyHealth.ReadableCopies != 1 ||
		body.CopyHealth.UnknownCopies != 0 ||
		len(body.CopyHealth.ReasonCodes) != 0 {
		t.Fatalf("copy_health = %#v, want stored observation to make provenance health available", body.CopyHealth)
	}
	if len(body.Copies) != 1 || body.Copies[0].Health.Status != string(observability.StatusAvailable) {
		t.Fatalf("copy health = %#v, want available copy health from stored observation", body.Copies)
	}
}

func TestAPIBucketsStorageHealthSummaryFailureReturnsUnknown(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "storage-health-summary-error", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	repos.Contents = failingBucketStorageHealthUploadRepo{StorageContentRepository: repos.Contents}

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets")
	if err != nil {
		t.Fatalf("GET buckets: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	var listBody []struct {
		Name          string                     `json:"name"`
		StorageHealth apiBucketStorageHealthBody `json:"storage_health"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&listBody); err != nil {
		t.Fatalf("Decode list: %v", err)
	}
	var listHealth *apiBucketStorageHealthBody
	for i := range listBody {
		if listBody[i].Name == bucket.Name {
			listHealth = &listBody[i].StorageHealth
			break
		}
	}
	if listHealth == nil {
		t.Fatalf("bucket %q not found in list response", bucket.Name)
	}
	if listHealth.Status != string(observability.StatusUnknown) || listHealth.LastError != "storage health query failed" || strings.Contains(listHealth.LastError, "password") {
		t.Fatalf("list storage_health = %#v, want sanitized unknown query failure", *listHealth)
	}

	resp, err = http.Get(ts.URL + "/api/v1/buckets/" + bucket.Name)
	if err != nil {
		t.Fatalf("GET bucket detail: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("detail status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	var detailBody struct {
		StorageHealth apiBucketStorageHealthBody `json:"storage_health"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&detailBody); err != nil {
		t.Fatalf("Decode detail: %v", err)
	}
	if detailBody.StorageHealth.Status != string(observability.StatusUnknown) ||
		detailBody.StorageHealth.LastError != "storage health query failed" ||
		strings.Contains(detailBody.StorageHealth.LastError, "password") {
		t.Fatalf("detail storage_health = %#v, want sanitized unknown query failure", detailBody.StorageHealth)
	}
}

func TestAPIBucketsStorageHealthNoUploadObjectHasNoDataRisk(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "storage-health-no-upload", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, versionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "cached.txt", 1, "etag-no-upload-health", "checksum-no-upload-health", "text/plain", model.ObjectStateCached)

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/" + bucket.Name)
	if err != nil {
		t.Fatalf("GET bucket detail: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("detail status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	var rawDetail map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&rawDetail); err != nil {
		t.Fatalf("Decode raw detail: %v", err)
	}
	if _, ok := rawDetail["copy_health"]; ok {
		t.Fatalf("detail includes legacy copy_health: %#v", rawDetail)
	}
	rawDetailBytes, err := json.Marshal(rawDetail)
	if err != nil {
		t.Fatalf("Marshal raw detail: %v", err)
	}
	var detailBody struct {
		StorageHealth apiBucketStorageHealthBody `json:"storage_health"`
	}
	if err := json.Unmarshal(rawDetailBytes, &detailBody); err != nil {
		t.Fatalf("Decode detail: %v", err)
	}
	if detailBody.StorageHealth.Status != string(observability.StatusAvailable) ||
		detailBody.StorageHealth.AffectedVersionsCapped != 0 ||
		detailBody.StorageHealth.AffectedVersionsCap != 200 ||
		detailBody.StorageHealth.AffectedVersionsExceedsCap ||
		detailBody.StorageHealth.AbnormalDataSets != 0 ||
		len(detailBody.StorageHealth.ReasonCodes) != 0 {
		t.Fatalf("storage_health = %#v, want no-upload object excluded from bucket data risk", detailBody.StorageHealth)
	}

	resp, err = http.Get(ts.URL + "/api/v1/buckets/" + bucket.Name + "/objects/provenance?version_id=" + url.QueryEscape(versionID))
	if err != nil {
		t.Fatalf("GET provenance: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("provenance status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	var provenanceBody struct {
		CopyHealth apiCopyHealthBody `json:"copy_health"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&provenanceBody); err != nil {
		t.Fatalf("Decode provenance: %v", err)
	}
	// A data version always has content now, so the object is under-replicated
	// against that content's target rather than having no durability target.
	if provenanceBody.CopyHealth.Status != string(observability.StatusUnknown) ||
		provenanceBody.CopyHealth.TotalObjects != 1 ||
		provenanceBody.CopyHealth.UnhealthyObjects != 1 ||
		provenanceBody.CopyHealth.RequestedCopies != 1 ||
		provenanceBody.CopyHealth.ReadableCopies != 0 ||
		!hasReason(provenanceBody.CopyHealth.ReasonCodes, observability.ReasonCopyObservationMissing) {
		t.Fatalf("provenance copy_health = %#v, want an un-ingested object marked unknown against its content target", provenanceBody.CopyHealth)
	}
}

func TestBucketStorageHealthAffectedVersionsResponseDeduplicatesProviderLookups(t *testing.T) {
	providerID := onChainID(t, "501")
	identityResolver := &fakeAPIProviderIdentityResolver{
		identities: map[string]*providerIdentityResponse{
			"501": {RegistryProviderID: "501", Name: "risk-pdp"},
		},
	}
	srv := &Server{providerIdentity: identityResolver}
	createdAt := time.Date(2026, 5, 23, 12, 30, 0, 123456789, time.UTC)
	status := observability.StatusUnavailable

	resp := srv.bucketStorageHealthAffectedVersionsResponse(context.Background(), repository.BucketStorageHealthAffectedVersionPage{
		Versions: []repository.BucketStorageHealthAffectedVersion{{
			Version: model.ObjectVersion{
				VersionID: "01J000000000000000APIR99",
				Key:       "docs/current.txt",
				CreatedAt: createdAt,
				UpdatedAt: createdAt,
			},
			RiskDataSets: []repository.BucketStorageHealthRiskDataSet{
				{LocalDataSetID: 1, ProviderID: providerID, LocalStatus: model.StorageDataSetStatusReady, ObservationStatus: &status},
				{LocalDataSetID: 2, ProviderID: providerID, LocalStatus: model.StorageDataSetStatusReady, ObservationStatus: &status},
			},
		}},
	}, createdAt.Add(-time.Hour))

	if len(identityResolver.requests) != 0 {
		t.Fatalf("provider identity requests = %#v, want no Registry fallback", identityResolver.requests)
	}
	if len(resp.Versions) != 1 || len(resp.Versions[0].RiskDataSets) != 2 {
		t.Fatalf("response risk datasets = %#v, want two datasets", resp.Versions)
	}
	for _, dataSet := range resp.Versions[0].RiskDataSets {
		if dataSet.ProviderIdentity != nil {
			t.Fatalf("provider identity = %#v, want none without a saved profile", dataSet.ProviderIdentity)
		}
	}
}

func TestBucketStorageHealthSummaryFromRepositoryFormatsLastCheckedAtUTC(t *testing.T) {
	checkedAt := time.Date(2026, 5, 23, 20, 0, 0, 0, time.FixedZone("UTC+8", 8*60*60))
	got := bucketStorageHealthSummaryFromRepository(repository.BucketStorageHealthSummary{
		BucketID:               1,
		ReasonCodes:            []observability.ReasonCode{},
		AffectedVersionsCap:    200,
		AffectedVersionsCapped: 0,
		LastCheckedAt:          &checkedAt,
	})
	if got.LastCheckedAt != "2026-05-23T12:00:00Z" {
		t.Fatalf("last_checked_at = %q, want UTC RFC3339", got.LastCheckedAt)
	}
}

func TestAPIBucketsCopyHealthObservabilityFailurePreservesLocalCopyStatus(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	partialCopies := 2
	bucket := &model.Bucket{Name: "copy-health-observability-local-status", Status: model.BucketStatusActive, DefaultCopies: partialCopies, MinimumDurableCopies: partialCopies}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, versionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "partial.txt", 1, "etag-copy-health-local-status", "checksum-copy-health-local-status", "text/plain", model.ObjectStateCached)
	bindAdminPartialUpload(t, srv.db, repos, versionID)
	srv.WithObservability(observability.NewService(observability.ServiceOptions{
		Store: &bucketStorageHealthErrorStore{err: errors.New("database password leaked copy health")},
	}))

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/" + bucket.Name + "/objects/provenance?version_id=" + url.QueryEscape(versionID))
	if err != nil {
		t.Fatalf("GET provenance: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	var body struct {
		CopyHealth apiCopyHealthBody `json:"copy_health"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if body.CopyHealth.Status != string(observability.StatusUnavailable) ||
		body.CopyHealth.FailedCopies != 1 ||
		body.CopyHealth.UnknownCopies != 1 ||
		body.CopyHealth.PendingCopies != 0 ||
		body.CopyHealth.LastError != "copy health query failed" ||
		!hasReason(body.CopyHealth.ReasonCodes, observability.ReasonCopyFailed) {
		t.Fatalf("copy_health = %#v, want failed local copy preserved with committed copy unknown", body.CopyHealth)
	}
}

func replaceBucketDataSetObservability(t *testing.T, repos *repository.Repositories, bucketID int64, status observability.Status, reasons []observability.ReasonCode, checkedAt time.Time) {
	t.Helper()
	summaries, err := repos.Contents.ListDataSetSummaries(context.Background(), bucketID)
	if err != nil {
		t.Fatalf("ListDataSetSummaries: %v", err)
	}
	states := make([]observability.DataSetState, 0, len(summaries))
	for _, summary := range summaries {
		states = append(states, observability.DataSetState{
			LocalDataSetID:  summary.ID,
			BucketID:        summary.BucketID,
			BucketName:      summary.BucketName,
			CopyIndex:       summary.CopyIndex,
			ProviderID:      summary.ProviderID,
			ChainDataSetID:  summary.DataSetID,
			ClientDataSetID: summary.ClientDataSetID,
			LocalStatus:     summary.Status,
			Status:          status,
			ReasonCodes:     reasons,
			LastCheckedAt:   checkedAt,
			Evidence:        map[string]any{},
		})
	}
	if err := repos.Observability.ReplaceDataSetStates(context.Background(), checkedAt, states); err != nil {
		t.Fatalf("ReplaceDataSetStates: %v", err)
	}
}

func copyHealthDataSetObservationForTest(localID int64, checkedAt time.Time) observability.DataSetObservation {
	return observability.DataSetObservationFromState(observability.DataSetState{
		LocalDataSetID: localID,
		Status:         observability.StatusAvailable,
		LastCheckedAt:  checkedAt,
	}, time.Hour, checkedAt)
}

func assertUnavailableBucketStorageHealth(t *testing.T, health apiBucketStorageHealthBody, wantReason observability.ReasonCode) {
	t.Helper()
	if health.Status != string(observability.StatusUnavailable) ||
		health.AbnormalDataSets != 2 ||
		health.AffectedVersionsCapped != 1 ||
		health.AffectedVersionsCap != 200 ||
		health.AffectedVersionsExceedsCap ||
		!hasReason(health.ReasonCodes, wantReason) ||
		hasReason(health.ReasonCodes, observability.ReasonChainDataSetInactive) {
		t.Fatalf("storage_health = %#v, want unavailable storage source risk from one retained version", health)
	}
}

func assertNoLegacyBucketStorageHealthFields(t *testing.T, raw map[string]any) {
	t.Helper()
	health, ok := raw["storage_health"].(map[string]any)
	if !ok {
		t.Fatalf("storage_health missing or wrong shape: %#v", raw["storage_health"])
	}
	for _, field := range []string{
		"affected_data_sets",
		"affected_objects",
		"objects_with_readable_copy",
		"objects_without_readable_copy",
		"unavailable_objects",
		"unknown_objects",
	} {
		if _, ok := health[field]; ok {
			t.Fatalf("storage_health includes legacy field %q: %#v", field, health)
		}
	}
}

func hasReason(reasons []observability.ReasonCode, want observability.ReasonCode) bool {
	return slices.Contains(reasons, want)
}

type bucketStorageHealthErrorStore struct {
	err error
}

func (s *bucketStorageHealthErrorStore) ReplaceProviderStates(context.Context, time.Time, []observability.ProviderState) error {
	return nil
}

func (s *bucketStorageHealthErrorStore) ListProviderStates(context.Context, observability.ListOptions) (observability.ProviderStatePage, error) {
	return observability.ProviderStatePage{}, nil
}

func (s *bucketStorageHealthErrorStore) ReplaceDataSetStates(context.Context, time.Time, []observability.DataSetState) error {
	return nil
}

func (s *bucketStorageHealthErrorStore) ListDataSetStates(context.Context, observability.ListOptions) (observability.DataSetStatePage, error) {
	return observability.DataSetStatePage{}, nil
}

func (s *bucketStorageHealthErrorStore) GetDataSetStatesByLocalIDs(context.Context, []int64) (map[int64]observability.DataSetState, error) {
	return nil, s.err
}

func TestAPIBuckets_ListAllBuckets(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	for _, bucket := range []*model.Bucket{
		{Name: "alpha-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1},
		{Name: "beta-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1},
		{Name: "gamma-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1},
	} {
		if err := repos.Buckets.Create(ctx, bucket); err != nil {
			t.Fatalf("Buckets.Create(%s): %v", bucket.Name, err)
		}
	}

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets")
	if err != nil {
		t.Fatalf("GET buckets: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	var body []struct {
		Name   string `json:"name"`
		Status string `json:"status"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}

	got := make(map[string]string, len(body))
	for _, item := range body {
		got[item.Name] = item.Status
	}

	for _, name := range []string{"alpha-bucket", "beta-bucket", "gamma-bucket"} {
		if got[name] != string(model.BucketStatusActive) {
			t.Fatalf("%s status = %q, want %q", name, got[name], model.BucketStatusActive)
		}
	}
}

func TestAPIBuckets_ListAndDetailIncludeOwnerAccessKey(t *testing.T) {
	srv, repos := newBucketAPITestServerWithRuntimeCopies(t, 5)
	ctx := context.Background()

	ownedACL, err := json.Marshal(auth.ACL{Owner: "owner-access"})
	if err != nil {
		t.Fatalf("Marshal ACL: %v", err)
	}
	ownerAccess := "owner-access"
	if err := repos.S3Accounts.Create(ctx, &model.S3Account{AccessKey: ownerAccess, SecretKey: "owner-secret", Role: auth.RoleUserPlus}); err != nil {
		t.Fatalf("S3Accounts.Create: %v", err)
	}
	overrideCopies := 3
	for _, bucket := range []*model.Bucket{
		{Name: "owned-bucket", Status: model.BucketStatusActive, ACL: ownedACL, OwnerAccessKey: &ownerAccess, DefaultCopies: overrideCopies, MinimumDurableCopies: overrideCopies},
		{Name: "unassigned-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1},
	} {
		if err := repos.Buckets.Create(ctx, bucket); err != nil {
			t.Fatalf("Buckets.Create(%s): %v", bucket.Name, err)
		}
	}

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets")
	if err != nil {
		t.Fatalf("GET buckets: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	var listBody []struct {
		Name           string  `json:"name"`
		OwnerAccessKey *string `json:"owner_access_key"`
		DefaultCopies  int     `json:"default_copies"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&listBody); err != nil {
		t.Fatalf("Decode list: %v", err)
	}
	owners := make(map[string]*string, len(listBody))
	copyPolicies := make(map[string]int, len(listBody))
	for _, item := range listBody {
		owners[item.Name] = item.OwnerAccessKey
		copyPolicies[item.Name] = item.DefaultCopies
	}
	if owners["owned-bucket"] == nil || *owners["owned-bucket"] != "owner-access" {
		t.Fatalf("owned-bucket owner = %v, want owner-access", owners["owned-bucket"])
	}
	if owners["unassigned-bucket"] != nil {
		t.Fatalf("unassigned-bucket owner = %v, want nil", *owners["unassigned-bucket"])
	}
	if copyPolicies["owned-bucket"] != 3 {
		t.Fatalf("owned bucket copy policy = %d, want 3", copyPolicies["owned-bucket"])
	}
	if copyPolicies["unassigned-bucket"] != 1 {
		t.Fatalf("unassigned bucket copy policy = %d, want 1", copyPolicies["unassigned-bucket"])
	}

	detailResp, err := http.Get(ts.URL + "/api/v1/buckets/owned-bucket")
	if err != nil {
		t.Fatalf("GET bucket detail: %v", err)
	}
	defer func() { _ = detailResp.Body.Close() }()
	if detailResp.StatusCode != http.StatusOK {
		t.Fatalf("detail status = %d, want %d", detailResp.StatusCode, http.StatusOK)
	}
	var detailBody struct {
		OwnerAccessKey *string `json:"owner_access_key"`
		DefaultCopies  int     `json:"default_copies"`
	}
	if err := json.NewDecoder(detailResp.Body).Decode(&detailBody); err != nil {
		t.Fatalf("Decode detail: %v", err)
	}
	if detailBody.OwnerAccessKey == nil || *detailBody.OwnerAccessKey != "owner-access" {
		t.Fatalf("detail owner = %v, want owner-access", detailBody.OwnerAccessKey)
	}
	if detailBody.DefaultCopies != 3 {
		t.Fatalf("detail copy policy = %d, want 3", detailBody.DefaultCopies)
	}
}

func TestAPIBucketCopyPolicy_UpdateAndClear(t *testing.T) {
	srv, repos := newBucketAPITestServerWithRuntimeCopies(t, 5)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "copy-policy-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	setReq, err := http.NewRequest(http.MethodPut, ts.URL+"/api/v1/buckets/copy-policy-bucket/copy-policy", strings.NewReader(`{"default_copies":5}`))
	if err != nil {
		t.Fatalf("NewRequest set: %v", err)
	}
	setReq.Header.Set("Content-Type", "application/json")
	setBucketWriteHeaders(setReq)
	setResp, err := http.DefaultClient.Do(setReq)
	if err != nil {
		t.Fatalf("PUT copy policy set: %v", err)
	}
	defer func() { _ = setResp.Body.Close() }()
	if setResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(setResp.Body)
		t.Fatalf("set status = %d, want %d body=%s", setResp.StatusCode, http.StatusOK, body)
	}
	var setBody struct {
		Name          string `json:"name"`
		DefaultCopies int    `json:"default_copies"`
	}
	if err := json.NewDecoder(setResp.Body).Decode(&setBody); err != nil {
		t.Fatalf("Decode set response: %v", err)
	}
	if setBody.Name != bucket.Name || setBody.DefaultCopies != 5 {
		t.Fatalf("set copy policy response = %#v, want target 5", setBody)
	}

	clearReq, err := http.NewRequest(http.MethodPut, ts.URL+"/api/v1/buckets/copy-policy-bucket/copy-policy", strings.NewReader("{\"default_copies\": \n null \t}"))
	if err != nil {
		t.Fatalf("NewRequest clear: %v", err)
	}
	clearReq.Header.Set("Content-Type", "application/json")
	setBucketWriteHeaders(clearReq)
	clearResp, err := http.DefaultClient.Do(clearReq)
	if err != nil {
		t.Fatalf("PUT copy policy clear: %v", err)
	}
	defer func() { _ = clearResp.Body.Close() }()
	if clearResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(clearResp.Body)
		t.Fatalf("clear status = %d, want %d body=%s", clearResp.StatusCode, http.StatusOK, body)
	}
	var clearBody struct {
		DefaultCopies int `json:"default_copies"`
	}
	if err := json.NewDecoder(clearResp.Body).Decode(&clearBody); err != nil {
		t.Fatalf("Decode clear response: %v", err)
	}
	// An explicit null resets the stored target to the configured default
	// rather than parking the bucket on a null that has to be resolved later.
	if clearBody.DefaultCopies != 5 {
		t.Fatalf("clear copy policy response = %#v, want reset to the configured 5", clearBody)
	}

	// Reset resolves to a concrete number before it is stored, so a reset that
	// would land below the bucket's target is a lowering like any other.
	raiseReq, err := http.NewRequest(http.MethodPut, ts.URL+"/api/v1/buckets/copy-policy-bucket/copy-policy", strings.NewReader(`{"default_copies":7}`))
	if err != nil {
		t.Fatalf("NewRequest raise: %v", err)
	}
	raiseReq.Header.Set("Content-Type", "application/json")
	setBucketWriteHeaders(raiseReq)
	raiseResp, err := http.DefaultClient.Do(raiseReq)
	if err != nil {
		t.Fatalf("PUT copy policy raise: %v", err)
	}
	defer func() { _ = raiseResp.Body.Close() }()
	if raiseResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(raiseResp.Body)
		t.Fatalf("raise status = %d, want %d body=%s", raiseResp.StatusCode, http.StatusOK, body)
	}

	resetReq, err := http.NewRequest(http.MethodPut, ts.URL+"/api/v1/buckets/copy-policy-bucket/copy-policy", strings.NewReader(`{"default_copies":null}`))
	if err != nil {
		t.Fatalf("NewRequest reset: %v", err)
	}
	resetReq.Header.Set("Content-Type", "application/json")
	setBucketWriteHeaders(resetReq)
	resetResp, err := http.DefaultClient.Do(resetReq)
	if err != nil {
		t.Fatalf("PUT copy policy reset: %v", err)
	}
	defer func() { _ = resetResp.Body.Close() }()
	if resetResp.StatusCode != http.StatusBadRequest {
		body, _ := io.ReadAll(resetResp.Body)
		t.Fatalf("reset-below-target status = %d, want %d body=%s", resetResp.StatusCode, http.StatusBadRequest, body)
	}
	stored, err := repos.Buckets.GetByName(ctx, bucket.Name)
	if err != nil || stored == nil || stored.DefaultCopies != 7 {
		t.Fatalf("stored bucket after refused reset = %#v err=%v, want target still 7", stored, err)
	}
}

func TestAPIBucketCopyPolicy_IndependentFieldsValidateFinalPolicyAndUseOneCoordinator(t *testing.T) {
	srv, repos := newBucketAPITestServerWithRuntimeCopies(t, 5)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "independent-copy-policy-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}

	update := func(body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPut, "/api/v1/buckets/independent-copy-policy-bucket/copy-policy", strings.NewReader(body))
		req.SetPathValue("name", bucket.Name)
		req.Header.Set("Content-Type", "application/json")
		setBucketWriteHeaders(req)
		rr := httptest.NewRecorder()
		srv.handleAPIUpdateBucketCopyPolicy(rr, req)
		return rr
	}
	assertStored := func(wantTarget, wantMinimum int) {
		t.Helper()
		got, err := repos.Buckets.GetByName(ctx, bucket.Name)
		if err != nil || got == nil {
			t.Fatalf("GetByName: bucket=%#v err=%v", got, err)
		}
		if got.DefaultCopies != wantTarget || got.MinimumDurableCopies != wantMinimum {
			t.Fatalf("stored policy = target:%d minimum:%d, want target:%d minimum:%d", got.DefaultCopies, got.MinimumDurableCopies, wantTarget, wantMinimum)
		}
		assertActiveBucketReplicaSlots(t, ctx, repos, bucket.ID, wantTarget)
	}

	if rr := update(`{"default_copies":4,"minimum_durable_copies":2}`); rr.Code != http.StatusOK {
		t.Fatalf("joint update status = %d body=%s", rr.Code, rr.Body.String())
	}
	assertStored(4, 2)

	if rr := update(`{"minimum_durable_copies":3}`); rr.Code != http.StatusOK {
		t.Fatalf("minimum-only update status = %d body=%s", rr.Code, rr.Body.String())
	}
	assertStored(4, 3)

	if rr := update(`{"default_copies":6}`); rr.Code != http.StatusOK {
		t.Fatalf("target-only update status = %d body=%s", rr.Code, rr.Body.String())
	}
	assertStored(6, 3)

	// Lowering is refused whole: neither the target nor the slots move.
	if rr := update(`{"default_copies":3}`); rr.Code != http.StatusBadRequest {
		t.Fatalf("target reduction status = %d body=%s", rr.Code, rr.Body.String())
	}
	assertStored(6, 3)

	if rr := update(`{"minimum_durable_copies":null}`); rr.Code != http.StatusOK {
		t.Fatalf("clear minimum status = %d body=%s", rr.Code, rr.Body.String())
	} else {
		var response struct {
			Minimum int `json:"minimum_durable_copies"`
			Target  int `json:"default_copies"`
		}
		if err := json.NewDecoder(rr.Body).Decode(&response); err != nil {
			t.Fatalf("Decode clear minimum response: %v", err)
		}
		if response.Minimum != 6 || response.Target != 6 {
			t.Fatalf("clear minimum response = %#v, want the target materialised as 6/6", response)
		}
	}
	assertStored(6, 6)

	page, err := repos.Tasks.List(ctx, repository.TaskListFilter{
		Type:  model.TaskTypeCacheReconcileDurability,
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("List coordinator tasks: %v", err)
	}
	latestBucket, err := repos.Buckets.GetByID(ctx, bucket.ID)
	if err != nil || latestBucket == nil {
		t.Fatalf("GetByID: bucket=%#v err=%v", latestBucket, err)
	}
	if len(page.Tasks) != 4 || page.Tasks[0].SubjectType != "bucket" ||
		page.Tasks[0].SubjectKey != strconv.FormatInt(bucket.ID, 10) {
		t.Fatalf("coordinator tasks=%#v, want four immutable policy generations", page.Tasks)
	}
	if latestBucket.DurabilityGeneration != 4 || latestBucket.DurabilityTaskID == nil || *latestBucket.DurabilityTaskID != page.Tasks[0].ID {
		t.Fatalf("latest bucket fence = generation:%d task:%v, want generation 4 task %d", latestBucket.DurabilityGeneration, latestBucket.DurabilityTaskID, page.Tasks[0].ID)
	}
}

func TestAPIBucketCopyPolicy_RejectsMinimumAboveReplicaTarget(t *testing.T) {
	_, repos := newBucketAPITestServerWithRuntimeCopies(t, 2)
	ctx := context.Background()
	bucket := &model.Bucket{
		Name: "clamped-copy-policy-bucket", Status: model.BucketStatusActive,
		DefaultCopies: 2, MinimumDurableCopies: 2,
	}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	// The policy is stored, so a minimum above the replica target is refused
	// instead of being written and clamped on every read.
	minimum := 5
	if _, err := repos.Buckets.UpdateCopyPolicy(ctx, repository.UpdateBucketCopyPolicyInput{
		Name: bucket.Name, SetMinimumDurableCopies: true, MinimumDurableCopies: &minimum,
	}); !errors.Is(err, repository.ErrInvalidInput) {
		t.Fatalf("UpdateCopyPolicy minimum above target error = %v, want ErrInvalidInput", err)
	}
	stored, err := repos.Buckets.GetByName(ctx, bucket.Name)
	if err != nil || stored == nil || stored.MinimumDurableCopies != 2 {
		t.Fatalf("stored bucket = %#v err=%v, want unchanged minimum 2", stored, err)
	}
}

func TestAPIBucketCopyPolicy_RejectsInvalidPayloads(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "invalid-copy-policy-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}

	for _, tc := range []struct {
		name string
		body string
	}{
		{name: "missing field", body: `{}`},
		{name: "unknown field", body: `{"default_copies":3,"extra":true}`},
		{name: "string copies", body: `{"default_copies":"3"}`},
		{name: "fractional copies", body: `{"default_copies":3.5}`},
		{name: "zero copies", body: `{"default_copies":0}`},
		{name: "too many copies", body: `{"default_copies":9}`},
		{name: "zero minimum", body: `{"minimum_durable_copies":0}`},
		{name: "too many minimum", body: `{"minimum_durable_copies":9}`},
		{name: "minimum exceeds target", body: `{"default_copies":2,"minimum_durable_copies":3}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPut, "/api/v1/buckets/invalid-copy-policy-bucket/copy-policy", strings.NewReader(tc.body))
			req.SetPathValue("name", bucket.Name)
			req.Header.Set("Content-Type", "application/json")
			setBucketWriteHeaders(req)
			rr := httptest.NewRecorder()

			srv.handleAPIUpdateBucketCopyPolicy(rr, req)

			if rr.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d body=%s", rr.Code, http.StatusBadRequest, rr.Body.String())
			}
		})
	}
}

func TestAPIBucketOwner_UpdateAssignsExistingS3User(t *testing.T) {
	srv, repos := newBucketAPITestServerWithS3UsersAndRuntimeCopies(t, 4, "owner-access")
	ctx := context.Background()
	bucket := &model.Bucket{Name: "assign-owner-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}

	req := httptest.NewRequest(http.MethodPut, "/api/v1/buckets/assign-owner-bucket/owner", strings.NewReader(`{"owner_access_key":"owner-access"}`))
	req.SetPathValue("name", bucket.Name)
	req.Header.Set("Content-Type", "application/json")
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()

	srv.handleAPIUpdateBucketOwner(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusOK, rr.Body.String())
	}
	updated, err := repos.Buckets.GetByName(ctx, bucket.Name)
	if err != nil {
		t.Fatalf("GetByName: %v", err)
	}
	acl, err := auth.ParseACL(updated.ACL)
	if err != nil {
		t.Fatalf("ParseACL: %v", err)
	}
	if acl.Owner != "owner-access" {
		t.Fatalf("owner = %q, want owner-access", acl.Owner)
	}
	var body struct {
		OwnerAccessKey *string `json:"owner_access_key"`
		DefaultCopies  int     `json:"default_copies"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("Decode response: %v", err)
	}
	if body.OwnerAccessKey == nil || *body.OwnerAccessKey != "owner-access" {
		t.Fatalf("response owner = %v, want owner-access", body.OwnerAccessKey)
	}
	if body.DefaultCopies != 1 {
		t.Fatalf("owner update copy policy = %d, want the bucket's stored 1", body.DefaultCopies)
	}
}

func TestAPIBucketOwner_UpdateAllowsInternalRootOwner(t *testing.T) {
	srv, repos := newBucketAPITestServerWithS3Users(t, "owner-access")
	ctx := context.Background()
	owner := "owner-access"
	acl, err := json.Marshal(auth.ACL{Owner: owner})
	if err != nil {
		t.Fatalf("Marshal ACL: %v", err)
	}
	bucket := &model.Bucket{Name: "root-transfer-bucket", Status: model.BucketStatusActive, OwnerAccessKey: &owner, ACL: acl, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}

	req := httptest.NewRequest(http.MethodPut, "/api/v1/buckets/root-transfer-bucket/owner", strings.NewReader(`{"owner_access_key":"`+internalRootOwnerAccessKey+`"}`))
	req.SetPathValue("name", bucket.Name)
	req.Header.Set("Content-Type", "application/json")
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()

	srv.handleAPIUpdateBucketOwner(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusOK, rr.Body.String())
	}
	updated, err := repos.Buckets.GetByName(ctx, bucket.Name)
	if err != nil {
		t.Fatalf("GetByName: %v", err)
	}
	if updated.OwnerAccessKey == nil || *updated.OwnerAccessKey != srv.s3RootAccess {
		t.Fatalf("stored owner = %v, want root access", updated.OwnerAccessKey)
	}
	updatedACL, err := auth.ParseACL(updated.ACL)
	if err != nil {
		t.Fatalf("ParseACL: %v", err)
	}
	if updatedACL.Owner != srv.s3RootAccess {
		t.Fatalf("ACL owner = %q, want root access", updatedACL.Owner)
	}
	var body struct {
		OwnerAccessKey *string `json:"owner_access_key"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("Decode response: %v", err)
	}
	if body.OwnerAccessKey == nil || *body.OwnerAccessKey != internalRootOwnerAccessKey {
		t.Fatalf("response owner = %v, want internal root token", body.OwnerAccessKey)
	}
}

func TestAPIBucketOwner_UpdateRejectsUnknownS3User(t *testing.T) {
	srv, repos := newBucketAPITestServerWithS3Users(t, "owner-access")
	ctx := context.Background()
	bucket := &model.Bucket{Name: "unknown-owner-target", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}

	req := httptest.NewRequest(http.MethodPut, "/api/v1/buckets/unknown-owner-target/owner", strings.NewReader(`{"owner_access_key":"missing-owner"}`))
	req.SetPathValue("name", bucket.Name)
	req.Header.Set("Content-Type", "application/json")
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()

	srv.handleAPIUpdateBucketOwner(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusNotFound, rr.Body.String())
	}
}

func TestAPIBucketOwner_UpdateRejectsMalformedStrictJSON(t *testing.T) {
	srv, repos := newBucketAPITestServerWithS3Users(t, "owner-access")
	ctx := context.Background()
	bucket := &model.Bucket{Name: "strict-owner-target", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}

	for _, tc := range []struct {
		name string
		body string
	}{
		{name: "unknown field", body: `{"owner_access_key":"owner-access","extra":true}`},
		{name: "trailing object", body: `{"owner_access_key":"owner-access"} {}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPut, "/api/v1/buckets/strict-owner-target/owner", strings.NewReader(tc.body))
			req.SetPathValue("name", bucket.Name)
			req.Header.Set("Content-Type", "application/json")
			setBucketWriteHeaders(req)
			rr := httptest.NewRecorder()

			srv.handleAPIUpdateBucketOwner(rr, req)

			if rr.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusBadRequest, rr.Body.String())
			}
		})
	}
}

func TestAPIBucketDetail_ActiveBucket(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "active-detail-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/active-detail-bucket")
	if err != nil {
		t.Fatalf("GET bucket detail: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	var body struct {
		Name               string `json:"name"`
		Status             string `json:"status"`
		VersioningStatus   string `json:"versioning_status"`
		VersioningEnforced bool   `json:"versioning_enforced"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if body.Name != bucket.Name {
		t.Fatalf("name = %q, want %q", body.Name, bucket.Name)
	}
	if body.Status != string(model.BucketStatusActive) {
		t.Fatalf("status = %q, want %q", body.Status, model.BucketStatusActive)
	}
	if body.VersioningStatus != "Enabled" || !body.VersioningEnforced {
		t.Fatalf("versioning = %q enforced=%v, want Enabled/enforced", body.VersioningStatus, body.VersioningEnforced)
	}
}

func TestAPIBucketObjectsDelimiterReturnsCurrentLevelFoldersAndFiles(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "folder-list-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	seedAdminObjectVersion(t, srv.db, repos, bucket, "docs/guide.md", 4, "etag-doc", "checksum-doc", "text/markdown", model.ObjectStateStored)
	seedAdminObjectVersion(t, srv.db, repos, bucket, "photos/", 0, "etag-marker", "", "application/x-directory", model.ObjectStateEmpty)
	seedAdminObjectVersion(t, srv.db, repos, bucket, "photos/2026/a.jpg", 7, "etag-photo", "checksum-photo", "image/jpeg", model.ObjectStateStored)
	seedAdminObjectVersion(t, srv.db, repos, bucket, "root.txt", 5, "etag-root", "checksum-root", "text/plain", model.ObjectStateStored)

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/folder-list-bucket/objects?delimiter=/")
	if err != nil {
		t.Fatalf("GET bucket objects: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	var body objectListResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(body.Folders) != 2 {
		t.Fatalf("folders len = %d, want 2: %#v", len(body.Folders), body.Folders)
	}
	if body.Folders[0].Name != "docs" || body.Folders[0].Prefix != "docs/" {
		t.Fatalf("first folder = %#v, want docs/", body.Folders[0])
	}
	if body.Folders[1].Name != "photos" || body.Folders[1].Prefix != "photos/" {
		t.Fatalf("second folder = %#v, want photos/", body.Folders[1])
	}
	if len(body.Objects) != 1 || body.Objects[0].Key != "root.txt" {
		t.Fatalf("objects = %#v, want root.txt only", body.Objects)
	}
}

func TestAPIBucketObjectsDelimiterPrefixReturnsNestedLevel(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "nested-folder-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	seedAdminObjectVersion(t, srv.db, repos, bucket, "photos/", 0, "etag-marker", "", "application/x-directory", model.ObjectStateEmpty)
	seedAdminObjectVersion(t, srv.db, repos, bucket, "photos/cover.jpg", 5, "etag-cover", "checksum-cover", "image/jpeg", model.ObjectStateStored)
	seedAdminObjectVersion(t, srv.db, repos, bucket, "photos/2026/a.jpg", 7, "etag-photo", "checksum-photo", "image/jpeg", model.ObjectStateStored)

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/nested-folder-bucket/objects?prefix=" + url.QueryEscape("photos/") + "&delimiter=/")
	if err != nil {
		t.Fatalf("GET bucket objects: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	var body objectListResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(body.Folders) != 1 || body.Folders[0].Name != "2026" || body.Folders[0].Prefix != "photos/2026/" {
		t.Fatalf("folders = %#v, want photos/2026/", body.Folders)
	}
	if len(body.Objects) != 1 || body.Objects[0].Key != "photos/cover.jpg" {
		t.Fatalf("objects = %#v, want photos/cover.jpg only", body.Objects)
	}
}

func TestAPIBucketObjectsDelimiterPreservesSlashOnlyFolderName(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "slash-folder-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	seedAdminObjectVersion(t, srv.db, repos, bucket, "a//child.txt", 1, "etag-slash", "checksum-slash", "text/plain", model.ObjectStateStored)

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/slash-folder-bucket/objects?prefix=" + url.QueryEscape("a/") + "&delimiter=/")
	if err != nil {
		t.Fatalf("GET bucket objects: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	var body objectListResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(body.Folders) != 1 || body.Folders[0].Name != "/" || body.Folders[0].Prefix != "a//" {
		t.Fatalf("folders = %#v, want slash-only folder a//", body.Folders)
	}
}

func TestAPIBucketObjectsRejectsUnsupportedDelimiter(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "unsupported-delimiter-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/unsupported-delimiter-bucket/objects?delimiter=:")
	if err != nil {
		t.Fatalf("GET bucket objects: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusBadRequest)
	}
}

func TestAPIBucketObjectsDelimiterPaginationSkipsDuplicateFolders(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "folder-page-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	seedAdminObjectVersion(t, srv.db, repos, bucket, "a/1.txt", 1, "etag-a1", "checksum-a1", "text/plain", model.ObjectStateStored)
	seedAdminObjectVersion(t, srv.db, repos, bucket, "a/2.txt", 1, "etag-a2", "checksum-a2", "text/plain", model.ObjectStateStored)
	seedAdminObjectVersion(t, srv.db, repos, bucket, "b/1.txt", 1, "etag-b1", "checksum-b1", "text/plain", model.ObjectStateStored)

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/folder-page-bucket/objects?delimiter=/&limit=1")
	if err != nil {
		t.Fatalf("GET page 1: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	var page1 objectListResponse
	if err := json.NewDecoder(resp.Body).Decode(&page1); err != nil {
		t.Fatalf("Decode page 1: %v", err)
	}
	if len(page1.Folders) != 1 || page1.Folders[0].Prefix != "a/" || len(page1.Objects) != 0 || !page1.HasMore || page1.NextMarker == "" {
		t.Fatalf("page 1 = %#v, want a/ folder and next marker", page1)
	}

	resp2, err := http.Get(ts.URL + "/api/v1/buckets/folder-page-bucket/objects?delimiter=/&limit=1&after=" + url.QueryEscape(page1.NextMarker))
	if err != nil {
		t.Fatalf("GET page 2: %v", err)
	}
	defer func() { _ = resp2.Body.Close() }()

	var page2 objectListResponse
	if err := json.NewDecoder(resp2.Body).Decode(&page2); err != nil {
		t.Fatalf("Decode page 2: %v", err)
	}
	if len(page2.Folders) != 1 || page2.Folders[0].Prefix != "b/" || len(page2.Objects) != 0 {
		t.Fatalf("page 2 = %#v, want b/ folder only", page2)
	}
}

func TestListBucketObjectEntriesSkipsEmittedFolderSubtree(t *testing.T) {
	keys := make([]string, adminObjectListingBatchSize*2+1)
	for i := range keys {
		keys[i] = fmt.Sprintf("a/%04d.txt", i)
	}
	objects := &recordingObjectListRepo{keys: keys}
	srv := &Server{repos: &repository.Repositories{Objects: objects}}

	folders, files, hasMore, nextMarker, err := srv.listBucketObjectEntries(t.Context(), 1, "", "/", "", 50)
	if err != nil {
		t.Fatalf("listBucketObjectEntries: %v", err)
	}

	if len(folders) != 1 || folders[0].Prefix != "a/" || len(files) != 0 || hasMore || nextMarker != "" {
		t.Fatalf("listing = folders:%#v files:%#v hasMore:%v nextMarker:%q, want a/ folder only", folders, files, hasMore, nextMarker)
	}
	if objects.scanCalls() > 2 {
		t.Fatalf("object list scans = %d, want at most 2 without walking every child batch", objects.scanCalls())
	}
}

func TestListBucketObjectEntriesKeepsCurrentBatchAcrossSiblingFolders(t *testing.T) {
	keys := make([]string, 50)
	for i := range keys {
		keys[i] = fmt.Sprintf("dir-%02d/file.txt", i)
	}
	objects := &recordingObjectListRepo{keys: keys}
	srv := &Server{repos: &repository.Repositories{Objects: objects}}

	folders, files, hasMore, nextMarker, err := srv.listBucketObjectEntries(t.Context(), 1, "", "/", "", 50)
	if err != nil {
		t.Fatalf("listBucketObjectEntries: %v", err)
	}

	if len(folders) != 50 || len(files) != 0 || hasMore || nextMarker != "" {
		t.Fatalf("listing = folders:%d files:%#v hasMore:%v nextMarker:%q, want 50 folders only", len(folders), files, hasMore, nextMarker)
	}
	if objects.scanCalls() != 1 {
		t.Fatalf("object list scans = %d, want 1 for sibling folders in one batch", objects.scanCalls())
	}
}

func TestListBucketObjectEntriesSkipsDuplicateRowsBeforeSiblingFolders(t *testing.T) {
	keys := make([]string, 0, 100)
	for i := range 50 {
		keys = append(keys, fmt.Sprintf("dir-%02d/a.txt", i), fmt.Sprintf("dir-%02d/b.txt", i))
	}
	objects := &recordingObjectListRepo{keys: keys}
	srv := &Server{repos: &repository.Repositories{Objects: objects}}

	folders, files, hasMore, nextMarker, err := srv.listBucketObjectEntries(t.Context(), 1, "", "/", "", 50)
	if err != nil {
		t.Fatalf("listBucketObjectEntries: %v", err)
	}

	if len(folders) != 50 || len(files) != 0 || hasMore || nextMarker != "" {
		t.Fatalf("listing = folders:%d files:%#v hasMore:%v nextMarker:%q, want 50 folders only", len(folders), files, hasMore, nextMarker)
	}
	if objects.scanCalls() != 1 {
		t.Fatalf("object list scans = %d, want 1 while duplicate folder rows fit in one batch", objects.scanCalls())
	}
}

func TestAPIBucketObjects_DeleteListAndRestore(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "trash-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, versionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/file.txt", 7, "etag-file", "checksum-file", "text/plain", model.ObjectStateCached)

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	deleteReq, err := http.NewRequest(http.MethodDelete, ts.URL+"/api/v1/buckets/trash-bucket/objects?key="+url.QueryEscape("folder/file.txt"), nil)
	if err != nil {
		t.Fatalf("NewRequest delete: %v", err)
	}
	setBucketWriteHeaders(deleteReq)
	deleteResp, err := ts.Client().Do(deleteReq)
	if err != nil {
		t.Fatalf("DELETE bucket object: %v", err)
	}
	defer func() { _ = deleteResp.Body.Close() }()
	if deleteResp.StatusCode != http.StatusOK {
		t.Fatalf("delete status = %d, want %d, body=%s", deleteResp.StatusCode, http.StatusOK, readBody(t, deleteResp.Body))
	}
	var deleteBody struct {
		Key                   string `json:"key"`
		DeleteMarkerVersionID string `json:"delete_marker_version_id"`
		DeletedAt             string `json:"deleted_at"`
	}
	if err := json.NewDecoder(deleteResp.Body).Decode(&deleteBody); err != nil {
		t.Fatalf("Decode delete: %v", err)
	}
	if deleteBody.Key != "folder/file.txt" || deleteBody.DeleteMarkerVersionID == "" || deleteBody.DeletedAt == "" {
		t.Fatalf("delete response = %#v, want marker metadata", deleteBody)
	}

	listResp, err := http.Get(ts.URL + "/api/v1/buckets/trash-bucket/objects?prefix=" + url.QueryEscape("folder/"))
	if err != nil {
		t.Fatalf("GET live objects: %v", err)
	}
	defer func() { _ = listResp.Body.Close() }()
	var live objectListResponse
	if err := json.NewDecoder(listResp.Body).Decode(&live); err != nil {
		t.Fatalf("Decode live objects: %v", err)
	}
	if len(live.Objects) != 0 {
		t.Fatalf("live objects = %#v, want deleted object hidden", live.Objects)
	}

	versionsResp, err := http.Get(ts.URL + "/api/v1/buckets/trash-bucket/objects/versions?key=" + url.QueryEscape("folder/file.txt"))
	if err != nil {
		t.Fatalf("GET object versions: %v", err)
	}
	defer func() { _ = versionsResp.Body.Close() }()
	var versionsBody struct {
		Versions []struct {
			VersionID       string `json:"version_id"`
			IsCurrent       bool   `json:"is_current"`
			IsDeleteMarker  bool   `json:"is_delete_marker"`
			UploadStatus    string `json:"upload_status"`
			DownloadVisible bool   `json:"download_visible"`
		} `json:"versions"`
	}
	if err := json.NewDecoder(versionsResp.Body).Decode(&versionsBody); err != nil {
		t.Fatalf("Decode versions: %v", err)
	}
	if len(versionsBody.Versions) != 2 {
		t.Fatalf("versions len = %d, want 2", len(versionsBody.Versions))
	}
	if versionsBody.Versions[0].VersionID != deleteBody.DeleteMarkerVersionID || !versionsBody.Versions[0].IsCurrent || !versionsBody.Versions[0].IsDeleteMarker {
		t.Fatalf("first version = %#v, want current delete marker", versionsBody.Versions[0])
	}
	if versionsBody.Versions[1].VersionID != versionID || versionsBody.Versions[1].IsDeleteMarker {
		t.Fatalf("second version = %#v, want data version %s", versionsBody.Versions[1], versionID)
	}

	deletedResp, err := http.Get(ts.URL + "/api/v1/buckets/trash-bucket/objects/deleted?prefix=" + url.QueryEscape("folder/"))
	if err != nil {
		t.Fatalf("GET deleted objects: %v", err)
	}
	defer func() { _ = deletedResp.Body.Close() }()
	var deletedBody struct {
		Objects []struct {
			Key                   string `json:"key"`
			DeleteMarkerVersionID string `json:"delete_marker_version_id"`
			DeletedAt             string `json:"deleted_at"`
			RestoreVersionID      string `json:"restore_version_id"`
			RestoreSize           int64  `json:"restore_size"`
			RestoreContentType    string `json:"restore_content_type"`
			RestoreETag           string `json:"restore_etag"`
		} `json:"objects"`
		HasMore bool `json:"has_more"`
	}
	if err := json.NewDecoder(deletedResp.Body).Decode(&deletedBody); err != nil {
		t.Fatalf("Decode deleted objects: %v", err)
	}
	if len(deletedBody.Objects) != 1 {
		t.Fatalf("deleted objects len = %d, want 1", len(deletedBody.Objects))
	}
	deleted := deletedBody.Objects[0]
	if deleted.Key != "folder/file.txt" || deleted.DeleteMarkerVersionID != deleteBody.DeleteMarkerVersionID || deleted.RestoreVersionID != versionID || deleted.RestoreSize != 7 || deleted.RestoreContentType != "text/plain" || deleted.RestoreETag != "etag-file" || deleted.DeletedAt == "" {
		t.Fatalf("deleted object = %#v, want recoverable file", deleted)
	}

	restoreReq, err := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/buckets/trash-bucket/objects/restore", strings.NewReader(fmt.Sprintf(`{"key":%q,"delete_marker_version_id":%q}`, "folder/file.txt", deleteBody.DeleteMarkerVersionID)))
	if err != nil {
		t.Fatalf("NewRequest restore: %v", err)
	}
	setBucketWriteHeaders(restoreReq)
	restoreResp, err := ts.Client().Do(restoreReq)
	if err != nil {
		t.Fatalf("POST restore object: %v", err)
	}
	defer func() { _ = restoreResp.Body.Close() }()
	if restoreResp.StatusCode != http.StatusOK {
		t.Fatalf("restore status = %d, want %d, body=%s", restoreResp.StatusCode, http.StatusOK, readBody(t, restoreResp.Body))
	}
	var restoreBody struct {
		Key               string `json:"key"`
		RestoredVersionID string `json:"restored_version_id"`
	}
	if err := json.NewDecoder(restoreResp.Body).Decode(&restoreBody); err != nil {
		t.Fatalf("Decode restore: %v", err)
	}
	if restoreBody.Key != "folder/file.txt" || restoreBody.RestoredVersionID != versionID {
		t.Fatalf("restore response = %#v, want data version restored", restoreBody)
	}

	restoredListResp, err := http.Get(ts.URL + "/api/v1/buckets/trash-bucket/objects?prefix=" + url.QueryEscape("folder/"))
	if err != nil {
		t.Fatalf("GET restored objects: %v", err)
	}
	defer func() { _ = restoredListResp.Body.Close() }()
	var restoredLive objectListResponse
	if err := json.NewDecoder(restoredListResp.Body).Decode(&restoredLive); err != nil {
		t.Fatalf("Decode restored objects: %v", err)
	}
	if len(restoredLive.Objects) != 1 || restoredLive.Objects[0].Key != "folder/file.txt" || restoredLive.Objects[0].CurrentVersionID != versionID {
		t.Fatalf("restored live objects = %#v, want restored file", restoredLive.Objects)
	}

	emptyDeletedResp, err := http.Get(ts.URL + "/api/v1/buckets/trash-bucket/objects/deleted?prefix=" + url.QueryEscape("folder/"))
	if err != nil {
		t.Fatalf("GET deleted objects after restore: %v", err)
	}
	defer func() { _ = emptyDeletedResp.Body.Close() }()
	var emptyDeleted struct {
		Objects []struct{} `json:"objects"`
	}
	if err := json.NewDecoder(emptyDeletedResp.Body).Decode(&emptyDeleted); err != nil {
		t.Fatalf("Decode empty deleted: %v", err)
	}
	if len(emptyDeleted.Objects) != 0 {
		t.Fatalf("deleted objects after restore len = %d, want 0", len(emptyDeleted.Objects))
	}
}

func TestAPIBucketObjectDeleteRejectsInvalidObjectKey(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	bucket := &model.Bucket{Name: "delete-key-validation-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(context.Background(), bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	key := strings.Repeat("你", 342)
	req := httptest.NewRequest(http.MethodDelete, "/api/v1/buckets/delete-key-validation-bucket/objects?key="+url.QueryEscape(key), nil)
	req.SetPathValue("name", bucket.Name)
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()

	srv.handleAPIDeleteBucketObject(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusBadRequest, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "1024 UTF-8 bytes") {
		t.Fatalf("body = %s, want object key byte-limit error", rr.Body.String())
	}
	version, err := repos.Objects.GetCurrentVersionByBucketAndKey(context.Background(), bucket.ID, key)
	if err != nil {
		t.Fatalf("GetCurrentVersionByBucketAndKey: %v", err)
	}
	if version != nil {
		t.Fatalf("current version = %#v, want no persisted delete marker", version)
	}
}

func TestAPIBucketDeletedObjectPermanentDeleteRemovesDeletedObject(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "trash-permanent-delete-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, versionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/file.txt", 7, "etag-file", "checksum-file", "text/plain", model.ObjectStateCached)

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	deleteReq, err := http.NewRequest(http.MethodDelete, ts.URL+"/api/v1/buckets/trash-permanent-delete-bucket/objects?key="+url.QueryEscape("folder/file.txt"), nil)
	if err != nil {
		t.Fatalf("NewRequest delete: %v", err)
	}
	setBucketWriteHeaders(deleteReq)
	deleteResp, err := ts.Client().Do(deleteReq)
	if err != nil {
		t.Fatalf("DELETE bucket object: %v", err)
	}
	defer func() { _ = deleteResp.Body.Close() }()
	if deleteResp.StatusCode != http.StatusOK {
		t.Fatalf("delete status = %d, want %d, body=%s", deleteResp.StatusCode, http.StatusOK, readBody(t, deleteResp.Body))
	}
	var deleteBody struct {
		DeleteMarkerVersionID string `json:"delete_marker_version_id"`
	}
	if err := json.NewDecoder(deleteResp.Body).Decode(&deleteBody); err != nil {
		t.Fatalf("Decode delete: %v", err)
	}

	req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/buckets/trash-permanent-delete-bucket/objects/deleted/permanent-delete", strings.NewReader(fmt.Sprintf(`{"key":%q,"delete_marker_version_id":%q}`, "folder/file.txt", deleteBody.DeleteMarkerVersionID)))
	if err != nil {
		t.Fatalf("NewRequest permanent delete: %v", err)
	}
	setBucketWriteHeaders(req)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("POST permanent delete deleted object: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("permanent delete status = %d, want %d, body=%s", resp.StatusCode, http.StatusOK, readBody(t, resp.Body))
	}
	var body struct {
		Key                   string  `json:"key"`
		DeleteMarkerVersionID string  `json:"delete_marker_version_id"`
		DataVersionsDeleted   int     `json:"data_versions_deleted"`
		DeleteMarkersDeleted  int     `json:"delete_markers_deleted"`
		StorageCleanupTaskIDs []int64 `json:"storage_cleanup_task_ids"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode permanent delete: %v", err)
	}
	if body.Key != "folder/file.txt" || body.DeleteMarkerVersionID != deleteBody.DeleteMarkerVersionID || body.DataVersionsDeleted != 1 || body.DeleteMarkersDeleted != 1 {
		t.Fatalf("permanent delete response = %#v, want deleted object counts", body)
	}

	deletedResp, err := http.Get(ts.URL + "/api/v1/buckets/trash-permanent-delete-bucket/objects/deleted?prefix=" + url.QueryEscape("folder/"))
	if err != nil {
		t.Fatalf("GET deleted objects: %v", err)
	}
	defer func() { _ = deletedResp.Body.Close() }()
	var deletedBody struct {
		Objects []struct{} `json:"objects"`
	}
	if err := json.NewDecoder(deletedResp.Body).Decode(&deletedBody); err != nil {
		t.Fatalf("Decode deleted objects: %v", err)
	}
	if len(deletedBody.Objects) != 0 {
		t.Fatalf("deleted objects after permanent delete len = %d, want 0", len(deletedBody.Objects))
	}

	gotVersion, err := repos.Objects.GetVersionByID(ctx, versionID)
	if err != nil {
		t.Fatalf("GetVersionByID: %v", err)
	}
	if gotVersion != nil {
		t.Fatalf("data version still exists after deleted object permanent delete: %#v", gotVersion)
	}
}

func TestAPIBucketDeletedObjectPermanentDeleteReportsActiveStorageWork(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "trash-permanent-delete-busy-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, versionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/file.txt", 7, "etag-file", "checksum-file", "text/plain", model.ObjectStateUploading)
	version, err := repos.Objects.GetVersionByID(ctx, versionID)
	if err != nil || version == nil || version.ContentID == nil {
		t.Fatalf("GetVersionByID = %#v, err=%v", version, err)
	}
	// Ingest is scheduled against the content the version names.
	if _, _, err := srv.taskService.Enqueue(ctx, taskengine.EnqueueRequest{
		Type:  model.TaskTypeUploadPlan,
		Input: map[string]any{"content_id": *version.ContentID},
	}); err != nil {
		t.Fatalf("Enqueue upload task: %v", err)
	}
	marker, err := repos.Objects.CreateDeleteMarkerAndSetCurrent(ctx, bucket.ID, "folder/file.txt", model.NewVersionID())
	if err != nil {
		t.Fatalf("CreateDeleteMarkerAndSetCurrent: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets/trash-permanent-delete-busy-bucket/objects/deleted/permanent-delete", strings.NewReader(fmt.Sprintf(`{"key":%q,"delete_marker_version_id":%q}`, "folder/file.txt", marker.VersionID)))
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()
	newBucketAPIMux(srv).ServeHTTP(rr, req)
	if rr.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusConflict, rr.Body.String())
	}
	var body map[string]string
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	want := "Storage work for one or more versions is still in progress or awaiting Filecoin confirmation. Check the related tasks, then try again."
	if body["error"] != want {
		t.Fatalf("error = %q, want %q", body["error"], want)
	}
	for _, id := range []string{versionID, marker.VersionID} {
		got, loadErr := repos.Objects.GetVersionByID(ctx, id)
		if loadErr != nil || got == nil {
			t.Fatalf("version %s after rejected delete = %#v err=%v, want retained", id, got, loadErr)
		}
	}
}

// TestCopyHealthSummaryClassifiesCopyGapsBySeverity pins how missing replicas
// are reported. Severity comes from the copies themselves now, so a content
// whose copies all failed reads unavailable while one still in flight reads
// degraded.
func TestCopyHealthSummaryClassifiesCopyGapsBySeverity(t *testing.T) {
	bucketID := int64(1)
	baseContentID := int64(10)
	requestedCopies := 3

	tests := []struct {
		name        string
		copyStatus  *model.StorageCopyStatus
		wantStatus  observability.Status
		wantPending int
		wantFailed  int
		wantUnknown int
		wantReason  observability.ReasonCode
	}{
		{
			name:        "in-flight copies leave the rest pending",
			copyStatus:  new(model.StorageCopyStatusPending),
			wantStatus:  observability.StatusDegraded,
			wantPending: requestedCopies,
			wantReason:  observability.ReasonCopyPending,
		},
		{
			name:       "failed copies make the gaps unavailable",
			copyStatus: new(model.StorageCopyStatusFailed),
			wantStatus: observability.StatusUnavailable,
			wantFailed: requestedCopies,
			wantReason: observability.ReasonCopyFailed,
		},
		{
			name:        "content with no copies at all is unknown",
			copyStatus:  nil,
			wantStatus:  observability.StatusUnknown,
			wantUnknown: requestedCopies,
			wantReason:  observability.ReasonCopyObservationMissing,
		},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			contentID := baseContentID + int64(i)
			copyIndex := 0
			fact := copyHealthFact{
				BucketID:        bucketID,
				VersionID:       fmt.Sprintf("01J0000000000000000GAP%03d", i),
				ContentID:       &contentID,
				RequestedCopies: requestedCopies,
			}
			if tt.copyStatus != nil {
				fact.CopyIndex = &copyIndex
				fact.CopyStatus = tt.copyStatus
			}
			summaries := copyHealthSummariesByBucket([]copyHealthFact{fact}, nil, false, time.Hour)

			health := summaries[bucketID]
			if health.Status != string(tt.wantStatus) ||
				health.TotalObjects != 1 ||
				health.UnhealthyObjects != 1 ||
				health.RequestedCopies != requestedCopies ||
				health.PendingCopies != tt.wantPending ||
				health.FailedCopies != tt.wantFailed ||
				health.UnknownCopies != tt.wantUnknown ||
				!hasReason(health.ReasonCodes, observability.ReasonCopyUnderReplicated) ||
				!hasReason(health.ReasonCodes, tt.wantReason) {
				t.Fatalf("copy_health = %#v, want %s gaps classified by copy status", health, tt.wantStatus)
			}
		})
	}
}

func TestAPIBucketStorageHealthAffectedVersionsRequiresStableCutoff(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "storage-risk-bucket", Status: model.BucketStatusActive, DefaultCopies: 2, MinimumDurableCopies: 2}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	testutil.OpenBucketReplicaSlots(t, srv.db, bucket.ID, 3)
	otherBucket := &model.Bucket{Name: "storage-risk-other-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, otherBucket); err != nil {
		t.Fatalf("Other Buckets.Create: %v", err)
	}

	currentContent, err := repos.Contents.EnsureContent(ctx, repository.EnsureContentInput{
		BucketID: bucket.ID, ContentSize: 4, Checksum: testutil.StorageChecksum("checksum-current-risk"), RequestedCopies: 2,
	})
	if err != nil {
		t.Fatalf("EnsureContent current: %v", err)
	}
	currentVersion := &model.ObjectVersion{
		VersionID:   "01J000000000000000APIR01",
		BucketID:    bucket.ID,
		Key:         "docs/current.txt",
		ContentID:   &currentContent.ID,
		Size:        4,
		ETag:        "etag-current-risk",
		ContentType: "text/plain",
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, currentVersion); err != nil {
		t.Fatalf("CreateVersionAndSetCurrent current: %v", err)
	}
	seedAdminCommittedCopies(t, srv.db, repos, bucket.ID, currentContent.ID, "bafk2bzacestorageriskcurrent", []adminStorageCopySeed{
		{CopyIndex: 0, ProviderID: onChainID(t, "501"), DataSetID: onChainID(t, "9501"), PieceID: onChainIDPtr(t, "9901"), TransferMethod: model.StorageCopyTransferMethodIngress, RetrievalURL: "https://provider.example/current-risk"},
		{CopyIndex: 1, ProviderID: onChainID(t, "502"), DataSetID: onChainID(t, "9502"), PieceID: onChainIDPtr(t, "9902"), TransferMethod: model.StorageCopyTransferMethodPeerPull, RetrievalURL: "https://provider.example/current-readable"},
	})
	if _, err := repos.Contents.BindReadableUploadForVersion(ctx, repository.BindReadableUploadForVersionInput{
		ContentID: currentContent.ID,
		BucketID:  bucket.ID,
		VersionID: currentVersion.VersionID,
	}); err != nil {
		t.Fatalf("BindReadableUploadForVersion current: %v", err)
	}

	oldContent, err := repos.Contents.EnsureContent(ctx, repository.EnsureContentInput{
		BucketID: bucket.ID, ContentSize: 5, Checksum: testutil.StorageChecksum("checksum-old-risk"), RequestedCopies: 1,
	})
	if err != nil {
		t.Fatalf("EnsureContent old: %v", err)
	}
	oldVersion := &model.ObjectVersion{
		VersionID:   "01J000000000000000APIR02",
		BucketID:    bucket.ID,
		Key:         "docs/old.txt",
		ContentID:   &oldContent.ID,
		Size:        5,
		ETag:        "etag-old-risk",
		ContentType: "text/plain",
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, oldVersion); err != nil {
		t.Fatalf("CreateVersionAndSetCurrent old: %v", err)
	}
	seedAdminCommittedCopies(t, srv.db, repos, bucket.ID, oldContent.ID, "bafk2bzacestorageriskold", []adminStorageCopySeed{
		{CopyIndex: 2, ProviderID: onChainID(t, "503"), DataSetID: onChainID(t, "9503"), PieceID: onChainIDPtr(t, "9903"), TransferMethod: model.StorageCopyTransferMethodIngress, RetrievalURL: "https://provider.example/old-risk"},
	})
	if _, err := repos.Contents.BindReadableUploadForVersion(ctx, repository.BindReadableUploadForVersionInput{
		ContentID: oldContent.ID,
		BucketID:  bucket.ID,
		VersionID: oldVersion.VersionID,
	}); err != nil {
		t.Fatalf("BindReadableUploadForVersion old: %v", err)
	}
	if err := repos.Objects.ClearContentCachePresence(ctx, oldContent.ID); err != nil {
		t.Fatalf("ClearContentCachePresence old: %v", err)
	}
	replacementContent, err := repos.Contents.EnsureContent(ctx, repository.EnsureContentInput{
		BucketID: bucket.ID, ContentSize: 6, Checksum: testutil.StorageChecksum("checksum-old-replacement"), RequestedCopies: 1,
	})
	if err != nil {
		t.Fatalf("EnsureContent replacement: %v", err)
	}
	replacement := &model.ObjectVersion{
		VersionID:   "01J000000000000000APIR03",
		BucketID:    bucket.ID,
		Key:         oldVersion.Key,
		ContentID:   &replacementContent.ID,
		Size:        6,
		ETag:        "etag-old-replacement",
		ContentType: "text/plain",
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, replacement); err != nil {
		t.Fatalf("CreateVersionAndSetCurrent replacement: %v", err)
	}

	summaries, err := repos.Contents.ListDataSetSummaries(ctx, bucket.ID)
	if err != nil {
		t.Fatalf("ListDataSetSummaries: %v", err)
	}
	byCopyIndex := make(map[int]repository.StorageDataSetSummary)
	for _, summary := range summaries {
		byCopyIndex[summary.CopyIndex] = summary
	}
	checkedAt := time.Now().UTC().Truncate(time.Microsecond)
	if checkedAt.Nanosecond() == 0 {
		checkedAt = checkedAt.Add(time.Microsecond)
	}
	if err := repos.Observability.ReplaceDataSetStates(ctx, checkedAt, []observability.DataSetState{
		{LocalDataSetID: byCopyIndex[0].ID, BucketID: bucket.ID, BucketName: bucket.Name, CopyIndex: 0, ProviderID: byCopyIndex[0].ProviderID, ChainDataSetID: byCopyIndex[0].DataSetID, LocalStatus: byCopyIndex[0].Status, Status: observability.StatusUnavailable, ReasonCodes: []observability.ReasonCode{observability.ReasonChainDataSetMissing}, LastCheckedAt: checkedAt, Evidence: map[string]any{}},
		{LocalDataSetID: byCopyIndex[1].ID, BucketID: bucket.ID, BucketName: bucket.Name, CopyIndex: 1, ProviderID: byCopyIndex[1].ProviderID, ChainDataSetID: byCopyIndex[1].DataSetID, LocalStatus: byCopyIndex[1].Status, Status: observability.StatusAvailable, LastCheckedAt: checkedAt, Evidence: map[string]any{}},
		{LocalDataSetID: byCopyIndex[2].ID, BucketID: bucket.ID, BucketName: bucket.Name, CopyIndex: 2, ProviderID: byCopyIndex[2].ProviderID, ChainDataSetID: byCopyIndex[2].DataSetID, LocalStatus: byCopyIndex[2].Status, Status: observability.StatusDegraded, ReasonCodes: []observability.ReasonCode{observability.ReasonChainDataSetUnmanaged}, LastCheckedAt: checkedAt, Evidence: map[string]any{}},
	}); err != nil {
		t.Fatalf("ReplaceDataSetStates: %v", err)
	}

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/" + bucket.Name + "/storage-health/affected-versions?prefix=" + url.QueryEscape("docs/") + "&limit=1")
	if err != nil {
		t.Fatalf("GET affected versions: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	var body struct {
		CopyHealth json.RawMessage `json:"copy_health"`
		Versions   []struct {
			Key                      string          `json:"key"`
			VersionID                string          `json:"version_id"`
			CreatedAt                string          `json:"created_at"`
			UpdatedAt                string          `json:"updated_at"`
			IsCurrent                bool            `json:"is_current"`
			InCache                  bool            `json:"in_cache"`
			ReadableAlternativeCount int             `json:"readable_alternative_count"`
			HasReadableAlternative   bool            `json:"has_readable_alternative"`
			CopyHealth               json.RawMessage `json:"copy_health"`
			RiskDataSets             []struct {
				LocalDataSetID int64  `json:"local_data_set_id"`
				CopyIndex      int    `json:"copy_index"`
				ProviderID     string `json:"provider_id"`
				DataSetID      string `json:"data_set_id"`
				LocalStatus    string `json:"local_status"`
				StorageHealth  struct {
					Status      string                     `json:"status"`
					ReasonCodes []observability.ReasonCode `json:"reason_codes"`
					LastChecked string                     `json:"last_checked_at"`
				} `json:"storage_health"`
			} `json:"risk_data_sets"`
		} `json:"versions"`
		HasMore           bool   `json:"has_more"`
		NextKeyMarker     string `json:"next_key_marker"`
		NextVersionMarker string `json:"next_version_marker"`
		NextCreatedAt     string `json:"next_created_at_marker"`
		StaleBefore       string `json:"stale_before"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if body.CopyHealth != nil {
		t.Fatalf("response copy_health = %s, want omitted", body.CopyHealth)
	}
	if len(body.Versions) != 1 || body.Versions[0].VersionID != currentVersion.VersionID || !body.Versions[0].IsCurrent {
		t.Fatalf("first page versions = %#v, want current risk version first", body.Versions)
	}
	if !body.Versions[0].InCache {
		t.Fatalf("current in_cache = false, want true")
	}
	if _, err := time.Parse(time.RFC3339Nano, body.Versions[0].CreatedAt); err != nil {
		t.Fatalf("created_at = %q, want RFC3339Nano: %v", body.Versions[0].CreatedAt, err)
	}
	if _, err := time.Parse(time.RFC3339Nano, body.Versions[0].UpdatedAt); err != nil {
		t.Fatalf("updated_at = %q, want RFC3339Nano: %v", body.Versions[0].UpdatedAt, err)
	}
	if body.Versions[0].CopyHealth != nil {
		t.Fatalf("version copy_health = %s, want omitted", body.Versions[0].CopyHealth)
	}
	if !body.Versions[0].HasReadableAlternative || body.Versions[0].ReadableAlternativeCount != 1 {
		t.Fatalf("current alternative = %#v, want one recorded readable alternative", body.Versions[0])
	}
	if len(body.Versions[0].RiskDataSets) != 1 || body.Versions[0].RiskDataSets[0].LocalDataSetID != byCopyIndex[0].ID || body.Versions[0].RiskDataSets[0].StorageHealth.Status != string(observability.StatusUnavailable) {
		t.Fatalf("current risk datasets = %#v, want unavailable dataset", body.Versions[0].RiskDataSets)
	}
	if !body.HasMore || body.NextKeyMarker != currentVersion.Key || body.NextVersionMarker != currentVersion.VersionID || body.NextCreatedAt == "" {
		t.Fatalf("pagination = %#v, want next marker after current", body)
	}
	if _, err := time.Parse(time.RFC3339Nano, body.NextCreatedAt); err != nil {
		t.Fatalf("next_created_at_marker = %q, want RFC3339Nano: %v", body.NextCreatedAt, err)
	}
	if _, err := time.Parse(time.RFC3339Nano, body.StaleBefore); err != nil {
		t.Fatalf("stale_before = %q, want RFC3339Nano: %v", body.StaleBefore, err)
	}
	if got, want := body.Versions[0].RiskDataSets[0].StorageHealth.LastChecked, checkedAt.Format(time.RFC3339Nano); got != want {
		t.Fatalf("risk dataset last_checked_at = %q, want %q", got, want)
	}

	secondPageURL := ts.URL + "/api/v1/buckets/" + bucket.Name + "/storage-health/affected-versions?key_marker=" + url.QueryEscape(body.NextKeyMarker) + "&version_marker=" + url.QueryEscape(body.NextVersionMarker) + "&created_at_marker=" + url.QueryEscape(body.NextCreatedAt)
	resp, err = http.Get(secondPageURL)
	if err != nil {
		t.Fatalf("GET affected versions second page: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var missingCutoffBody struct {
		Error string `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&missingCutoffBody); err != nil {
		t.Fatalf("Decode missing cutoff: %v", err)
	}
	if resp.StatusCode != http.StatusBadRequest || missingCutoffBody.Error != "key_marker, version_marker, created_at_marker, and stale_before must be provided together" {
		t.Fatalf("second page without cutoff status/body = %d/%#v, want stable cutoff error", resp.StatusCode, missingCutoffBody)
	}

	secondPageURL += "&stale_before=" + url.QueryEscape(body.StaleBefore)
	resp, err = http.Get(secondPageURL)
	if err != nil {
		t.Fatalf("GET affected versions second page with cutoff: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("second page with cutoff status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	resp, err = http.Get(ts.URL + "/api/v1/buckets/" + bucket.Name + "/storage-health/affected-versions?local_data_set_id=" + strconv.FormatInt(byCopyIndex[2].ID, 10))
	if err != nil {
		t.Fatalf("GET affected versions dataset: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("dataset status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	var datasetBody struct {
		Versions []struct {
			VersionID                string `json:"version_id"`
			IsCurrent                bool   `json:"is_current"`
			InCache                  bool   `json:"in_cache"`
			ReadableAlternativeCount int    `json:"readable_alternative_count"`
		} `json:"versions"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&datasetBody); err != nil {
		t.Fatalf("Decode dataset: %v", err)
	}
	if len(datasetBody.Versions) != 1 || datasetBody.Versions[0].VersionID != oldVersion.VersionID || datasetBody.Versions[0].IsCurrent || datasetBody.Versions[0].ReadableAlternativeCount != 0 {
		t.Fatalf("dataset filtered versions = %#v, want retained old version without alternative", datasetBody.Versions)
	}
	if datasetBody.Versions[0].InCache {
		t.Fatalf("dataset filtered in_cache = true, want false")
	}

	resp, err = http.Get(ts.URL + "/api/v1/buckets/" + otherBucket.Name + "/storage-health/affected-versions?local_data_set_id=" + strconv.FormatInt(byCopyIndex[0].ID, 10))
	if err != nil {
		t.Fatalf("GET affected versions other bucket dataset: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var emptyBody struct {
		Versions []struct{} `json:"versions"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&emptyBody); err != nil {
		t.Fatalf("Decode other bucket dataset: %v", err)
	}
	if resp.StatusCode != http.StatusOK || len(emptyBody.Versions) != 0 {
		t.Fatalf("other bucket dataset status/body = %d/%#v, want empty OK", resp.StatusCode, emptyBody)
	}

	resp, err = http.Get(ts.URL + "/api/v1/buckets/" + bucket.Name + "/storage-health/affected-versions?prefix=docs/&key=docs/current.txt")
	if err != nil {
		t.Fatalf("GET affected versions conflicting filters: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("conflicting filter status = %d, want %d", resp.StatusCode, http.StatusBadRequest)
	}

	resp, err = http.Get(ts.URL + "/api/v1/buckets/" + bucket.Name + "/storage-health/affected-versions?local_data_set_id=bad")
	if err != nil {
		t.Fatalf("GET affected versions invalid dataset: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid dataset status = %d, want %d", resp.StatusCode, http.StatusBadRequest)
	}

	for _, query := range []string{
		"key_marker=" + url.QueryEscape(currentVersion.Key),
		"key_marker=" + url.QueryEscape(currentVersion.Key) + "&version_marker=" + url.QueryEscape(currentVersion.VersionID),
	} {
		resp, err = http.Get(ts.URL + "/api/v1/buckets/" + bucket.Name + "/storage-health/affected-versions?" + query)
		if err != nil {
			t.Fatalf("GET affected versions invalid marker %q: %v", query, err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("invalid marker %q status = %d, want %d", query, resp.StatusCode, http.StatusBadRequest)
		}
	}
	resp, err = http.Get(ts.URL + "/api/v1/buckets/" + bucket.Name + "/storage-health/affected-versions?key_marker=" + url.QueryEscape(currentVersion.Key) + "&version_marker=" + url.QueryEscape(currentVersion.VersionID) + "&created_at_marker=not-a-time&stale_before=" + url.QueryEscape(body.StaleBefore))
	if err != nil {
		t.Fatalf("GET affected versions invalid marker time: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var invalidTimeBody struct {
		Error string `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&invalidTimeBody); err != nil {
		t.Fatalf("Decode invalid marker time: %v", err)
	}
	if resp.StatusCode != http.StatusBadRequest || invalidTimeBody.Error != "created_at_marker must be RFC3339Nano" {
		t.Fatalf("invalid marker time status/body = %d/%#v, want RFC3339Nano error", resp.StatusCode, invalidTimeBody)
	}
	resp, err = http.Get(ts.URL + "/api/v1/buckets/" + bucket.Name + "/storage-health/affected-versions?stale_before=not-a-time")
	if err != nil {
		t.Fatalf("GET affected versions invalid stale_before: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var invalidCutoffBody struct {
		Error string `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&invalidCutoffBody); err != nil {
		t.Fatalf("Decode invalid stale_before: %v", err)
	}
	if resp.StatusCode != http.StatusBadRequest || invalidCutoffBody.Error != "stale_before must be RFC3339Nano" {
		t.Fatalf("invalid stale_before status/body = %d/%#v, want RFC3339Nano error", resp.StatusCode, invalidCutoffBody)
	}

	resp, err = http.Get(ts.URL + "/api/v1/buckets/BadBucket/storage-health/affected-versions")
	if err != nil {
		t.Fatalf("GET affected versions invalid bucket: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid bucket status = %d, want %d", resp.StatusCode, http.StatusBadRequest)
	}

	resp, err = http.Get(ts.URL + "/api/v1/buckets/missing-storage-risk-bucket/storage-health/affected-versions")
	if err != nil {
		t.Fatalf("GET affected versions missing bucket: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing bucket status = %d, want %d", resp.StatusCode, http.StatusNotFound)
	}
}

func TestAPIBucketStorageHealthAffectedVersionsClampsLimit(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "storage-risk-limit-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}

	for i := range 51 {
		_, versionID := seedAdminObjectVersion(t, srv.db, repos, bucket, fmt.Sprintf("docs/limit-%03d.txt", i), int64(i+1),
			fmt.Sprintf("etag-limit-%03d", i), fmt.Sprintf("checksum-limit-%03d", i), "text/plain", model.ObjectStateCached)
		version, err := repos.Objects.GetVersionByID(ctx, versionID)
		if err != nil || version == nil {
			t.Fatalf("GetVersionByID %d: version=%v err=%v", i, version, err)
		}
		content := adminContentForVersion(t, repos, version)
		seedAdminCommittedCopies(t, srv.db, repos, bucket.ID, content.ID, fmt.Sprintf("bafk2bzacelimit%03d", i), []adminStorageCopySeed{{
			CopyIndex:      0,
			ProviderID:     onChainID(t, "901"),
			DataSetID:      onChainID(t, "9901"),
			PieceID:        onChainIDPtr(t, fmt.Sprintf("99010%d", i)),
			TransferMethod: model.StorageCopyTransferMethodIngress,
			RetrievalURL:   fmt.Sprintf("https://provider.example/limit-%03d", i),
		}})
		if _, err := repos.Contents.BindReadableUploadForVersion(ctx, repository.BindReadableUploadForVersionInput{
			ContentID: content.ID,
			BucketID:  bucket.ID,
			VersionID: version.VersionID,
		}); err != nil {
			t.Fatalf("BindReadableUploadForVersion %d: %v", i, err)
		}
	}

	summaries, err := repos.Contents.ListDataSetSummaries(ctx, bucket.ID)
	if err != nil {
		t.Fatalf("ListDataSetSummaries: %v", err)
	}
	if len(summaries) != 1 {
		t.Fatalf("data set summaries = %d, want 1", len(summaries))
	}
	checkedAt := time.Now().UTC()
	if err := repos.Observability.ReplaceDataSetStates(ctx, checkedAt, []observability.DataSetState{{
		LocalDataSetID: summaries[0].ID,
		BucketID:       bucket.ID,
		BucketName:     bucket.Name,
		CopyIndex:      summaries[0].CopyIndex,
		ProviderID:     summaries[0].ProviderID,
		ChainDataSetID: summaries[0].DataSetID,
		LocalStatus:    summaries[0].Status,
		Status:         observability.StatusUnavailable,
		ReasonCodes:    []observability.ReasonCode{observability.ReasonChainDataSetMissing},
		LastCheckedAt:  checkedAt,
		Evidence:       map[string]any{},
	}}); err != nil {
		t.Fatalf("ReplaceDataSetStates: %v", err)
	}

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()
	resp, err := http.Get(ts.URL + "/api/v1/buckets/" + bucket.Name + "/storage-health/affected-versions?limit=1001")
	if err != nil {
		t.Fatalf("GET affected versions: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var body struct {
		Versions []struct{} `json:"versions"`
		HasMore  bool       `json:"has_more"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if resp.StatusCode != http.StatusOK || body.HasMore || len(body.Versions) != 51 {
		t.Fatalf("status/body = %d/%#v, want all 51 versions with clamped limit", resp.StatusCode, body)
	}
}

func TestFailedUploadStatusAfterCacheTakeover(t *testing.T) {
	version := &model.ObjectVersion{State: model.ObjectStateFailed}
	if got := objectAdminStatus(version); got != objectAdminStatusWarning {
		t.Fatalf("ordinary failure status = %q, want warning", got)
	}
	version.LostOnTakeover = true
	if got := objectAdminStatus(version); got != objectAdminStatusUnavailable {
		t.Fatalf("lost upload status = %q, want unavailable", got)
	}
}

func TestAPIBucketObjects_StatusMappingAndDetail(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "status-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, warningVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "warning.txt", 4, "etag-warning", "checksum-warning", "text/plain", model.ObjectStateCached)
	markAdminFailedUpload(t, srv.db, repos, warningVersionID, "provider rejected piece")

	_, unavailableVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "unavailable.txt", 1, "etag-unavailable", "checksum-unavailable", "text/plain", model.ObjectStateCached)
	unavailableVersion, err := repos.Objects.GetVersionByID(ctx, unavailableVersionID)
	if err != nil || unavailableVersion == nil {
		t.Fatalf("GetVersionByID(unavailable): version=%v err=%v", unavailableVersion, err)
	}
	if err := repos.Objects.ClearContentCachePresence(ctx, *unavailableVersion.ContentID); err != nil {
		t.Fatalf("unavailable cache presence: %v", err)
	}

	_, storedVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "stored.txt", 2, "etag-stored", "checksum-stored", "text/plain", model.ObjectStateCached)
	acceptAdminVersionUpload(t, srv.db, repos, storedVersionID, "piece-stored", "https://provider.example/stored")

	partialCopies := 2
	partialBucket := &model.Bucket{Name: "status-partial-bucket", Status: model.BucketStatusActive, DefaultCopies: partialCopies, MinimumDurableCopies: partialCopies}
	if err := repos.Buckets.Create(ctx, partialBucket); err != nil {
		t.Fatalf("Buckets.Create(partial): %v", err)
	}
	_, partialVersionID := seedAdminObjectVersion(t, srv.db, repos, partialBucket, "partial.txt", 3, "etag-partial", "checksum-partial", "text/plain", model.ObjectStateCached)
	bindAdminPartialUpload(t, srv.db, repos, partialVersionID)

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	statusByKey := func(bucketName string) map[string]string {
		t.Helper()
		resp, err := http.Get(ts.URL + "/api/v1/buckets/" + bucketName + "/objects")
		if err != nil {
			t.Fatalf("GET bucket objects: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		var list struct {
			Objects []struct {
				Key    string `json:"key"`
				Status string `json:"status"`
			} `json:"objects"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
			t.Fatalf("Decode list: %v", err)
		}
		byKey := map[string]string{}
		for _, object := range list.Objects {
			byKey[object.Key] = object.Status
		}
		return byKey
	}

	main := statusByKey("status-bucket")
	if main["warning.txt"] != "warning" {
		t.Fatalf("warning status = %q, want warning", main["warning.txt"])
	}
	if main["unavailable.txt"] != "unavailable" {
		t.Fatalf("unavailable status = %q, want unavailable", main["unavailable.txt"])
	}
	if main["stored.txt"] != "success" {
		t.Fatalf("stored status = %q, want success", main["stored.txt"])
	}
	if partial := statusByKey("status-partial-bucket"); partial["partial.txt"] != "syncing" {
		t.Fatalf("partial status = %q, want syncing", partial["partial.txt"])
	}

	resp, err := http.Get(ts.URL + "/api/v1/buckets/status-bucket/objects/status-detail?version_id=" + url.QueryEscape(warningVersionID))
	if err != nil {
		t.Fatalf("GET status detail: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status detail code = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	var detail objectStatusDetailResponse
	if err := json.NewDecoder(resp.Body).Decode(&detail); err != nil {
		t.Fatalf("Decode detail: %v", err)
	}
	if detail.VersionID != warningVersionID || detail.Status != "warning" {
		t.Fatalf("detail = %#v, want version %s warning", detail, warningVersionID)
	}
	if detail.State != string(model.ObjectStateFailed) {
		t.Fatalf("detail state = %q, want failed", detail.State)
	}
	if detail.Message == nil || *detail.Message != "provider rejected piece" {
		t.Fatalf("message = %#v, want provider rejected piece", detail.Message)
	}

	otherBucket := &model.Bucket{Name: "other-status-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, otherBucket); err != nil {
		t.Fatalf("other bucket: %v", err)
	}
	resp, err = http.Get(ts.URL + "/api/v1/buckets/other-status-bucket/objects/status-detail?version_id=" + url.QueryEscape(warningVersionID))
	if err != nil {
		t.Fatalf("GET status detail wrong bucket: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("wrong bucket status detail code = %d, want %d", resp.StatusCode, http.StatusNotFound)
	}
}

func TestAPIBucketObjectProvenance(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	identityResolver := &fakeAPIProviderIdentityResolver{
		identities: map[string]*providerIdentityResponse{
			"101": {
				RegistryProviderID:     "101",
				Name:                   "alpha-pdp",
				ServiceProviderAddress: "0x1111111111111111111111111111111111111111",
				FilecoinActorID:        "f01234",
				ServiceURL:             "https://alpha.example",
			},
		},
	}
	srv.WithProviderIdentityResolver(identityResolver)
	ctx := context.Background()

	provenanceCopies := 2
	bucket := &model.Bucket{Name: "provenance-bucket", Status: model.BucketStatusActive, DefaultCopies: provenanceCopies, MinimumDurableCopies: provenanceCopies}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, oldVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "file.txt", 7, "etag-old-provenance", "checksum-old-provenance", "text/plain", model.ObjectStateStored)
	_, versionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "file.txt", 8, "etag-provenance", "checksum-provenance", "text/plain", model.ObjectStateCached)
	version, err := repos.Objects.GetVersionByID(ctx, versionID)
	if err != nil || version == nil {
		t.Fatalf("GetVersionByID: version=%v err=%v", version, err)
	}
	content := adminContentForVersion(t, repos, version)
	pieceCID := "bafk2bzaceadminprovenance"
	seedAdminCommittedCopies(t, srv.db, repos, bucket.ID, content.ID, pieceCID, []adminStorageCopySeed{
		{ProviderID: onChainID(t, "101"), DataSetID: onChainID(t, "1001"), PieceID: onChainIDPtr(t, "2001"), TransferMethod: model.StorageCopyTransferMethodIngress, RetrievalURL: "https://ingress.example/piece"},
		{ProviderID: onChainID(t, "102"), DataSetID: onChainID(t, "2002"), PieceID: onChainIDPtr(t, "3001"), TransferMethod: model.StorageCopyTransferMethodPeerPull, RetrievalURL: "https://peer.example/piece"},
	})
	copyRow, err := repos.Contents.GetUploadCopy(ctx, content.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	requestID := fmt.Sprintf("request-%d-%d", content.ID, copyRow.ID)
	if _, err := srv.db.NewUpdate().Model((*storagecommit.Request)(nil)).
		Set("tx_hash = ?", "0xcommit-submitted").Set("confirmed_tx_hash = ?", "0xcommit-confirmed").
		Where("request_id = ?", requestID).Exec(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := repos.Contents.BindReadableUploadForContent(ctx, repository.BindReadableUploadInput{
		ContentID: content.ID,
		BucketID:  bucket.ID,
	}); err != nil {
		t.Fatalf("BindReadableUploadForContent: %v", err)
	}
	if _, _, err := repos.Contents.FinalizeUploadIfTargetCopiesMet(ctx, repository.FinalizeUploadInput{ContentID: content.ID}); err != nil {
		t.Fatalf("FinalizeUploadIfTargetCopiesMet: %v", err)
	}

	_, noCopyVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "cached.txt", 3, "etag-cached", "checksum-cached", "text/plain", model.ObjectStateCached)
	_, partialVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "partial-provenance.txt", 4, "etag-partial-provenance", "checksum-partial-provenance", "text/plain", model.ObjectStateCached)
	bindAdminPartialUpload(t, srv.db, repos, partialVersionID)
	_, failedVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "failed-provenance.txt", 5, "etag-failed-provenance", "checksum-failed-provenance", "text/plain", model.ObjectStateCached)
	markAdminFailedUpload(t, srv.db, repos, failedVersionID, "provider rejected piece")
	replaceBucketDataSetObservability(t, repos, bucket.ID, observability.StatusAvailable, nil, time.Now().UTC())
	srv.WithObservability(observability.NewService(observability.ServiceOptions{
		Store:           repos.Observability,
		RefreshInterval: time.Hour,
	}))

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	type provenanceBody struct {
		VersionID       string            `json:"version_id"`
		Status          string            `json:"status"`
		PieceCID        string            `json:"piece_cid"`
		RequestedCopies int               `json:"requested_copies"`
		SuccessCopies   int               `json:"success_copies"`
		CopyHealth      apiCopyHealthBody `json:"copy_health"`
		Copies          []struct {
			TxHash           *string                   `json:"tx_hash"`
			ConfirmedTxHash  *string                   `json:"confirmed_tx_hash"`
			CopyIndex        int                       `json:"copy_index"`
			Status           string                    `json:"status"`
			Health           apiCopyHealthBody         `json:"health"`
			ProviderID       string                    `json:"provider_id"`
			ProviderIdentity *providerIdentityResponse `json:"provider_identity"`
			DataSetID        string                    `json:"data_set_id"`
			PieceID          string                    `json:"piece_id"`
			TransferMethod   string                    `json:"transfer_method"`
			RetrievalURL     string                    `json:"retrieval_url"`
			IsNewDataSet     bool                      `json:"is_new_data_set"`
		} `json:"copies"`
	}
	getProvenance := func(bucketName, targetVersionID string) (provenanceBody, int) {
		t.Helper()
		resp, err := http.Get(ts.URL + "/api/v1/buckets/" + bucketName + "/objects/provenance?version_id=" + url.QueryEscape(targetVersionID))
		if err != nil {
			t.Fatalf("GET provenance: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			return provenanceBody{}, resp.StatusCode
		}
		payload, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		var raw struct {
			Copies []map[string]json.RawMessage `json:"copies"`
		}
		if err := json.Unmarshal(payload, &raw); err != nil {
			t.Fatal(err)
		}
		for _, copy := range raw.Copies {
			if copy["tx_hash"] == nil || copy["confirmed_tx_hash"] == nil || copy["transaction_id"] != nil {
				t.Fatalf("copy transaction shape = %s", payload)
			}
		}
		var body provenanceBody
		if err := json.Unmarshal(payload, &body); err != nil {
			t.Fatalf("Decode provenance: %v", err)
		}
		return body, resp.StatusCode
	}

	detail, statusCode := getProvenance("provenance-bucket", versionID)
	if statusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", statusCode, http.StatusOK)
	}
	if detail.VersionID != versionID || detail.Status != "success" {
		t.Fatalf("detail status = %#v, want stored provenance", detail)
	}
	if detail.PieceCID != pieceCID || detail.RequestedCopies != 2 || detail.SuccessCopies != 2 {
		t.Fatalf("detail counts = %#v, want piece and 2/2 copies", detail)
	}
	if detail.CopyHealth.Status != string(observability.StatusAvailable) || detail.CopyHealth.RequestedCopies != 2 || detail.CopyHealth.ReadableCopies != 2 || len(detail.CopyHealth.ReasonCodes) != 0 {
		t.Fatalf("copy_health = %#v, want healthy 2/2 provenance", detail.CopyHealth)
	}
	if len(detail.Copies) != 2 || detail.Copies[0].ProviderID != "101" || detail.Copies[0].TransferMethod != string(model.StorageCopyTransferMethodIngress) || detail.Copies[1].TransferMethod != string(model.StorageCopyTransferMethodPeerPull) {
		t.Fatalf("copies = %#v, want provider scoped copy provenance", detail.Copies)
	}
	if detail.Copies[0].TxHash == nil || *detail.Copies[0].TxHash != "0xcommit-submitted" || detail.Copies[0].ConfirmedTxHash == nil || *detail.Copies[0].ConfirmedTxHash != "0xcommit-confirmed" {
		t.Fatalf("copy transaction fields = %#v", detail.Copies[0])
	}
	if _, err := srv.db.NewUpdate().Model((*storagecommit.Request)(nil)).
		Set("tx_hash = NULL").Set("confirmed_tx_hash = NULL").Set("status_url = NULL").Where("request_id = ?", requestID).Exec(ctx); err != nil {
		t.Fatal(err)
	}
	unknown, statusCode := getProvenance("provenance-bucket", versionID)
	if statusCode != http.StatusOK || unknown.Copies[0].TxHash != nil || unknown.Copies[0].ConfirmedTxHash != nil {
		t.Fatalf("unknown copy transactions = %#v (%d)", unknown, statusCode)
	}
	if detail.Copies[0].IsNewDataSet || detail.Copies[1].IsNewDataSet {
		t.Fatalf("copies = %#v, want reused data sets derived from the earlier content", detail.Copies)
	}
	if detail.Copies[0].Health.Status != string(observability.StatusAvailable) || len(detail.Copies[0].Health.ReasonCodes) != 0 {
		t.Fatalf("copy health = %#v, want healthy copy", detail.Copies[0].Health)
	}
	if detail.Copies[0].ProviderIdentity != nil {
		t.Fatalf("copy provider_identity = %#v, want none without a saved profile", detail.Copies[0].ProviderIdentity)
	}
	if detail.Copies[1].ProviderID != "102" || detail.Copies[1].ProviderIdentity != nil {
		t.Fatalf("secondary copy = %#v, want provider_id compatibility without identity when lookup fails", detail.Copies[1])
	}
	peerBinding, err := repos.Contents.GetDataSetBindingByCopyIndex(ctx, bucket.ID, 1)
	if err != nil || peerBinding == nil {
		t.Fatalf("GetDataSetBindingByCopyIndex peer: binding=%v err=%v", peerBinding, err)
	}
	// A draining generation still serves reads, so it keeps counting.
	if err := repos.Contents.MarkDataSetDraining(ctx, peerBinding.ID, "provider service ended"); err != nil {
		t.Fatalf("MarkDataSetDraining peer: %v", err)
	}
	drainingDetail, statusCode := getProvenance("provenance-bucket", versionID)
	if statusCode != http.StatusOK {
		t.Fatalf("draining status = %d, want %d", statusCode, http.StatusOK)
	}
	if drainingDetail.SuccessCopies != 2 {
		t.Fatalf("draining provenance = %#v, want draining dataset counted as readable", drainingDetail)
	}
	if len(identityResolver.requests) != 0 {
		t.Fatalf("provider identity requests = %#v, want no Registry fallback", identityResolver.requests)
	}

	oldDetail, statusCode := getProvenance("provenance-bucket", oldVersionID)
	if statusCode != http.StatusOK {
		t.Fatalf("old version status = %d, want %d", statusCode, http.StatusOK)
	}
	// The historical version was accepted against the same two-slot policy, so
	// it reports both replicas too.
	if oldDetail.VersionID != oldVersionID || oldDetail.Status != "success" || oldDetail.SuccessCopies != 2 ||
		len(oldDetail.Copies) != 2 || !oldDetail.Copies[0].IsNewDataSet || !oldDetail.Copies[1].IsNewDataSet {
		t.Fatalf("old version provenance = %#v, want historical stored version", oldDetail)
	}

	partialDetail, statusCode := getProvenance("provenance-bucket", partialVersionID)
	if statusCode != http.StatusOK {
		t.Fatalf("partial status = %d, want %d", statusCode, http.StatusOK)
	}
	if partialDetail.Status != "syncing" || partialDetail.SuccessCopies != 1 {
		t.Fatalf("partial provenance = %#v, want partially replicated detail", partialDetail)
	}

	failedDetail, statusCode := getProvenance("provenance-bucket", failedVersionID)
	if statusCode != http.StatusOK {
		t.Fatalf("failed status = %d, want %d", statusCode, http.StatusOK)
	}
	if failedDetail.Status != "warning" || failedDetail.SuccessCopies != 0 {
		t.Fatalf("failed provenance = %#v, want failed ingest detail", failedDetail)
	}

	// Once it is retired it serves nothing, and drops out of readable copies.
	if _, err := srv.db.NewUpdate().Model((*model.StorageDataSet)(nil)).
		Set("status = ?", model.StorageDataSetStatusRetired).
		Where("id = ?", peerBinding.ID).
		Exec(ctx); err != nil {
		t.Fatalf("retire peer binding: %v", err)
	}
	retiredDetail, statusCode := getProvenance("provenance-bucket", versionID)
	if statusCode != http.StatusOK {
		t.Fatalf("retired status = %d, want %d", statusCode, http.StatusOK)
	}
	if retiredDetail.SuccessCopies != 1 {
		t.Fatalf("retired provenance = %#v, want the retired dataset excluded from readable copies", retiredDetail)
	}

	// A version whose content has no copies yet still answers, with nothing to
	// show for provenance.
	noCopies, statusCode := getProvenance("provenance-bucket", noCopyVersionID)
	if statusCode != http.StatusOK {
		t.Fatalf("no-copy status = %d, want %d", statusCode, http.StatusOK)
	}
	if noCopies.VersionID != noCopyVersionID || len(noCopies.Copies) != 0 {
		t.Fatalf("no-copy provenance = %#v, want empty copy detail", noCopies)
	}

	otherBucket := &model.Bucket{Name: "other-provenance-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, otherBucket); err != nil {
		t.Fatalf("other bucket: %v", err)
	}
	_, statusCode = getProvenance("other-provenance-bucket", versionID)
	if statusCode != http.StatusNotFound {
		t.Fatalf("wrong bucket provenance code = %d, want %d", statusCode, http.StatusNotFound)
	}
}

func TestCacheRestoreProgressUsesSeparateScope(t *testing.T) {
	now := time.Now().UTC()
	copyRow := &model.StorageCopy{
		TransferMethod: model.StorageCopyTransferMethodCacheRestore,
		ContentSize:    10, IngressStoreAttempt: 1, IngressBytesTransferred: 4,
		ProgressUpdatedAt: &now,
	}
	progress := uploadProgressResponseFromUpload(copyRow)
	if progress == nil || progress.Scope != "cache_restore_store" || progress.UploadedBytes != 4 || progress.Percent == nil || *progress.Percent != 40 {
		t.Fatalf("cache restore progress = %#v", progress)
	}
}

func TestAPIBucketObjectVersions(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "versions-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, oldVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "file.txt", 4, "etag-old", "checksum-old", "text/plain", model.ObjectStateCached)
	acceptAdminVersionUpload(t, srv.db, repos, oldVersionID, "piece-old", "https://provider.example/old")
	_, currentVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "file.txt", 7, "etag-current", "checksum-current", "text/plain", model.ObjectStateCached)

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/versions-bucket/objects/versions?key=" + url.QueryEscape("file.txt"))
	if err != nil {
		t.Fatalf("GET object versions: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", resp.StatusCode, http.StatusOK, readBody(t, resp.Body))
	}

	var body struct {
		Versions []struct {
			VersionID string         `json:"version_id"`
			State     string         `json:"state"`
			Status    string         `json:"status"`
			Location  objectLocation `json:"location"`
			IsCurrent bool           `json:"is_current"`
		} `json:"versions"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(body.Versions) != 2 {
		t.Fatalf("versions len = %d, want 2", len(body.Versions))
	}
	if body.Versions[0].VersionID != currentVersionID || !body.Versions[0].IsCurrent {
		t.Fatalf("first version = %#v, want current %s", body.Versions[0], currentVersionID)
	}
	if body.Versions[1].VersionID != oldVersionID || body.Versions[1].IsCurrent {
		t.Fatalf("second version = %#v, want old %s", body.Versions[1], oldVersionID)
	}
	// Each version carries its own bytes here, so their derived positions differ.
	if body.Versions[0].Status != "uploading" {
		t.Fatalf("current version status = %q, want uploading", body.Versions[0].Status)
	}
	if body.Versions[0].State != string(model.ObjectStateCached) {
		t.Fatalf("current version state = %q, want cached", body.Versions[0].State)
	}
	if !body.Versions[0].Location.Cache || body.Versions[0].Location.Filecoin {
		t.Fatalf("current version location = %#v, want cache only", body.Versions[0].Location)
	}
	if body.Versions[1].Status != "success" {
		t.Fatalf("old version status = %q, want success", body.Versions[1].Status)
	}
	if body.Versions[1].State != string(model.ObjectStateStored) {
		t.Fatalf("old version state = %q, want stored", body.Versions[1].State)
	}
	if !body.Versions[1].Location.Cache || !body.Versions[1].Location.Filecoin {
		t.Fatalf("old version location = %#v, want cache and filecoin", body.Versions[1].Location)
	}

	resp, err = http.Get(ts.URL + "/api/v1/buckets/versions-bucket/objects/versions?key=" + url.QueryEscape("file.txt"))
	if err != nil {
		t.Fatalf("GET object versions raw: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var raw struct {
		Versions []map[string]any `json:"versions"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		t.Fatalf("Decode raw: %v", err)
	}
	if raw.Versions[0]["state"] != string(model.ObjectStateCached) {
		t.Fatalf("version list state = %#v, want cached", raw.Versions[0]["state"])
	}
	if _, ok := raw.Versions[0]["storage"]; ok {
		t.Fatal("version list exposed storage instead of location")
	}
}

func TestAPIBucketObjectDeletionsSupportsOffset(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "deletion-history-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	// object_deletions is a pure tombstone now: it records that a version was
	// removed and nothing about the cache.
	for i := 1; i <= 3; i++ {
		deletedAt := time.Date(2026, time.May, 10, 12, i, 0, 0, time.UTC)
		if _, err := srv.db.NewRaw(`INSERT INTO object_deletions
			(bucket_id, object_id, key, version_id, size, deleted_at)
			VALUES (?, ?, ?, ?, ?, ?)`,
			bucket.ID, int64(i), fmt.Sprintf("file-%d.txt", i), fmt.Sprintf("version-%d", i), int64(i), deletedAt,
		).Exec(ctx); err != nil {
			t.Fatalf("insert object deletion %d: %v", i, err)
		}
	}

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	req, err := http.NewRequest(http.MethodGet, ts.URL+"/api/v1/buckets/deletion-history-bucket/objects/deletions?limit=1&offset=1", nil)
	if err != nil {
		t.Fatalf("NewRequest object deletions: %v", err)
	}
	setBucketWriteHeaders(req)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("GET object deletions: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("object deletions status = %d, want %d, body=%s", resp.StatusCode, http.StatusOK, readBody(t, resp.Body))
	}
	var body struct {
		Deletions []struct {
			Key       string `json:"key"`
			VersionID string `json:"version_id"`
			DeletedAt string `json:"deleted_at"`
		} `json:"deletions"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode object deletions: %v", err)
	}
	if len(body.Deletions) != 1 || body.Deletions[0].Key != "file-2.txt" || body.Deletions[0].VersionID != "version-2" || body.Deletions[0].DeletedAt == "" {
		t.Fatalf("object deletions page = %#v, want second newest deletion", body.Deletions)
	}
}

func TestAPIBucketObjectPermanentDeleteRemovesVersion(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "version-permanent-delete-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, oldVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/file.txt", 7, "etag-old", "checksum-old", "text/plain", model.ObjectStateCached)
	_, currentVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/file.txt", 8, "etag-current", "checksum-current", "text/plain", model.ObjectStateCached)

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/buckets/version-permanent-delete-bucket/objects/permanent-delete", strings.NewReader(fmt.Sprintf(`{"key":%q,"version_id":%q}`, "folder/file.txt", currentVersionID)))
	if err != nil {
		t.Fatalf("NewRequest permanent delete version: %v", err)
	}
	setBucketWriteHeaders(req)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("POST permanent delete version: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("permanent delete version status = %d, want %d, body=%s", resp.StatusCode, http.StatusOK, readBody(t, resp.Body))
	}
	var body struct {
		Key          string `json:"key"`
		VersionID    string `json:"version_id"`
		CacheRelease string `json:"cache_release"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode permanent delete version: %v", err)
	}
	// The two versions carry different bytes, so removing one releases its own
	// content's cache file rather than retaining shared bytes.
	if body.Key != "folder/file.txt" || body.VersionID != currentVersionID || body.CacheRelease != "released" {
		t.Fatalf("permanent delete version response = %#v, want deleted version metadata", body)
	}
	gotVersion, err := repos.Objects.GetVersionByID(ctx, currentVersionID)
	if err != nil {
		t.Fatalf("GetVersionByID(deleted): %v", err)
	}
	if gotVersion != nil {
		t.Fatalf("data version still exists after version permanent delete: %#v", gotVersion)
	}
	gotOldVersion, err := repos.Objects.GetVersionByID(ctx, oldVersionID)
	if err != nil || gotOldVersion == nil {
		t.Fatalf("GetVersionByID(promoted): version=%v err=%v", gotOldVersion, err)
	}
	if !gotOldVersion.IsCurrent {
		t.Fatalf("old version is_current = false, want true after current version permanent delete")
	}
}

func TestAPIBucketObjectPermanentDeleteReleasesCacheWhenRequestIsCanceled(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "version-permanent-delete-cancel-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, currentVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/file.txt", 8, "etag-current", "checksum-current", "text/plain", model.ObjectStateCached)

	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	testCache := &cancelingDeleteCache{Cache: srv.cache, cancel: cancel}
	srv.cache = testCache

	req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets/version-permanent-delete-cancel-bucket/objects/permanent-delete", strings.NewReader(fmt.Sprintf(`{"key":%q,"version_id":%q}`, "folder/file.txt", currentVersionID))).WithContext(reqCtx)
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()
	newBucketAPIMux(srv).ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusOK, rr.Body.String())
	}
	var body struct {
		CacheRelease string `json:"cache_release"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	// Cache release runs on a context detached from the request, so cancelling
	// the caller must not leave the bytes behind.
	if body.CacheRelease != "released" {
		t.Fatalf("cache_release = %q, want released", body.CacheRelease)
	}
	if got := testCache.deletes.Load(); got != 1 {
		t.Fatalf("cache cleanup deletes = %d, want 1 after request cancellation", got)
	}
}

func TestAPIBucketObjectPermanentDeleteReportsCacheReleaseFailedOnCacheError(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "version-permanent-delete-cache-error-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, currentVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/file.txt", 8, "etag-current", "checksum-current", "text/plain", model.ObjectStateCached)

	srv.cache = &cancelingDeleteCache{Cache: srv.cache, deleteErr: errors.New("cache error")}
	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/buckets/version-permanent-delete-cache-error-bucket/objects/permanent-delete", strings.NewReader(fmt.Sprintf(`{"key":%q,"version_id":%q}`, "folder/file.txt", currentVersionID)))
	if err != nil {
		t.Fatalf("NewRequest permanent delete version: %v", err)
	}
	setBucketWriteHeaders(req)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("POST permanent delete version: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("permanent delete version status = %d, want %d, body=%s", resp.StatusCode, http.StatusOK, readBody(t, resp.Body))
	}
	var body struct {
		CacheRelease string `json:"cache_release"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode permanent delete version: %v", err)
	}
	// A failed release is reported, but the deletion itself still stands.
	if body.CacheRelease != "failed" {
		t.Fatalf("cache_release = %q, want failed", body.CacheRelease)
	}
	gotVersion, err := repos.Objects.GetVersionByID(ctx, currentVersionID)
	if err != nil {
		t.Fatalf("GetVersionByID(deleted): %v", err)
	}
	if gotVersion != nil {
		t.Fatalf("data version still exists after cache cleanup failed: %#v", gotVersion)
	}
	deletions, err := srv.db.NewSelect().
		Model((*model.ObjectDeletion)(nil)).
		Where("version_id = ?", currentVersionID).
		Count(ctx)
	if err != nil {
		t.Fatalf("count object deletions: %v", err)
	}
	if deletions != 1 {
		t.Fatalf("object deletion tombstones = %d, want 1", deletions)
	}
}

func TestAPIBucketObjectPermanentDeleteReportsCacheInUse(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "version-permanent-delete-in-use-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, versionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/file.txt", 8, "etag-current", "checksum-current", "text/plain", model.ObjectStateCached)
	testCache := &cancelingDeleteCache{Cache: srv.cache}
	srv.cache = testCache
	releaseReader, err := srv.cacheGate.HoldRead(ctx, adminVersionCacheKey(t, repos, versionID))
	if err != nil {
		t.Fatal(err)
	}
	defer releaseReader()

	req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets/version-permanent-delete-in-use-bucket/objects/permanent-delete", strings.NewReader(fmt.Sprintf(`{"key":%q,"version_id":%q}`, "folder/file.txt", versionID)))
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()
	newBucketAPIMux(srv).ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusOK, rr.Body.String())
	}
	var body struct {
		CacheRelease         string `json:"cache_release"`
		StorageCleanupTaskID *int64 `json:"storage_cleanup_task_id"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if body.CacheRelease != "in_use" || body.StorageCleanupTaskID == nil {
		t.Fatalf("permanent delete response = %#v, want in_use with a storage cleanup task", body)
	}
	if got := testCache.deletes.Load(); got != 0 {
		t.Fatalf("cache deletes = %d, want 0 while the bytes are in use", got)
	}
	if gotVersion, err := repos.Objects.GetVersionByID(ctx, versionID); err != nil || gotVersion != nil {
		t.Fatalf("deleted version = %#v, err=%v", gotVersion, err)
	}
}

func TestAPIBucketDeletedObjectPermanentDeleteCompletesCacheCleanupWhenRequestIsCanceled(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "trash-permanent-delete-cancel-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/file.txt", 7, "etag-first", "checksum-first", "text/plain", model.ObjectStateCached)
	seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/file.txt", 8, "etag-second", "checksum-second", "text/plain", model.ObjectStateCached)
	marker, err := repos.Objects.CreateDeleteMarkerAndSetCurrent(ctx, bucket.ID, "folder/file.txt", model.NewVersionID())
	if err != nil {
		t.Fatalf("CreateDeleteMarkerAndSetCurrent: %v", err)
	}

	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	testCache := &cancelingDeleteCache{Cache: srv.cache, cancel: cancel}
	srv.cache = testCache

	req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets/trash-permanent-delete-cancel-bucket/objects/deleted/permanent-delete", strings.NewReader(fmt.Sprintf(`{"key":%q,"delete_marker_version_id":%q}`, "folder/file.txt", marker.VersionID))).WithContext(reqCtx)
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()
	newBucketAPIMux(srv).ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusOK, rr.Body.String())
	}
	var body struct {
		DataVersionsDeleted int `json:"data_versions_deleted"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if body.DataVersionsDeleted != 2 {
		t.Fatalf("data_versions_deleted = %d, want 2", body.DataVersionsDeleted)
	}
	if got := testCache.deletes.Load(); got != 2 {
		t.Fatalf("cache cleanup deletes = %d, want 2 after request cancellation", got)
	}
}

func TestAPIBucketDeletedObjectPermanentDeleteUsesIsolatedCacheCleanupContexts(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "trash-permanent-delete-context-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/file.txt", 7, "etag-first", "checksum-first", "text/plain", model.ObjectStateCached)
	seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/file.txt", 8, "etag-second", "checksum-second", "text/plain", model.ObjectStateCached)
	marker, err := repos.Objects.CreateDeleteMarkerAndSetCurrent(ctx, bucket.ID, "folder/file.txt", model.NewVersionID())
	if err != nil {
		t.Fatalf("CreateDeleteMarkerAndSetCurrent: %v", err)
	}

	testCache := &contextRecordingDeleteCache{Cache: srv.cache}
	srv.cache = testCache

	req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets/trash-permanent-delete-context-bucket/objects/deleted/permanent-delete", strings.NewReader(fmt.Sprintf(`{"key":%q,"delete_marker_version_id":%q}`, "folder/file.txt", marker.VersionID)))
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()
	newBucketAPIMux(srv).ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusOK, rr.Body.String())
	}
	contexts := testCache.recordedContexts()
	if got := len(contexts); got != 2 {
		t.Fatalf("cache cleanup contexts = %d, want 2", got)
	}
	if contexts[0] == contexts[1] {
		t.Fatal("cache cleanup reused one context across deleted versions")
	}
}

func TestAPIBucketDeletedObjectPermanentDeleteReportsEveryCacheCleanupOutcome(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "trash-permanent-delete-parallel-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, firstVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/file.txt", 7, "etag-first", "checksum-first", "text/plain", model.ObjectStateCached)
	_, secondVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/file.txt", 8, "etag-second", "checksum-second", "text/plain", model.ObjectStateCached)
	seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/file.txt", 9, "etag-third", "checksum-third", "text/plain", model.ObjectStateCached)
	marker, err := repos.Objects.CreateDeleteMarkerAndSetCurrent(ctx, bucket.ID, "folder/file.txt", model.NewVersionID())
	if err != nil {
		t.Fatalf("CreateDeleteMarkerAndSetCurrent: %v", err)
	}

	testCache := &selectiveFailingDeleteCache{
		Cache:   srv.cache,
		failKey: adminVersionCacheKey(t, repos, secondVersionID),
	}
	srv.cache = testCache
	releaseReader, err := srv.cacheGate.HoldRead(ctx, adminVersionCacheKey(t, repos, firstVersionID))
	if err != nil {
		t.Fatal(err)
	}
	defer releaseReader()

	req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets/trash-permanent-delete-parallel-bucket/objects/deleted/permanent-delete", strings.NewReader(fmt.Sprintf(`{"key":%q,"delete_marker_version_id":%q}`, "folder/file.txt", marker.VersionID)))
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()
	newBucketAPIMux(srv).ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusOK, rr.Body.String())
	}
	var body struct {
		DataVersionsDeleted     int `json:"data_versions_deleted"`
		CacheCleanupFailedCount int `json:"cache_cleanup_failed_count"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if body.DataVersionsDeleted != 3 {
		t.Fatalf("data_versions_deleted = %d, want 3", body.DataVersionsDeleted)
	}
	if body.CacheCleanupFailedCount != 1 {
		t.Fatalf("cache_cleanup_failed_count = %d, want 1", body.CacheCleanupFailedCount)
	}
	if got := testCache.deletes.Load(); got != 2 {
		t.Fatalf("cache cleanup deletes = %d, want 2", got)
	}
}

func TestAPIBucketObjectPermanentDeleteReportsActiveStorageWork(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "version-permanent-delete-busy-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	_, versionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/file.txt", 8, "etag-current", "checksum-current", "text/plain", model.ObjectStateCached)
	version, err := repos.Objects.GetVersionByID(ctx, versionID)
	if err != nil || version == nil || version.ContentID == nil {
		t.Fatalf("GetVersionByID = %#v, err=%v", version, err)
	}
	// Ingest is scheduled against the content the version names.
	if _, _, err := srv.taskService.Enqueue(ctx, taskengine.EnqueueRequest{
		Type:  model.TaskTypeUploadPlan,
		Input: map[string]any{"content_id": *version.ContentID},
	}); err != nil {
		t.Fatalf("Enqueue upload task: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets/version-permanent-delete-busy-bucket/objects/permanent-delete", strings.NewReader(fmt.Sprintf(`{"key":%q,"version_id":%q}`, "folder/file.txt", versionID)))
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()
	newBucketAPIMux(srv).ServeHTTP(rr, req)
	if rr.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusConflict, rr.Body.String())
	}
	var body map[string]string
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	want := "Storage work for this version is still in progress or awaiting Filecoin confirmation. Check the related task, then try again."
	if body["error"] != want {
		t.Fatalf("error = %q, want %q", body["error"], want)
	}
}

func TestAPIBucketObjectDeletionsAllowsReadWithoutWriteHeader(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "deletion-history-auth-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/deletion-history-auth-bucket/objects/deletions")
	if err != nil {
		t.Fatalf("GET object deletions: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("object deletions status = %d, want %d, body=%s", resp.StatusCode, http.StatusOK, readBody(t, resp.Body))
	}
}

func TestAPIBucketObjects_RestoreRejectsStaleMarker(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "stale-restore-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	seedAdminObjectVersion(t, srv.db, repos, bucket, "file.txt", 4, "etag-old", "checksum-old", "text/plain", model.ObjectStateCached)
	marker, err := repos.Objects.CreateDeleteMarkerAndSetCurrent(ctx, bucket.ID, "file.txt", "01J0000000000000000000ADM1")
	if err != nil {
		t.Fatalf("CreateDeleteMarkerAndSetCurrent: %v", err)
	}
	seedAdminObjectVersion(t, srv.db, repos, bucket, "file.txt", 6, "etag-new", "checksum-new", "text/plain", model.ObjectStateCached)

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/buckets/stale-restore-bucket/objects/restore", strings.NewReader(fmt.Sprintf(`{"key":%q,"delete_marker_version_id":%q}`, "file.txt", marker.VersionID)))
	if err != nil {
		t.Fatalf("NewRequest restore: %v", err)
	}
	setBucketWriteHeaders(req)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("POST stale restore: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("status = %d, want %d, body=%s", resp.StatusCode, http.StatusConflict, readBody(t, resp.Body))
	}
}

func TestAPIBucketDeletedObjects_ExcludesMarkerWithoutDataVersion(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "empty-trash-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	marker, err := repos.Objects.CreateDeleteMarkerAndSetCurrent(ctx, bucket.ID, "missing.txt", "01J0000000000000000000ADM2")
	if err != nil {
		t.Fatalf("CreateDeleteMarkerAndSetCurrent: %v", err)
	}

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/empty-trash-bucket/objects/deleted")
	if err != nil {
		t.Fatalf("GET deleted objects: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var body struct {
		Objects []struct{} `json:"objects"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode deleted objects: %v", err)
	}
	if len(body.Objects) != 0 {
		t.Fatalf("deleted objects len = %d, want marker without data hidden", len(body.Objects))
	}

	req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/buckets/empty-trash-bucket/objects/restore", strings.NewReader(fmt.Sprintf(`{"key":%q,"delete_marker_version_id":%q}`, "missing.txt", marker.VersionID)))
	if err != nil {
		t.Fatalf("NewRequest restore: %v", err)
	}
	setBucketWriteHeaders(req)
	restoreResp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("POST restore without data: %v", err)
	}
	defer func() { _ = restoreResp.Body.Close() }()
	if restoreResp.StatusCode != http.StatusNotFound {
		t.Fatalf("restore status = %d, want %d, body=%s", restoreResp.StatusCode, http.StatusNotFound, readBody(t, restoreResp.Body))
	}
}

func TestAPIBucketObjectsIncludesPrimaryTransferProgress(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	bucket := &model.Bucket{Name: "object-progress-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(context.Background(), bucket); err != nil {
		t.Fatalf("Create bucket: %v", err)
	}
	seedAdminObjectVersion(t, srv.db, repos, bucket, "uploading.txt", 10, "etag-progress", "checksum-progress", "text/plain", model.ObjectStateUploading)
	upload, err := repos.Contents.EnsureContent(context.Background(), repository.EnsureContentInput{
		BucketID:        bucket.ID,
		ContentSize:     10,
		Checksum:        testutil.StorageChecksum("checksum-progress"),
		RequestedCopies: 3,
	})
	if err != nil {
		t.Fatalf("EnsureContent: %v", err)
	}
	// Ingress progress belongs to the transfer that produces it, so the content
	// needs its ingress copy before progress can be recorded.
	binding, err := repos.Contents.EnsureDataSetBinding(context.Background(), repository.EnsureDataSetBindingInput{
		BucketID:           bucket.ID,
		ProviderID:         onChainID(t, "101"),
		CopyIndex:          0,
		CreatedByContentID: upload.ID,
	})
	if err != nil {
		t.Fatalf("EnsureDataSetBinding: %v", err)
	}
	if err := repos.Contents.CreateUploadCopiesForBindings(context.Background(), upload.ID, []repository.UploadCopyBindingInput{{
		StorageDataSetID: binding.ID,
		CopyIndex:        0,
		TransferMethod:   model.StorageCopyTransferMethodIngress,
		ProviderID:       binding.ProviderID,
	}}); err != nil {
		t.Fatalf("CreateUploadCopiesForBindings: %v", err)
	}
	copies, err := repos.Contents.ListCopies(context.Background(), upload.ID)
	if err != nil || len(copies) != 1 {
		t.Fatalf("ListCopies = %#v, err=%v", copies, err)
	}
	taskRow, _, err := srv.taskService.Enqueue(t.Context(), taskengine.EnqueueRequest{
		Type:  model.TaskTypeStorageStore,
		Input: storagepipeline.CopyGenerationInput{CopyID: copies[0].ID, Generation: 1},
	})
	if err != nil {
		t.Fatalf("Enqueue store task: %v", err)
	}
	if err := repos.Contents.BindCopyTask(context.Background(), copies[0].ID, 1, taskRow.ID); err != nil {
		t.Fatalf("BindCopyTask: %v", err)
	}
	progressUpload, err := repos.Contents.BeginIngressStoreProgress(context.Background(), repository.BeginIngressStoreProgressInput{
		CopyID: copies[0].ID, Generation: 1, TaskID: taskRow.ID, Attempt: 1,
	})
	if err != nil {
		t.Fatalf("BeginIngressStoreProgress: %v", err)
	}
	if _, err := repos.Contents.RecordIngressStoreProgress(context.Background(), repository.RecordIngressStoreProgressInput{
		CopyID:        copies[0].ID,
		Generation:    1,
		TaskID:        taskRow.ID,
		Attempt:       progressUpload.IngressStoreAttempt,
		BytesUploaded: 4,
	}); err != nil {
		t.Fatalf("RecordIngressStoreProgress: %v", err)
	}

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()
	resp, err := http.Get(ts.URL + "/api/v1/buckets/object-progress-bucket/objects")
	if err != nil {
		t.Fatalf("GET objects: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var body struct {
		Objects []struct {
			Key      string                  `json:"key"`
			Progress *uploadProgressResponse `json:"progress"`
		} `json:"objects"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(body.Objects) != 1 || body.Objects[0].Key != "uploading.txt" {
		t.Fatalf("objects = %#v, want uploading object", body.Objects)
	}
	progress := body.Objects[0].Progress
	if progress == nil {
		t.Fatal("progress is nil, want primary transfer progress")
	}
	if progress.Scope != "ingress_store" || progress.Attempt != progressUpload.IngressStoreAttempt || progress.UploadedBytes != 4 || progress.TotalBytes != 10 || progress.Percent == nil || *progress.Percent != 40 || progress.Done {
		t.Fatalf("progress = %#v, want 4/10 primary transfer progress", progress)
	}
}

func TestAPIBucketObjects_LoadsUploadStatusInBatches(t *testing.T) {
	db := testutil.NewTestDB(t)
	counter := &storageUploadSelectCounter{}
	testutil.AddQueryHook(db, counter)
	localCache, err := cache.NewFilesystem(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatalf("creating test cache: %v", err)
	}
	repos := repository.NewRepositories(db)
	srv := newTestServer("127.0.0.1:0", db, localCache, 1<<20, repos, nil, nil, config.DefaultFilecoinCopies, testLogger())
	ctx := context.Background()
	bucket := &model.Bucket{Name: "batched-upload-status-bucket", Status: model.BucketStatusActive, DefaultCopies: 2, MinimumDurableCopies: 2}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	seedAdminObjectVersion(t, srv.db, repos, bucket, "stored.txt", 2, "etag-stored", "checksum-stored", "text/plain", model.ObjectStateStored)
	_, primaryVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "primary.txt", 3, "etag-primary", "checksum-primary", "text/plain", model.ObjectStateCached)
	markAdminStoredOnPrimaryUpload(t, srv.db, repos, primaryVersionID)
	_, partialVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "partial.txt", 4, "etag-partial", "checksum-partial", "text/plain", model.ObjectStateCached)
	bindAdminPartialUpload(t, srv.db, repos, partialVersionID)
	_, failedVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "failed.txt", 5, "etag-failed", "checksum-failed", "text/plain", model.ObjectStateCached)
	markAdminFailedUpload(t, srv.db, repos, failedVersionID, "provider rejected piece")

	counter.selects.Store(0)
	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()
	resp, err := http.Get(ts.URL + "/api/v1/buckets/batched-upload-status-bucket/objects")
	if err != nil {
		t.Fatalf("GET bucket objects: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", resp.StatusCode, http.StatusOK, readBody(t, resp.Body))
	}
	if got := counter.selects.Load(); got > 2 {
		t.Fatalf("storage upload selects = %d, want batched lookups no more than 2", got)
	}
}

func TestAPIBucketObjectVersions_LoadsUploadStatusInBatches(t *testing.T) {
	db := testutil.NewTestDB(t)
	counter := &storageUploadSelectCounter{}
	testutil.AddQueryHook(db, counter)
	localCache, err := cache.NewFilesystem(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatalf("creating test cache: %v", err)
	}
	repos := repository.NewRepositories(db)
	srv := newTestServer("127.0.0.1:0", db, localCache, 1<<20, repos, nil, nil, config.DefaultFilecoinCopies, testLogger())
	ctx := context.Background()
	bucket := &model.Bucket{Name: "batched-version-status-bucket", Status: model.BucketStatusActive, DefaultCopies: 2, MinimumDurableCopies: 2}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	seedAdminObjectVersion(t, srv.db, repos, bucket, "file.txt", 2, "etag-stored", "checksum-stored", "text/plain", model.ObjectStateStored)
	_, primaryVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "file.txt", 3, "etag-primary", "checksum-primary", "text/plain", model.ObjectStateCached)
	markAdminStoredOnPrimaryUpload(t, srv.db, repos, primaryVersionID)
	_, partialVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "file.txt", 4, "etag-partial", "checksum-partial", "text/plain", model.ObjectStateCached)
	bindAdminPartialUpload(t, srv.db, repos, partialVersionID)
	_, failedVersionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "file.txt", 5, "etag-failed", "checksum-failed", "text/plain", model.ObjectStateCached)
	markAdminFailedUpload(t, srv.db, repos, failedVersionID, "provider rejected piece")

	counter.selects.Store(0)
	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()
	resp, err := http.Get(ts.URL + "/api/v1/buckets/batched-version-status-bucket/objects/versions?key=" + url.QueryEscape("file.txt"))
	if err != nil {
		t.Fatalf("GET object versions: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", resp.StatusCode, http.StatusOK, readBody(t, resp.Body))
	}
	if got := counter.selects.Load(); got > 2 {
		t.Fatalf("storage upload selects = %d, want batched lookups no more than 2", got)
	}
}

func TestAPIBucketObjectUpload_PassesRequestToUploader(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "upload-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	uploadBody := "hello upload"
	size := int64(len(uploadBody))
	uploader := &recordingObjectUploader{
		output: s3response.PutObjectOutput{ETag: `"etag-upload"`, VersionID: model.NewVersionID(), Size: &size},
	}
	srv.WithObjectUploader(uploader)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets/upload-bucket/objects/upload?key="+url.QueryEscape("folder/report.txt"), strings.NewReader(uploadBody))
	req.SetPathValue("name", bucket.Name)
	req.Header.Set("Content-Type", "text/plain")
	setBucketWriteHeaders(req)
	rr := &writeDeadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	start := time.Now()

	srv.handleAPIUploadObject(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusOK, rr.Body.String())
	}
	if uploader.calls != 1 {
		t.Fatalf("uploader calls = %d, want 1", uploader.calls)
	}
	if uploader.bucket != bucket.Name {
		t.Fatalf("bucket = %q, want %q", uploader.bucket, bucket.Name)
	}
	if uploader.key != "folder/report.txt" {
		t.Fatalf("key = %q, want folder/report.txt", uploader.key)
	}
	if uploader.contentType != "text/plain" {
		t.Fatalf("content type = %q, want text/plain", uploader.contentType)
	}
	if !uploader.hasContentLength || uploader.contentLength != size {
		t.Fatalf("content length = %d set=%v, want %d", uploader.contentLength, uploader.hasContentLength, size)
	}
	if uploader.body != uploadBody {
		t.Fatalf("body = %q, want %q", uploader.body, uploadBody)
	}
	if len(rr.deadlines) != 1 {
		t.Fatalf("write deadlines = %#v, want single upload deadline", rr.deadlines)
	}
	deadline := rr.deadlines[0]
	if deadline.IsZero() {
		t.Fatalf("write deadline = %v, want finite upload deadline", deadline)
	}
	minDeadline := start.Add(time.Hour)
	maxDeadline := time.Now().Add(time.Hour + time.Second)
	if deadline.Before(minDeadline) || deadline.After(maxDeadline) {
		t.Fatalf("write deadline = %v, want between %v and %v", deadline, minDeadline, maxDeadline)
	}
	var body struct {
		Key         string `json:"key"`
		VersionID   string `json:"version_id"`
		ETag        string `json:"etag"`
		Size        int64  `json:"size"`
		ContentType string `json:"content_type"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if body.Key != "folder/report.txt" || body.VersionID == "" || body.ETag != `"etag-upload"` || body.Size != size || body.ContentType != "text/plain" {
		t.Fatalf("response = %#v, want uploaded object metadata", body)
	}
}

func TestAPIBucketObjectUpload_RejectsMissingUploaderSize(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "upload-missing-size-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	uploader := &recordingObjectUploader{
		output: s3response.PutObjectOutput{ETag: `"etag-upload"`, VersionID: model.NewVersionID()},
	}
	srv.WithObjectUploader(uploader)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets/upload-missing-size-bucket/objects/upload?key=file.txt", strings.NewReader("body"))
	req.SetPathValue("name", bucket.Name)
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()

	srv.handleAPIUploadObject(rr, req)

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusInternalServerError, rr.Body.String())
	}
	if uploader.calls != 1 {
		t.Fatalf("uploader calls = %d, want 1", uploader.calls)
	}
	if !strings.Contains(rr.Body.String(), "uploader did not return object size") {
		t.Fatalf("body = %s, want missing size error", rr.Body.String())
	}
}

func TestAPIBucketObjectUpload_PassesSmallObjectsToUploader(t *testing.T) {
	for _, size := range []int{0, 1, 126} {
		t.Run(strconv.Itoa(size)+" bytes", func(t *testing.T) {
			srv, repos := newBucketAPITestServer(t)
			bucket := &model.Bucket{Name: "upload-small-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
			if err := repos.Buckets.Create(t.Context(), bucket); err != nil {
				t.Fatalf("Buckets.Create: %v", err)
			}
			body := strings.Repeat("a", size)
			storedSize := int64(size)
			uploader := &recordingObjectUploader{output: s3response.PutObjectOutput{ETag: `"etag"`, VersionID: "version", Size: &storedSize}}
			srv.WithObjectUploader(uploader)

			req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets/upload-small-bucket/objects/upload?key=small.txt", strings.NewReader(body))
			req.SetPathValue("name", bucket.Name)
			setBucketWriteHeaders(req)
			rr := httptest.NewRecorder()

			srv.handleAPIUploadObject(rr, req)

			if rr.Code != http.StatusOK {
				t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusOK, rr.Body.String())
			}
			if uploader.calls != 1 || uploader.body != body || !uploader.hasContentLength || uploader.contentLength != storedSize {
				t.Fatalf("uploader = calls:%d body:%q length:%d declared:%t, want the %d-byte body passed through",
					uploader.calls, uploader.body, uploader.contentLength, uploader.hasContentLength, size)
			}
		})
	}
}

func TestAPIBucketObjectUpload_RejectsFOCSizeLimits(t *testing.T) {
	for _, tt := range []struct {
		name      string
		encrypted bool
		limit     int64
	}{
		{name: "plain", limit: objectlimits.MaxFOCUploadSize},
		{name: "encrypted", encrypted: true, limit: objectlimits.MaxEncryptedObjectSize},
	} {
		t.Run(tt.name, func(t *testing.T) {
			srv, repos := newBucketAPITestServer(t)
			ctx := context.Background()
			bucket := &model.Bucket{Name: "upload-size-limit-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
			if tt.encrypted {
				key, err := testutil.ObjectCrypt().NewBucketKey()
				if err != nil {
					t.Fatal(err)
				}
				bucket.EncryptionGroupKeyID = &key.GroupKeyID
				bucket.EncryptionCommitment = &key.Commitment
			}
			if err := repos.Buckets.Create(ctx, bucket); err != nil {
				t.Fatalf("Buckets.Create: %v", err)
			}
			uploader := &recordingObjectUploader{}
			srv.WithObjectUploader(uploader)

			req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets/upload-size-limit-bucket/objects/upload?key=file.txt", strings.NewReader("short body"))
			req.ContentLength = objectlimits.MaxFOCUploadSize + 1
			req.SetPathValue("name", bucket.Name)
			setBucketWriteHeaders(req)
			rr := httptest.NewRecorder()

			srv.handleAPIUploadObject(rr, req)

			if rr.Code != http.StatusRequestEntityTooLarge {
				t.Fatalf("status = %d, want 413, body=%s", rr.Code, rr.Body.String())
			}
			if uploader.calls != 0 {
				t.Fatalf("uploader calls = %d, want 0", uploader.calls)
			}
			want := "EntityTooLarge: " + objectlimits.TooLarge(req.ContentLength, tt.limit).Error()
			if !strings.Contains(rr.Body.String(), want) {
				t.Fatalf("body = %s, want %s", rr.Body.String(), want)
			}
		})
	}
}

func TestAPIBucketObjectUpload_RejectsEmptyKey(t *testing.T) {
	srv, _ := newBucketAPITestServer(t)
	uploader := &recordingObjectUploader{}
	srv.WithObjectUploader(uploader)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets/upload-bucket/objects/upload", strings.NewReader("body"))
	req.SetPathValue("name", "upload-bucket")
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()

	srv.handleAPIUploadObject(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusBadRequest, rr.Body.String())
	}
	if uploader.calls != 0 {
		t.Fatalf("uploader calls = %d, want 0", uploader.calls)
	}
}

func TestAPIBucketObjectUpload_RejectsInvalidObjectKey(t *testing.T) {
	srv, _ := newBucketAPITestServer(t)
	uploader := &recordingObjectUploader{}
	srv.WithObjectUploader(uploader)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets/upload-bucket/objects/upload?key="+url.QueryEscape("folder/\x00/file.txt"), strings.NewReader("body"))
	req.SetPathValue("name", "upload-bucket")
	setBucketWriteHeaders(req)
	rr := httptest.NewRecorder()

	srv.handleAPIUploadObject(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusBadRequest, rr.Body.String())
	}
	if uploader.calls != 0 {
		t.Fatalf("uploader calls = %d, want 0", uploader.calls)
	}
	if !strings.Contains(rr.Body.String(), "NUL") {
		t.Fatalf("body = %s, want NUL error", rr.Body.String())
	}
}

func TestAPIBucketObjectUpload_MapsUploaderErrors(t *testing.T) {
	srv, _ := newBucketAPITestServer(t)

	tests := []struct {
		name      string
		err       error
		status    int
		wantError string
	}{
		{name: "s3 api error", err: s3err.GetAPIError(s3err.ErrNoSuchBucket), status: http.StatusNotFound},
		{name: "typed s3 error", err: s3err.GetInvalidArgumentErr(s3err.InvalidArgPartNumber, "0"), status: http.StatusBadRequest, wantError: "InvalidArgument"},
		{
			name:      "slow down shows its reason",
			err:       s3err.APIError{Code: "SlowDown", Description: "The local cache is full. Please retry later.", HTTPStatusCode: http.StatusServiceUnavailable},
			status:    http.StatusServiceUnavailable,
			wantError: "The local cache is full. Please retry later.",
		},
		{
			name:      "too large for the bucket shows the limit",
			err:       s3err.APIError{Code: "EntityTooLarge", Description: objectlimits.TooLarge(objectlimits.MaxFOCUploadSize, objectlimits.MaxEncryptedObjectSize).Error(), HTTPStatusCode: http.StatusBadRequest},
			status:    http.StatusRequestEntityTooLarge,
			wantError: "EntityTooLarge: object size 1065353216 exceeds the maximum of 1064304640 bytes",
		},
		{
			name:      "wrapped size error shows only the bucket limit",
			err:       fmt.Errorf("staging object: %w", objectlimits.TooLarge(objectlimits.MaxEncryptedObjectSize+1, objectlimits.MaxEncryptedObjectSize)),
			status:    http.StatusRequestEntityTooLarge,
			wantError: "EntityTooLarge: object size 1064304641 exceeds the maximum of 1064304640 bytes",
		},
		{
			name:      "http max bytes",
			err:       fmt.Errorf("staging object: %w", &http.MaxBytesError{Limit: objectlimits.MaxFOCUploadSize}),
			status:    http.StatusRequestEntityTooLarge,
			wantError: "EntityTooLarge",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv.WithObjectUploader(&recordingObjectUploader{err: tt.err})

			req := httptest.NewRequest(http.MethodPost, "/api/v1/buckets/missing-bucket/objects/upload?key=file.txt", strings.NewReader("body"))
			req.SetPathValue("name", "missing-bucket")
			setBucketWriteHeaders(req)
			rr := httptest.NewRecorder()

			srv.handleAPIUploadObject(rr, req)

			if rr.Code != tt.status {
				t.Fatalf("status = %d, want %d, body=%s", rr.Code, tt.status, rr.Body.String())
			}
			var body map[string]string
			if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if body["error"] == "" {
				t.Fatal("expected error message")
			}
			if tt.wantError != "" && !strings.Contains(body["error"], tt.wantError) {
				t.Fatalf("error = %q, want %q", body["error"], tt.wantError)
			}
		})
	}
}

func TestAPIBucketObjectUpload_AppearsInObjectList(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "upload-list-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	srv.WithObjectUploader(&cacheBackedObjectUploader{t: t, cache: srv.cache, repos: repos})

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/buckets/upload-list-bucket/objects/upload?key="+url.QueryEscape("folder/new.txt"), strings.NewReader("visible upload"))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "text/plain")
	setBucketWriteHeaders(req)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST object upload: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("upload status = %d, want %d, body=%s", resp.StatusCode, http.StatusOK, readBody(t, resp.Body))
	}

	resp, err = http.Get(ts.URL + "/api/v1/buckets/upload-list-bucket/objects?prefix=" + url.QueryEscape("folder/") + "&delimiter=%2F&limit=50")
	if err != nil {
		t.Fatalf("GET object list: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list status = %d, want %d, body=%s", resp.StatusCode, http.StatusOK, readBody(t, resp.Body))
	}
	var list objectListResponse
	if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
		t.Fatalf("Decode list: %v", err)
	}
	if len(list.Objects) != 1 {
		t.Fatalf("objects = %#v, want one uploaded object", list.Objects)
	}
	got := list.Objects[0]
	if got.Key != "folder/new.txt" || got.Size != int64(len("visible upload")) || got.ContentType != "text/plain" {
		t.Fatalf("object = %#v, want uploaded object metadata", got)
	}
}

func TestAPIBucketObjectDownload_FromCache(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	counters := observability.NewTransferCounters()
	srv.WithMonitoring(nil, counters)
	info := seedCachedDownloadObject(t, srv, repos, "download-bucket", "folder/report.txt", "hello admin")

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/buckets/download-bucket/objects/download?key=" + url.QueryEscape("folder/report.txt"))
	if err != nil {
		t.Fatalf("GET object download: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", resp.StatusCode, http.StatusOK, readBody(t, resp.Body))
	}
	body := readBody(t, resp.Body)
	if body != "hello admin" {
		t.Fatalf("body = %q, want %q", body, "hello admin")
	}
	if got := counters.Totals(); got.Client.DownloadBytes != uint64(len(body)) || got.Client.UploadBytes != 0 || got.Storage.DownloadBytes != 0 {
		t.Fatalf("cached admin download counters = %+v", got)
	}
	if got := resp.Header.Get("Content-Type"); got != "text/plain" {
		t.Fatalf("Content-Type = %q, want text/plain", got)
	}
	if got := resp.Header.Get("Content-Length"); got != "11" {
		t.Fatalf("Content-Length = %q, want 11", got)
	}
	if got := resp.Header.Get("ETag"); got != `"`+info.ETag+`"` {
		t.Fatalf("ETag = %q, want quoted object etag", got)
	}
	if got := resp.Header.Get("Content-Disposition"); !strings.Contains(got, "attachment") || !strings.Contains(got, "report.txt") {
		t.Fatalf("Content-Disposition = %q, want attachment filename", got)
	}
}

func TestAPIBucketObjectDownload_WithVersionID(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "download-version-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}

	oldVersionID := model.NewVersionID()
	oldSum := sha256.Sum256([]byte("old admin"))
	oldContent, err := repos.Contents.EnsureContent(ctx, repository.EnsureContentInput{
		BucketID:        bucket.ID,
		ContentSize:     int64(len("old admin")),
		Checksum:        hex.EncodeToString(oldSum[:]),
		RequestedCopies: 1,
	})
	if err != nil {
		t.Fatalf("EnsureContent old: %v", err)
	}
	oldInfo, err := srv.cache.Put(ctx, bucket.Name, model.ContentCacheKey(oldContent.ID), strings.NewReader("old admin"), int64(len("old admin")))
	if err != nil {
		t.Fatalf("cache.Put old: %v", err)
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, &model.ObjectVersion{
		VersionID:   oldVersionID,
		BucketID:    bucket.ID,
		Key:         "folder/report.txt",
		ContentID:   &oldContent.ID,
		Size:        oldInfo.Size,
		ETag:        oldInfo.ETag,
		ContentType: "text/plain",
	}); err != nil {
		t.Fatalf("create old version: %v", err)
	}
	newVersionID := model.NewVersionID()
	newSum := sha256.Sum256([]byte("new admin"))
	newContent, err := repos.Contents.EnsureContent(ctx, repository.EnsureContentInput{
		BucketID:        bucket.ID,
		ContentSize:     int64(len("new admin")),
		Checksum:        hex.EncodeToString(newSum[:]),
		RequestedCopies: 1,
	})
	if err != nil {
		t.Fatalf("EnsureContent new: %v", err)
	}
	newInfo, err := srv.cache.Put(ctx, bucket.Name, model.ContentCacheKey(newContent.ID), strings.NewReader("new admin"), int64(len("new admin")))
	if err != nil {
		t.Fatalf("cache.Put new: %v", err)
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, &model.ObjectVersion{
		VersionID:   newVersionID,
		BucketID:    bucket.ID,
		Key:         "folder/report.txt",
		ContentID:   &newContent.ID,
		Size:        newInfo.Size,
		ETag:        newInfo.ETag,
		ContentType: "text/plain",
	}); err != nil {
		t.Fatalf("create new version: %v", err)
	}

	ts := httptest.NewServer(newBucketAPIMux(srv))
	defer ts.Close()

	target := ts.URL + "/api/v1/buckets/download-version-bucket/objects/download?key=" + url.QueryEscape("folder/report.txt") + "&version_id=" + url.QueryEscape(oldVersionID)
	resp, err := http.Get(target)
	if err != nil {
		t.Fatalf("GET object download version: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", resp.StatusCode, http.StatusOK, readBody(t, resp.Body))
	}
	if body := readBody(t, resp.Body); body != "old admin" {
		t.Fatalf("body = %q, want old admin", body)
	}
}

func TestAPIBucketObjectDownload_DeleteMarkerVersionIsMethodNotAllowed(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "download-marker-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	marker, err := repos.Objects.CreateDeleteMarkerAndSetCurrent(ctx, bucket.ID, "folder/report.txt", "01J0000000000000000000DL01")
	if err != nil {
		t.Fatalf("CreateDeleteMarkerAndSetCurrent: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/buckets/download-marker-bucket/objects/download?key="+url.QueryEscape("folder/report.txt")+"&version_id="+url.QueryEscape(marker.VersionID), nil)
	req.SetPathValue("name", bucket.Name)
	rr := httptest.NewRecorder()

	srv.handleAPIDownloadObject(rr, req)

	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusMethodNotAllowed, rr.Body.String())
	}
}

func TestAPIBucketObjectDownload_ClearsWriteDeadline(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()
	bucket := &model.Bucket{Name: "deadline-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}
	seedAdminObjectVersion(t, srv.db, repos, bucket, "folder/report.txt", 11, "etag", "checksum", "text/plain", model.ObjectStateCached)
	var rr *writeDeadlineRecorder
	mockCache := &testutil.MockCache{
		GetFunc: func(_ context.Context, _, _ string) (io.ReadCloser, *cache.ObjectInfo, error) {
			if rr == nil || len(rr.deadlines) != 1 || !rr.deadlines[0].IsZero() {
				t.Fatalf("write deadline was not cleared before object read: %#v", rr)
			}
			return io.NopCloser(strings.NewReader("hello admin")), &cache.ObjectInfo{
				Path: "/cache/report.txt", Size: 11, ETag: "etag", Checksum: "checksum",
			}, nil
		},
	}
	srv.cache = mockCache
	srv.objectReader = objectreader.New(
		repos,
		mockCache,
		nil,
		srv.cacheGate,
		srv.cacheAccessTracker,
		"",
		nil,
		testLogger(),
	)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/buckets/deadline-bucket/objects/download?key="+url.QueryEscape("folder/report.txt"), nil)
	req.SetPathValue("name", "deadline-bucket")
	rr = &writeDeadlineRecorder{ResponseRecorder: httptest.NewRecorder()}

	srv.handleAPIDownloadObject(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusOK, rr.Body.String())
	}
	if len(rr.deadlines) != 1 {
		t.Fatalf("write deadline calls = %d, want 1", len(rr.deadlines))
	}
	if !rr.deadlines[0].IsZero() {
		t.Fatalf("write deadline = %v, want zero deadline", rr.deadlines[0])
	}
}

// unverifiedPieceBody delivers every byte without an error and reports the
// piece verification failure only on the Read after them, as the SDK does.
type unverifiedPieceBody struct {
	io.Reader
	verdict error
}

func (b *unverifiedPieceBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	if errors.Is(err, io.EOF) {
		return n, b.verdict
	}
	return n, err
}

func (*unverifiedPieceBody) Close() error { return nil }

func TestAPIBucketObjectDownload_FailsWhenRemotePieceDoesNotVerify(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	bucket := &model.Bucket{Name: "verify-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	// Larger than the response buffer, so the client has the status and most
	// of the body before verification fails.
	const size = 128 << 10
	_, versionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "report.bin", size, "etag", "checksum", "application/octet-stream", model.ObjectStateCached)
	hash, err := mh.Sum([]byte("piece"), mh.SHA2_256, -1)
	if err != nil {
		t.Fatal(err)
	}
	acceptAdminVersionUpload(t, srv.db, repos, versionID, cid.NewCidV1(cid.Raw, hash).String(), "https://provider.example/piece")
	mockCache := &testutil.MockCache{
		GetFunc: func(context.Context, string, string) (io.ReadCloser, *cache.ObjectInfo, error) {
			return nil, nil, os.ErrNotExist
		},
	}
	storageClient := &testutil.MockStorageClient{
		DownloadFunc: func(context.Context, cid.Cid, *storage.DownloadOptions) (io.ReadCloser, error) {
			return &unverifiedPieceBody{Reader: bytes.NewReader(make([]byte, size)), verdict: errors.New("piece CID mismatch")}, nil
		},
	}
	srv.objectReader = objectreader.New(repos, mockCache, storageClient, srv.cacheGate, srv.cacheAccessTracker, "", nil, testLogger())
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/buckets/{name}/objects/download", srv.handleAPIDownloadObject)
	server := httptest.NewServer(mux)
	defer server.Close()

	resp, err := http.Get(server.URL + "/api/v1/buckets/verify-bucket/objects/download?key=report.bin")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	got, readErr := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || readErr == nil || len(got) >= size {
		t.Fatalf("download = %d, %d/%d bytes, %v; want the transfer to fail before the last bytes", resp.StatusCode, len(got), size, readErr)
	}
}

func TestAPIBucketObjectDownload_PreservesRedactedFailure(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	bucket := &model.Bucket{Name: "failed-download-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	seedAdminObjectVersion(t, srv.db, repos, bucket, "report.txt", 11, "etag", "checksum", "text/plain", model.ObjectStateCached)
	mockCache := &testutil.MockCache{
		GetFunc: func(context.Context, string, string) (io.ReadCloser, *cache.ObjectInfo, error) {
			return nil, nil, errors.New("GET https://user:password@provider.example/piece/17?token=secret#private: HTTP 503 eid=download-17 storage unavailable")
		},
	}
	srv.objectReader = objectreader.New(repos, mockCache, nil, srv.cacheGate, srv.cacheAccessTracker, "", nil, testLogger())
	req := httptest.NewRequest(http.MethodGet, "/api/v1/buckets/failed-download-bucket/objects/download?key=report.txt", nil)
	req.SetPathValue("name", bucket.Name)
	rr := httptest.NewRecorder()
	srv.handleAPIDownloadObject(rr, req)
	var body map[string]string
	decodeJSON(t, rr, &body)
	if rr.Code != http.StatusInternalServerError || !strings.Contains(body["error"], "Could not download object") || !strings.Contains(body["error"], "https://provider.example/piece/17") || !strings.Contains(body["error"], "HTTP 503 eid=download-17 storage unavailable") {
		t.Fatalf("download failure = %d %s", rr.Code, rr.Body.String())
	}
	for _, secret := range []string{"password", "token=secret", "#private"} {
		if strings.Contains(body["error"], secret) {
			t.Fatalf("download failure exposes %q: %s", secret, rr.Body.String())
		}
	}
}

func TestAPIBucketObjectDownload_Unavailable(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	bucket := testutil.SeedBucket(t, srv.db, "unavailable-download")
	_, versionID := seedAdminObjectVersion(t, srv.db, repos, bucket, "lost", 4, "etag", "", "text/plain", model.ObjectStateCached)
	for _, query := range []string{"", "&version_id=" + versionID} {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/buckets/unavailable-download/objects/download?key=lost"+query, nil)
		req.SetPathValue("name", bucket.Name)
		rr := httptest.NewRecorder()
		srv.handleAPIDownloadObject(rr, req)
		var body map[string]string
		decodeJSON(t, rr, &body)
		if rr.Code != http.StatusInternalServerError || body["error"] != "Object data is unavailable." {
			t.Fatalf("unavailable download = %d %v", rr.Code, body)
		}
	}
}

func TestAPIBucketObjectDownload_NotFound(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "download-missing-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/buckets/download-missing-bucket/objects/download?key=missing.txt", nil)
	req.SetPathValue("name", bucket.Name)
	rr := httptest.NewRecorder()

	srv.handleAPIDownloadObject(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusNotFound, rr.Body.String())
	}
}

func TestAPIBucketObjectDownload_RejectsInvalidRequest(t *testing.T) {
	srv, _ := newBucketAPITestServer(t)

	for _, tc := range []struct {
		name       string
		bucketName string
		target     string
	}{
		{name: "invalid bucket", bucketName: "BadBucket", target: "/api/v1/buckets/BadBucket/objects/download?key=file.txt"},
		{name: "missing key", bucketName: "valid-bucket", target: "/api/v1/buckets/valid-bucket/objects/download"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.target, nil)
			req.SetPathValue("name", tc.bucketName)
			rr := httptest.NewRecorder()

			srv.handleAPIDownloadObject(rr, req)

			if rr.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusBadRequest, rr.Body.String())
			}
		})
	}
}

func readBody(t *testing.T, r io.Reader) string {
	t.Helper()
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	return string(data)
}

func TestAPIBucket_DeleteReturnsNotImplemented(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "delete-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}

	req := httptest.NewRequest(http.MethodDelete, "/api/v1/buckets/delete-bucket", nil)
	req.SetPathValue("name", bucket.Name)
	rr := httptest.NewRecorder()

	srv.handleAPIDeleteBucket(rr, req)

	if rr.Code != http.StatusNotImplemented {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusNotImplemented, rr.Body.String())
	}

	var body map[string]string
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if body["error"] == "" {
		t.Fatal("expected error message in response")
	}

	// Bucket should remain unchanged.
	updated, err := repos.Buckets.GetByName(ctx, bucket.Name)
	if err != nil {
		t.Fatalf("GetByName: %v", err)
	}
	if updated == nil {
		t.Fatal("expected bucket to still exist")
	}
	if updated.Status != model.BucketStatusActive {
		t.Fatalf("bucket status = %s, want %s", updated.Status, model.BucketStatusActive)
	}
}

func TestAPIBucket_DeleteRecursiveReturnsNotImplemented(t *testing.T) {
	srv, repos := newBucketAPITestServer(t)
	ctx := context.Background()

	bucket := &model.Bucket{Name: "recursive-delete-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Buckets.Create: %v", err)
	}

	seedAdminObjectVersion(t, srv.db, repos, bucket, "file.txt", 5, "etag-file", "checksum-file", "text/plain", model.ObjectStateStored)

	req := httptest.NewRequest(http.MethodDelete, "/api/v1/buckets/recursive-delete-bucket?recursive=true", nil)
	req.SetPathValue("name", bucket.Name)
	rr := httptest.NewRecorder()

	srv.handleAPIDeleteBucket(rr, req)

	if rr.Code != http.StatusNotImplemented {
		t.Fatalf("status = %d, want %d, body=%s", rr.Code, http.StatusNotImplemented, rr.Body.String())
	}

	// Bucket and objects should remain unchanged.
	updated, err := repos.Buckets.GetByName(ctx, bucket.Name)
	if err != nil {
		t.Fatalf("GetByName: %v", err)
	}
	if updated == nil {
		t.Fatal("expected bucket to still exist")
	}
	if updated.Status != model.BucketStatusActive {
		t.Fatalf("bucket status = %s, want %s", updated.Status, model.BucketStatusActive)
	}

	objects, err := repos.Objects.ListCurrentVersionsByBucket(ctx, bucket.ID, "", "", 0)
	if err != nil {
		t.Fatalf("Objects.ListCurrentVersionsByBucket: %v", err)
	}
	if len(objects) != 1 {
		t.Fatalf("visible objects len = %d, want 1", len(objects))
	}
}

func assertActiveBucketReplicaSlots(t *testing.T, ctx context.Context, repos *repository.Repositories, bucketID int64, want int) {
	t.Helper()
	slots, err := repos.Buckets.ActiveReplicaSlots(ctx, bucketID)
	if err != nil {
		t.Fatalf("ActiveReplicaSlots: %v", err)
	}
	if len(slots) != want {
		t.Fatalf("active replica slots = %v, want %d", slots, want)
	}
}
