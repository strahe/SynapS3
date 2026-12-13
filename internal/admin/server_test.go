package admin

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"
	"github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/cacheaccess"
	"github.com/strahe/synaps3/internal/config"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/observability"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/testutil"
	"github.com/strahe/synaps3/internal/testwait"
	"github.com/uptrace/bun"
)

// stubCache implements the subset of cache.Cache needed for health checks.
type stubCache struct {
	cache.Cache
	rootDir  string
	usedByte int64
}

func (s *stubCache) RootDir() string  { return s.rootDir }
func (s *stubCache) UsedBytes() int64 { return s.usedByte }

// stubWorkerHealth implements WorkerHealthChecker for tests.
type stubWorkerHealth struct {
	health map[string]bool
}

func (s *stubWorkerHealth) WorkerHealth() map[string]bool { return s.health }

func newTestServer(
	addr string,
	db *bun.DB,
	c cache.Cache,
	cacheMaxBytes int64,
	repos *repository.Repositories,
	health WorkerHealthChecker,
	wallet synapse.WalletQuerier,
	filecoinDefaultCopies int,
	logger *slog.Logger,
) *Server {
	cacheGate := cacheaccess.NewGate()
	accessTracker := cacheaccess.NewTracker(cacheaccess.DefaultPersistenceInterval, repos.Objects)
	return New(
		addr,
		db,
		c,
		cacheGate,
		accessTracker,
		cacheMaxBytes,
		repos,
		health,
		wallet,
		filecoinDefaultCopies,
		logger,
	)
}

func TestHealthz_Healthy(t *testing.T) {
	db := testutil.NewTestDB(t)
	cacheDir := t.TempDir()
	sc := &stubCache{rootDir: cacheDir, usedByte: 42}

	srv := newTestServer(":0", db, sc, 107374182400, repository.NewRepositories(db), nil, nil, config.DefaultFilecoinCopies, testLogger())
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", srv.handleHealthz)

	ts := httptest.NewServer(mux)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	var hr healthResponse
	if err := json.NewDecoder(resp.Body).Decode(&hr); err != nil {
		t.Fatal(err)
	}
	if hr.Status != "ok" {
		t.Fatalf("expected status ok, got %q", hr.Status)
	}
	if len(hr.Errors) != 0 {
		t.Fatalf("expected no errors, got %v", hr.Errors)
	}
}

func TestHealthz_DBDown(t *testing.T) {
	db := testutil.NewTestDB(t)
	_ = db.Close() // force ping to fail

	cacheDir := t.TempDir()
	sc := &stubCache{rootDir: cacheDir}

	srv := newTestServer(":0", db, sc, 107374182400, repository.NewRepositories(db), nil, nil, config.DefaultFilecoinCopies, testLogger())
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", srv.handleHealthz)

	ts := httptest.NewServer(mux)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", resp.StatusCode)
	}

	var hr healthResponse
	if err := json.NewDecoder(resp.Body).Decode(&hr); err != nil {
		t.Fatal(err)
	}
	if hr.Status != "unhealthy" {
		t.Fatalf("expected status unhealthy, got %q", hr.Status)
	}
	if len(hr.Errors) == 0 {
		t.Fatal("expected errors, got none")
	}
}

func TestMetrics_Endpoint(t *testing.T) {
	db := testutil.NewTestDB(t)
	cacheDir := t.TempDir()
	sc := &stubCache{rootDir: cacheDir}

	srv := newTestServer(":0", db, sc, 107374182400, repository.NewRepositories(db), nil, nil, config.DefaultFilecoinCopies, testLogger())

	// Increment metrics so we can verify their presence.
	counters := observability.NewTransferCounters()
	if _, err := io.Copy(io.Discard, counters.WrapReader(observability.ClientUpload, strings.NewReader("payload"))); err != nil {
		t.Fatal(err)
	}
	srv.WithMonitoring(nil, counters)
	ObjectOperationsTotal.WithLabelValues("put", "success").Inc()
	TaskQueueDepth.WithLabelValues("upload_plan", "pending").Set(1)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", srv.handleHealthz)
	mux.Handle("GET /metrics", srv.metricsHandler())

	ts := httptest.NewServer(mux)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}

	text := string(body)
	for _, prefix := range []string{
		"synaps3_backend_object_operations_total",
		"synaps3_cache_used_bytes",
		"synaps3_cache_hits_total",
		"synaps3_cache_misses_total",
		"synaps3_task_queue_depth",
		"synaps3_transfer_bytes_total",
	} {
		if !strings.Contains(text, prefix) {
			t.Errorf("metrics output missing %q", prefix)
		}
	}
	if !strings.Contains(text, `synaps3_transfer_bytes_total{direction="upload",scope="client"} 7`) {
		t.Errorf("metrics output missing client upload bytes")
	}

	// Verify Content-Type is Prometheus text format.
	ct := resp.Header.Get("Content-Type")
	if !strings.Contains(ct, "text/plain") && !strings.Contains(ct, "text/openmetrics") {
		t.Errorf("unexpected content-type: %s", ct)
	}
}

func TestHealthz_CacheDirMissing(t *testing.T) {
	db := testutil.NewTestDB(t)
	sc := &stubCache{rootDir: "/nonexistent/path/that/does/not/exist"}

	srv := newTestServer(":0", db, sc, 107374182400, repository.NewRepositories(db), nil, nil, config.DefaultFilecoinCopies, testLogger())
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", srv.handleHealthz)

	ts := httptest.NewServer(mux)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", resp.StatusCode)
	}

	var hr healthResponse
	if err := json.NewDecoder(resp.Body).Decode(&hr); err != nil {
		t.Fatal(err)
	}
	if hr.Status != "unhealthy" {
		t.Fatalf("expected unhealthy, got %q", hr.Status)
	}
	found := false
	for _, e := range hr.Errors {
		if strings.Contains(e, "cache") {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected cache error in errors, got %v", hr.Errors)
	}
}

func TestHealthz_WorkerUnhealthy(t *testing.T) {
	db := testutil.NewTestDB(t)
	cacheDir := t.TempDir()
	sc := &stubCache{rootDir: cacheDir}
	wh := &stubWorkerHealth{health: map[string]bool{
		"uploader": true,
		"onchain":  false,
	}}

	srv := newTestServer(":0", db, sc, 107374182400, repository.NewRepositories(db), wh, nil, config.DefaultFilecoinCopies, testLogger())
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", srv.handleHealthz)

	ts := httptest.NewServer(mux)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", resp.StatusCode)
	}

	var hr healthResponse
	if err := json.NewDecoder(resp.Body).Decode(&hr); err != nil {
		t.Fatal(err)
	}
	if hr.Status != "unhealthy" {
		t.Fatalf("expected unhealthy, got %q", hr.Status)
	}
	found := false
	for _, e := range hr.Errors {
		if strings.Contains(e, "worker/onchain") {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected worker/onchain error in errors, got %v", hr.Errors)
	}
}

func TestHealthz_WorkerHealthy(t *testing.T) {
	db := testutil.NewTestDB(t)
	cacheDir := t.TempDir()
	sc := &stubCache{rootDir: cacheDir}
	wh := &stubWorkerHealth{health: map[string]bool{
		"uploader": true,
		"onchain":  true,
		"evictor":  true,
		"proofset": true,
	}}

	srv := newTestServer(":0", db, sc, 107374182400, repository.NewRepositories(db), wh, nil, config.DefaultFilecoinCopies, testLogger())
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", srv.handleHealthz)

	ts := httptest.NewServer(mux)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}

	var hr healthResponse
	if err := json.NewDecoder(resp.Body).Decode(&hr); err != nil {
		t.Fatal(err)
	}
	if hr.Status != "ok" {
		t.Fatalf("expected status ok, got %q", hr.Status)
	}
}

type failingAccessStore struct{}

func (failingAccessStore) RecordContentCacheAccess(context.Context, int64, time.Time) error {
	return errors.New("database unavailable")
}

func (failingAccessStore) RecordContentCacheCommit(context.Context, int64, time.Time) error {
	return errors.New("database unavailable")
}

func TestHealthzWarnsWhileLRUEvictionIsPaused(t *testing.T) {
	db := testutil.NewTestDB(t)
	tracker := cacheaccess.NewTracker(cacheaccess.DefaultPersistenceInterval, failingAccessStore{})
	const recordLimit = 1 << 16
	for contentID := int64(1); tracker.SafeForLRU(); contentID++ {
		if contentID > recordLimit {
			t.Fatalf("tracker still safe for LRU after %d failed accesses", recordLimit)
		}
		_ = tracker.RecordAccess(t.Context(), contentID, nil)
	}
	t.Cleanup(func() { CacheLRUEvictionPaused.Set(0) })
	srv := New(":0", db, &stubCache{rootDir: t.TempDir()}, cacheaccess.NewGate(), tracker, 1<<30,
		repository.NewRepositories(db), nil, nil, config.DefaultFilecoinCopies, testLogger())

	srv.WithEvictionPolicy(cache.EvictionPolicyLRU)
	runway := synapse.ReadinessStatusWarning
	srv.paymentRunway.Store(&runway)
	code, health := walletTestHealth(t, srv)
	wantWarnings := []string{"funds: payment runway is under 30 days", "cache: LRU eviction is paused"}
	if code != http.StatusOK || health.Status != "warning" || !slices.Equal(health.Warnings, wantWarnings) {
		t.Fatalf("health while LRU eviction is paused = %d %#v, want 200 warning with %q", code, health, wantWarnings)
	}
	srv.refreshCacheMetrics()
	if got := walletTestGauge(t, CacheLRUEvictionPaused); got != 1 {
		t.Fatalf("LRU eviction paused gauge = %v, want 1", got)
	}

	srv.paymentRunway.Store(nil)
	srv.WithEvictionPolicy(cache.EvictionPolicyAfterUpload)
	code, health = walletTestHealth(t, srv)
	if code != http.StatusOK || health.Status != "ok" || len(health.Warnings) != 0 {
		t.Fatalf("health under the after_upload policy = %d %#v, want 200 ok", code, health)
	}
	srv.refreshCacheMetrics()
	if got := walletTestGauge(t, CacheLRUEvictionPaused); got != 0 {
		t.Fatalf("LRU eviction paused gauge under the after_upload policy = %v, want 0", got)
	}
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func collectedSeries(collector prometheus.Collector) int {
	metrics := make(chan prometheus.Metric)
	go func() {
		collector.Collect(metrics)
		close(metrics)
	}()
	count := 0
	for range metrics {
		count++
	}
	return count
}

// databaseMetricSeriesAtStart is how many series the collection gauges report
// before anything sets them.
var databaseMetricSeriesAtStart = map[string]int{
	"collection success": collectedSeries(DatabaseMetricsCollectionSuccess),
	"last success":       collectedSeries(DatabaseMetricsLastSuccess),
}

func TestDatabaseMetricsReportEveryCollectionBeforeTheFirstSample(t *testing.T) {
	for name, series := range databaseMetricSeriesAtStart {
		if series != 2 {
			t.Errorf("%s gauge reports %d series before the first collection, want one each for tasks and objects", name, series)
		}
	}
}

func TestRefreshMetrics(t *testing.T) {
	db := testutil.NewTestDB(t)
	cacheDir := t.TempDir()
	sc := &stubCache{rootDir: cacheDir}

	repos := repository.NewRepositories(db)
	srv := newTestServer(":0", db, sc, 107374182400, repos, nil, nil, config.DefaultFilecoinCopies, testLogger())

	ctx := context.Background()

	// Seed one pending storage operation.
	taskService := newAdminTestTaskService(t, repos)
	overviewSeedTask(t, taskService, repos, model.TaskTypeStorageStore, "test-refresh-task", model.TaskStatusPending)

	// Seed an object.
	bucket := &model.Bucket{Name: "metrics-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if _, err := db.NewInsert().Model(bucket).Exec(ctx); err != nil {
		t.Fatalf("seeding bucket: %v", err)
	}
	testutil.OpenBucketReplicaSlots(t, db, bucket.ID, bucket.DefaultCopies)
	versionID := model.NewVersionID()
	content, err := repos.Contents.EnsureContent(ctx, repository.EnsureContentInput{
		BucketID:        bucket.ID,
		ContentSize:     1,
		Checksum:        testutil.StorageChecksum("c"),
		RequestedCopies: 1,
	})
	if err != nil {
		t.Fatalf("seeding content: %v", err)
	}
	version := &model.ObjectVersion{
		VersionID:   versionID,
		BucketID:    bucket.ID,
		Key:         "metrics.txt",
		ContentID:   &content.ID,
		Size:        1,
		ETag:        "e",
		ContentType: "text/plain",
	}
	if _, err := repos.Objects.CreateVersionAndSetCurrent(ctx, version); err != nil {
		t.Fatalf("seeding object: %v", err)
	}

	// Call refreshMetrics and verify gauges via /metrics endpoint.
	srv.refreshMetrics(ctx)

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	ts := httptest.NewServer(mux)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}

	text := string(body)
	for _, metric := range []string{
		"synaps3_task_queue_depth",
		"synaps3_object_state_distribution",
		"synaps3_database_metrics_collection_success",
		"synaps3_database_metrics_last_success_timestamp_seconds",
	} {
		if !strings.Contains(text, metric) {
			t.Errorf("metrics output missing %q", metric)
		}
	}
	metricValue := func(g prometheus.Gauge) float64 {
		t.Helper()
		var metric dto.Metric
		if err := g.Write(&metric); err != nil {
			t.Fatal(err)
		}
		return metric.GetGauge().GetValue()
	}
	success := func(collection string) float64 {
		t.Helper()
		return metricValue(DatabaseMetricsCollectionSuccess.WithLabelValues(collection))
	}
	lastSuccess := func(collection string) float64 {
		t.Helper()
		return metricValue(DatabaseMetricsLastSuccess.WithLabelValues(collection))
	}
	tasksLastSuccess, objectsLastSuccess := lastSuccess(metricsCollectionTasks), lastSuccess(metricsCollectionObjects)
	if tasksLastSuccess <= 0 || objectsLastSuccess <= 0 || success(metricsCollectionTasks) != 1 || success(metricsCollectionObjects) != 1 {
		t.Fatal("successful sample has no freshness evidence")
	}

	db.SetMaxOpenConns(1)
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	blockedCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	srv.refreshMetrics(blockedCtx)
	cancel()
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if success(metricsCollectionTasks) != 0 || lastSuccess(metricsCollectionTasks) != tasksLastSuccess ||
		success(metricsCollectionObjects) != 0 || lastSuccess(metricsCollectionObjects) != objectsLastSuccess {
		t.Fatal("failed sample replaced freshness evidence")
	}
	objectGauge := ObjectStateDistribution.WithLabelValues(string(model.ObjectStateCached))
	if count := metricValue(objectGauge); count != 1 {
		t.Fatalf("failed sample changed object count to %v", count)
	}
	// The abandoned object load finishes once it gets the connection.
	if _, err := srv.objects.Refresh(ctx); err != nil {
		t.Fatal(err)
	}

	taskGauge := TaskQueueDepth.WithLabelValues(string(model.TaskTypeStorageStore), string(model.TaskStatusPending))
	previousTaskCount := metricValue(taskGauge)
	overviewSeedTask(t, taskService, repos, model.TaskTypeStorageStore, "second-refresh-task", model.TaskStatusPending)
	if _, err := db.ExecContext(ctx, "ALTER TABLE storage_copies RENAME TO metrics_unavailable_copies"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := db.ExecContext(context.Background(), "ALTER TABLE IF EXISTS metrics_unavailable_copies RENAME TO storage_copies"); err != nil {
			t.Errorf("restore object metrics table: %v", err)
		}
	})
	srv.refreshMetrics(ctx)
	if metricValue(taskGauge) != previousTaskCount+1 || success(metricsCollectionTasks) != 1 {
		t.Fatal("failed object query held back the task metrics")
	}
	if metricValue(objectGauge) != 1 || success(metricsCollectionObjects) != 0 || lastSuccess(metricsCollectionObjects) != objectsLastSuccess {
		t.Fatal("failed object query replaced the object metrics")
	}
	if _, err := db.ExecContext(ctx, "ALTER TABLE metrics_unavailable_copies RENAME TO storage_copies"); err != nil {
		t.Fatal(err)
	}
	srv.refreshMetrics(ctx)
	if success(metricsCollectionObjects) != 1 {
		t.Fatal("object metrics did not recover after the failed object query")
	}
	stopped, stop := context.WithCancel(ctx)
	stop()
	finished := make(chan struct{})
	go func() { srv.RunMetrics(stopped); close(finished) }()
	select {
	case <-finished:
	case <-time.After(testwait.Timeout):
		t.Fatal("metrics sampling did not stop")
	}
}

func TestWithSecurityHeaders(t *testing.T) {
	handler := withSecurityHeaders(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	res := rec.Result()
	defer func() { _ = res.Body.Close() }()

	if got := res.Header.Get("X-Content-Type-Options"); got != "nosniff" {
		t.Errorf("X-Content-Type-Options = %q, want nosniff", got)
	}
	if got := res.Header.Get("X-Frame-Options"); got != "DENY" {
		t.Errorf("X-Frame-Options = %q, want DENY", got)
	}
	if got := res.Header.Get("Referrer-Policy"); got != "strict-origin-when-cross-origin" {
		t.Errorf("Referrer-Policy = %q, want strict-origin-when-cross-origin", got)
	}
	if got := res.Header.Get("Content-Security-Policy"); !strings.Contains(got, "default-src 'self'") || !strings.Contains(got, "connect-src 'self'") {
		t.Errorf("Content-Security-Policy = %q, want self-only baseline", got)
	}
	if got := res.Header.Get("Cache-Control"); got != "" {
		t.Errorf("Cache-Control = %q, want empty for dashboard assets", got)
	}
}

func TestWithSecurityHeadersSensitivePaths(t *testing.T) {
	handler := withSecurityHeaders(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	for _, path := range []string{
		"/api/",
		"//api/",
		"/api/v1/auth/session",
		"//api/v1/auth/session",
		"/admin/",
		"//admin/",
		"/metrics",
		"//metrics",
		"/healthz",
		"//healthz",
	} {
		t.Run(path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			res := rec.Result()
			defer func() { _ = res.Body.Close() }()

			if got := res.Header.Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control = %q, want no-store", got)
			}
		})
	}
}
