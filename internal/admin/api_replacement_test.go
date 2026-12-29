package admin

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/observability"
	"github.com/strahe/synaps3/internal/providerbenchmark"
	"github.com/strahe/synaps3/internal/providerselect"
	"github.com/strahe/synaps3/internal/storagereplacement"
	"github.com/strahe/synaps3/internal/testutil"
	idtypes "github.com/strahe/synaps3/internal/types"
	taskengine "github.com/strahe/synaps3/internal/worker"
)

type stubProviderSelector struct {
	mu            sync.Mutex
	providers     []string
	err           error
	calls         int
	observability *observability.Service
}

func onChainIDValue(value string) idtypes.OnChainID {
	id, err := idtypes.ParseOnChainID("test id", value)
	if err != nil {
		panic(err)
	}
	return id
}

func (s *stubProviderSelector) ListReplacementProviderObservations(ctx context.Context, requested *idtypes.OnChainID) ([]observability.ProviderObservation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.err != nil {
		return nil, s.err
	}
	if s.observability == nil {
		return nil, nil
	}
	page, err := s.observability.ListProviderObservations(ctx, observability.ListOptions{Limit: 200, ProviderID: requested})
	if err != nil {
		return nil, err
	}
	allowed := make(map[string]bool, len(s.providers))
	for _, id := range s.providers {
		allowed[id] = true
	}
	items := make([]observability.ProviderObservation, 0, len(page.Items))
	for _, item := range page.Items {
		if allowed[item.Facts.ProviderID.String()] {
			items = append(items, item)
		}
	}
	return items, nil
}

func TestConcurrentReplacementsCannotDependOnUnfinishedTrustedProviders(t *testing.T) {
	fixture := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"202", "404"}})
	ctx := t.Context()
	copies := 2
	if _, err := fixture.srv.repos.Buckets.UpdateCopyPolicy(ctx, repository.UpdateBucketCopyPolicyInput{Name: fixture.bucket.Name, SetDefaultCopies: true, DefaultCopies: &copies}); err != nil {
		t.Fatal(err)
	}
	second, err := fixture.srv.repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{BucketID: fixture.bucket.ID, ProviderID: onChainIDValue("303"), CopyIndex: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := fixture.srv.repos.Contents.MarkDataSetReady(ctx, repository.MarkDataSetReadyInput{ID: second.ID, DataSetID: onChainIDValue("3003")}); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.srv.repos.Observability.RecordApprovedProviders(ctx, time.Now().UTC(), []idtypes.OnChainID{onChainIDValue("101"), onChainIDValue("303")}); err != nil {
		t.Fatal(err)
	}
	other := *fixture
	other.source = second
	responses := make([]*httptest.ResponseRecorder, 2)
	fixtures := []*replacementAPIFixture{fixture, &other}
	bodies := []string{`{"mode":"manual","provider_id":"202","client_request_id":"concurrent-first"}`, `{"mode":"manual","provider_id":"404","client_request_id":"concurrent-second"}`}
	var wg sync.WaitGroup
	for i := range fixtures {
		wg.Go(func() { responses[i] = fixtures[i].startRaw(t, bodies[i]) })
	}
	wg.Wait()
	winner, loser := 0, 1
	if responses[1].Code == http.StatusCreated {
		winner, loser = 1, 0
	}
	if responses[winner].Code != http.StatusCreated || responses[loser].Code != http.StatusConflict {
		t.Fatalf("concurrent responses = %d %s / %d %s", responses[0].Code, responses[0].Body.String(), responses[1].Code, responses[1].Body.String())
	}
	row := decodeReplacement(t, responses[winner])
	if err := fixture.srv.repos.Replacements.MarkFailed(ctx, row.ID, nil, "temporary provider failure"); err != nil {
		t.Fatal(err)
	}
	failedRetry := fixtures[loser].startRaw(t, strings.ReplaceAll(bodies[loser], "concurrent-", "after-failure-"))
	if failedRetry.Code != http.StatusConflict || decodeAPIError(t, failedRetry)["code"] != "required_provider_unavailable" {
		t.Fatalf("failed reservation was relied upon: %d %s", failedRetry.Code, failedRetry.Body.String())
	}
	fixture.srv.WithProviderTier(providerselect.TierEndorsed)
	replay := fixtures[winner].startRaw(t, bodies[winner])
	if replay.Code != http.StatusOK || decodeReplacement(t, replay).Target.ID != row.Target.ID {
		t.Fatalf("replay reselected after tier change: %d %s", replay.Code, replay.Body.String())
	}
}

type replacementAPIFixture struct {
	srv              *Server
	mux              *http.ServeMux
	bucket           *model.Bucket
	source           *model.StorageDataSet
	request          int
	priceFingerprint string
	market           *testWarmStorageMarket
}

func newReplacementAPIFixture(t *testing.T, selector providerReplacementSelector) *replacementAPIFixture {
	return newReplacementAPIFixtureWithHealth(t, selector, true)
}

func newReplacementAPIFixtureWithHealth(t *testing.T, selector providerReplacementSelector, seedHealth bool) *replacementAPIFixture {
	t.Helper()
	srv, _ := newBucketAPITestServer(t)
	srv.observability = observability.NewService(observability.ServiceOptions{
		Store: srv.repos.Observability, RefreshInterval: 5 * time.Minute,
	})
	market := &testWarmStorageMarket{price: testPriceList()}
	srv.WithWarmStorageMarket(market, 1, market.price.Token.Hex())
	price, err := srv.currentWarmStoragePrice(context.Background())
	if err != nil {
		t.Fatalf("GetPriceList: %v", err)
	}
	if selector != nil {
		srv.WithProviderReplacement(selector)
	}
	ctx := context.Background()
	if stub, ok := selector.(*stubProviderSelector); ok {
		stub.observability = srv.observability
		if seedHealth {
			active, pdp, url := true, true, "https://provider.example"
			ids := make([]idtypes.OnChainID, 0, len(stub.providers))
			for _, value := range stub.providers {
				id := onChainIDValue(value)
				ids = append(ids, id)
				if err := srv.repos.Observability.UpsertProviderObservation(ctx, time.Now().UTC(), observability.ProviderState{
					ProviderID: id, Status: observability.StatusAvailable,
					Active: &active, HasPDP: &pdp, ServiceURL: &url,
					Profile: &observability.ProviderProfile{ProviderID: id, Name: "Provider " + value, Active: true, ServiceURL: url, RegistrySnapshot: json.RawMessage(`{"version":1,"pdp_offering":null}`)},
				}); err != nil {
					t.Fatalf("Seed provider health: %v", err)
				}
				seedReplacementProviderSpeed(t, srv, value, url)
			}
			if _, err := srv.repos.Observability.RecordApprovedProviders(ctx, time.Now().UTC(), ids); err != nil {
				t.Fatalf("Seed approval: %v", err)
			}
		}
	}
	bucket := &model.Bucket{Name: "replacement-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
	if err := srv.repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatalf("Create bucket: %v", err)
	}
	binding, err := srv.repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{
		BucketID:   bucket.ID,
		ProviderID: onChainIDValue("101"),
		CopyIndex:  0,
	})
	if err != nil {
		t.Fatalf("EnsureDataSetBinding: %v", err)
	}
	if err := srv.repos.Contents.MarkDataSetReady(ctx, repository.MarkDataSetReadyInput{
		ID:        binding.ID,
		DataSetID: onChainIDValue("1001"),
	}); err != nil {
		t.Fatalf("MarkDataSetReady: %v", err)
	}
	source, err := srv.repos.Contents.GetDataSetBindingByID(ctx, binding.ID)
	if err != nil || source == nil {
		t.Fatalf("GetDataSetBindingByID: %#v err=%v", source, err)
	}
	return &replacementAPIFixture{srv: srv, mux: newBucketAPIMux(srv), bucket: bucket, source: source, priceFingerprint: price.Fingerprint, market: market}
}

func seedReplacementProviderSpeed(t *testing.T, srv *Server, providerID, serviceURL string) {
	t.Helper()
	now := time.Now().UTC()
	durationMS, bytesPerSecond := int64(1000), providerbenchmark.SampleBytes
	row := &providerbenchmark.Result{
		ProviderID: providerID, State: providerbenchmark.StateSucceeded, ServiceURLHash: providerbenchmark.URLHash(serviceURL),
		SampleBytes: providerbenchmark.SampleBytes, DurationMS: &durationMS, BytesPerSecond: &bytesPerSecond, TestedAt: &now,
		CreatedAt: now, UpdatedAt: now,
	}
	if _, err := srv.db.NewInsert().Model(row).Exec(t.Context()); err != nil {
		t.Fatalf("Seed provider upload speed: %v", err)
	}
}

func (f *replacementAPIFixture) start(t *testing.T, body string) *httptest.ResponseRecorder {
	t.Helper()
	f.request++
	if !strings.Contains(body, `"client_request_id"`) && strings.HasSuffix(body, "}") {
		body = strings.TrimSuffix(body, "}")
		if body != "{" {
			body += ","
		}
		body += `"client_request_id":"test-request-` + strconv.Itoa(f.request) + `"}`
	}
	return f.startRaw(t, body)
}

func (f *replacementAPIFixture) startRaw(t *testing.T, body string) *httptest.ResponseRecorder {
	t.Helper()
	if strings.Contains(body, `"client_request_id"`) && !strings.Contains(body, `"price_list_fingerprint"`) && strings.HasSuffix(body, "}") {
		body = strings.TrimSuffix(body, "}") + `,"price_list_fingerprint":"` + f.priceFingerprint + `"}`
	}
	path := "/api/v1/buckets/" + f.bucket.Name + "/data-sets/" +
		strconv.FormatInt(f.source.ID, 10) + "/replacement"
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	f.mux.ServeHTTP(rec, req)
	return rec
}

func decodeReplacement(t *testing.T, rec *httptest.ResponseRecorder) providerReplacementResponse {
	t.Helper()
	var body providerReplacementResponse
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatalf("decode replacement response: %v", err)
	}
	return body
}

func decodeAPIError(t *testing.T, rec *httptest.ResponseRecorder) map[string]string {
	t.Helper()
	var body map[string]string
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	return body
}

func TestReplacementManualUsesFreshTierSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name        string
		approved    map[string]bool
		approvalErr error
	}{
		{name: "approved", approved: map[string]bool{"202": true}},
		{name: "not approved", approved: map[string]bool{"202": false}},
		{name: "approval query unavailable", approvalErr: errors.New("chain unavailable")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"202"}})
			fixture.market.approved, fixture.market.approvalErr = tc.approved, tc.approvalErr
			rec := fixture.start(t, `{"mode":"manual","provider_id":"202"}`)
			if rec.Code != http.StatusCreated {
				t.Fatalf("status = %d body=%s, want 201", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestReplacementAutomaticSkipsRevokedApproval(t *testing.T) {
	fixture := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"202", "303"}})
	if _, err := fixture.srv.repos.Observability.RecordApprovedProviders(t.Context(), time.Now().UTC(), []idtypes.OnChainID{onChainIDValue("303")}); err != nil {
		t.Fatal(err)
	}
	fixture.market.approved = map[string]bool{"202": false, "303": true}
	rec := fixture.start(t, `{"mode":"automatic"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	if selected := decodeReplacement(t, rec).Target.ProviderID; selected != "303" {
		t.Fatalf("selected %s, want 303", selected)
	}
}

func TestReplacementSelectionRespectsBucketHistory(t *testing.T) {
	for _, tc := range []struct {
		name             string
		mode             string
		copyIndex        int
		otherBucket      bool
		onlyHistory      bool
		unretired        bool
		missingHistory   bool
		unhealthyHistory bool
		wantManualHint   bool
		tier             providerselect.Tier
		wantProvider     string
		wantCode         string
	}{
		{name: "automatic skips same replica history", mode: "automatic", tier: providerselect.TierApproved, wantProvider: "303"},
		{name: "automatic skips retired history on another replica slot", mode: "automatic", copyIndex: 2, tier: providerselect.TierApproved, wantProvider: "303"},
		{name: "automatic accepts another bucket provider", mode: "automatic", otherBucket: true, onlyHistory: true, tier: providerselect.TierApproved, wantProvider: "202"},
		{name: "automatic history exhausted", mode: "automatic", onlyHistory: true, tier: providerselect.TierNone, wantCode: storagereplacement.CodeNoEligibleProvider},
		{name: "automatic required tier exhausted", mode: "automatic", onlyHistory: true, wantManualHint: true, tier: providerselect.TierApproved, wantCode: "required_provider_unavailable"},
		{name: "automatic required history without observation", mode: "automatic", missingHistory: true, tier: providerselect.TierApproved, wantCode: "required_provider_unavailable"},
		{name: "automatic required history unhealthy", mode: "automatic", onlyHistory: true, unhealthyHistory: true, tier: providerselect.TierApproved, wantCode: "required_provider_unavailable"},
		{name: "automatic required history still in use", mode: "automatic", onlyHistory: true, unretired: true, tier: providerselect.TierApproved, wantCode: "required_provider_unavailable"},
		{name: "manual permits retired history", mode: "manual", onlyHistory: true, tier: providerselect.TierApproved, wantProvider: "202"},
		{name: "manual rejects unretired history", mode: "manual", onlyHistory: true, unretired: true, tier: providerselect.TierApproved, wantCode: storagereplacement.CodeTargetInUse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			providers := []string{"202", "303"}
			if tc.onlyHistory {
				providers = providers[:1]
			}
			if tc.missingHistory {
				providers = []string{"303"}
			}
			fixture := newReplacementAPIFixture(t, &stubProviderSelector{providers: providers})
			fixture.srv.WithProviderTier(tc.tier)
			if tc.unhealthyHistory {
				if err := fixture.srv.repos.Observability.UpsertProviderObservation(t.Context(), time.Now().UTC(), observability.ProviderState{
					ProviderID: onChainIDValue("202"), Status: observability.StatusUnavailable,
				}); err != nil {
					t.Fatal(err)
				}
			}
			if tc.missingHistory {
				if _, err := fixture.srv.repos.Observability.RecordApprovedProviders(t.Context(), time.Now().UTC(), []idtypes.OnChainID{onChainIDValue("202")}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := fixture.srv.db.NewUpdate().Model((*model.StorageDataSet)(nil)).
				Set("generation = 2").Where("id = ?", fixture.source.ID).Exec(t.Context()); err != nil {
				t.Fatal(err)
			}
			bucketID := fixture.bucket.ID
			if tc.otherBucket {
				other := &model.Bucket{Name: "other-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
				if err := fixture.srv.repos.Buckets.Create(t.Context(), other); err != nil {
					t.Fatal(err)
				}
				bucketID = other.ID
			}
			status := model.StorageDataSetStatusRetired
			if tc.unretired {
				status = model.StorageDataSetStatusCreating
			}
			previous := &model.StorageDataSet{
				BucketID: bucketID, ProviderID: onChainIDValue("202"), CopyIndex: tc.copyIndex,
				Generation: 1, IsCurrent: false, Status: status,
			}
			testutil.OpenBucketReplicaSlots(t, fixture.srv.db, bucketID, tc.copyIndex+1)
			if _, err := fixture.srv.db.NewInsert().Model(previous).Exec(t.Context()); err != nil {
				t.Fatalf("seed provider history: %v", err)
			}

			body := `{"mode":"` + tc.mode + `"}`
			if tc.mode == "manual" {
				body = `{"mode":"manual","provider_id":"202"}`
			}
			rec := fixture.start(t, body)
			if tc.wantCode == "" {
				if rec.Code != http.StatusCreated {
					t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
				}
				if got := decodeReplacement(t, rec).Target.ProviderID; got != tc.wantProvider {
					t.Fatalf("provider = %s, want %s", got, tc.wantProvider)
				}
				return
			}
			if rec.Code != http.StatusConflict {
				t.Fatalf("status = %d body=%s, want 409", rec.Code, rec.Body.String())
			}
			apiError := decodeAPIError(t, rec)
			if apiError["code"] != tc.wantCode {
				t.Fatalf("code = %q, want %q", apiError["code"], tc.wantCode)
			}
			if tc.wantCode == storagereplacement.CodeNoEligibleProvider && apiError["error"] != "Could not choose an unused provider. Choose a provider manually." {
				t.Fatalf("error = %q", apiError["error"])
			}
			if tc.wantCode == "required_provider_unavailable" {
				wantMessage := "Replacement must retain a provider that meets the configured requirement"
				if tc.wantManualHint {
					wantMessage = "Could not choose an unused provider that meets the configured requirement. Choose a provider manually."
				}
				if apiError["error"] != wantMessage {
					t.Fatalf("error = %q, want %q", apiError["error"], wantMessage)
				}
			}
			bindings, err := fixture.srv.repos.Contents.ListDataSetBindings(t.Context(), fixture.bucket.ID)
			if err != nil || len(bindings) != 2 {
				t.Fatalf("data sets after rejection = %#v, err=%v", bindings, err)
			}
			replacements, err := fixture.srv.repos.Replacements.ListForBucket(t.Context(), fixture.bucket.ID, 0)
			if err != nil || len(replacements) != 0 {
				t.Fatalf("replacements after rejection = %#v, err=%v", replacements, err)
			}
			tasks, err := fixture.srv.db.NewSelect().Model((*model.Task)(nil)).Count(t.Context())
			if err != nil || tasks != 0 {
				t.Fatalf("tasks after rejection = %d, err=%v", tasks, err)
			}
		})
	}
}

func TestReplacementAuthorizationRechecksHistoryAfterSelection(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status model.StorageDataSetStatus
		want   error
	}{
		{name: "retired target", status: model.StorageDataSetStatusRetired, want: storagereplacement.ErrNoEligibleProvider},
		{name: "unretired target", status: model.StorageDataSetStatusCreating, want: storagereplacement.ErrTargetInUse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"202"}})
			ctx := t.Context()
			selected, admission, err := fixture.srv.resolveReplacementProvider(ctx, fixture.bucket, fixture.source, storagereplacement.SelectionModeAutomatic, "")
			if err != nil || selected.String() != "202" {
				t.Fatalf("selection = %s, err=%v", selected, err)
			}
			history := &model.StorageDataSet{
				BucketID: fixture.bucket.ID, ProviderID: selected, CopyIndex: 2,
				Generation: 1, Status: tc.status,
			}
			testutil.OpenBucketReplicaSlots(t, fixture.srv.db, fixture.bucket.ID, 3)
			if _, err := fixture.srv.db.NewInsert().Model(history).Exec(ctx); err != nil {
				t.Fatal(err)
			}
			err = fixture.srv.repos.WithTx(ctx, func(repos *repository.Repositories) error {
				if err := repos.ValidateProviderSelection(ctx, fixture.bucket.ID, fixture.source.ID, admission, []idtypes.OnChainID{selected}); err != nil {
					return err
				}
				_, _, err := repos.Replacements.Authorize(ctx, repository.AuthorizeReplacementInput{
					BucketID: fixture.bucket.ID, SourceDataSetID: fixture.source.ID,
					SelectionMode: storagereplacement.SelectionModeAutomatic, TargetProviderID: selected,
					ClientRequestID: "history-after-selection",
				})
				return err
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("authorization = %v, want %v", err, tc.want)
			}
			replacements, err := fixture.srv.repos.Replacements.ListForBucket(ctx, fixture.bucket.ID, 0)
			if err != nil || len(replacements) != 0 {
				t.Fatalf("replacements after rejection = %#v, err=%v", replacements, err)
			}
			bindings, err := fixture.srv.repos.Contents.ListDataSetBindings(ctx, fixture.bucket.ID)
			if err != nil || len(bindings) != 2 {
				t.Fatalf("data sets after rejection = %#v, err=%v", bindings, err)
			}
		})
	}
}

func TestReplacementManualAllowsNegativeApprovalWithoutTierRequirement(t *testing.T) {
	fixture := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"202"}})
	fixture.srv.WithProviderTier(providerselect.TierNone)
	_, err := fixture.srv.repos.Observability.RecordApprovedProviders(context.Background(), time.Now().UTC(), nil)
	if err != nil {
		t.Fatal(err)
	}
	fixture.market.approved = map[string]bool{"202": false}
	listed := fixture.listProviders(t)
	var body struct {
		Providers []replacementProviderResponse `json:"providers"`
	}
	if err := json.Unmarshal(listed.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Providers) != 1 || !body.Providers[0].ManualSelectable || !body.Providers[0].ApprovedFresh || body.Providers[0].ManualBlockReason != "" {
		t.Fatalf("candidates = %#v", body.Providers)
	}
	rec := fixture.start(t, `{"mode":"manual","provider_id":"202"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestReplacementConcurrentIdempotentReplay(t *testing.T) {
	fixture := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"202"}})
	fixture.srv.WithProviderReplacement(NewStorageProviderSelector(fixture.srv.observability))
	body := `{"mode":"automatic","client_request_id":"concurrent-replay","price_list_fingerprint":"` + fixture.priceFingerprint + `"}`
	path := "/api/v1/buckets/" + fixture.bucket.Name + "/data-sets/" + strconv.FormatInt(fixture.source.ID, 10) + "/replacement"
	start := make(chan struct{})
	results := make([]*httptest.ResponseRecorder, 2)
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			fixture.mux.ServeHTTP(rec, req)
			results[index] = rec
		}(i)
	}
	close(start)
	wg.Wait()
	if results[0].Code+results[1].Code != http.StatusCreated+http.StatusOK {
		t.Fatalf("statuses = %d (%s), %d (%s)", results[0].Code, results[0].Body.String(), results[1].Code, results[1].Body.String())
	}
	first, second := decodeReplacement(t, results[0]), decodeReplacement(t, results[1])
	if first.ID != second.ID {
		t.Fatalf("replacement IDs = %d, %d", first.ID, second.ID)
	}
}

func TestAPIStartDataSetReplacementManualMode(t *testing.T) {
	fixture := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"202"}})

	rec := fixture.start(t, `{"mode":"manual","provider_id":"202"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d body=%s, want 201", rec.Code, rec.Body.String())
	}
	rawBody := rec.Body.String()
	body := decodeReplacement(t, rec)
	if body.Status != string(storagereplacement.StatusPreparingTarget) {
		t.Fatalf("status = %s, want preparing_target", body.Status)
	}
	if body.Source.ProviderID != "101" || body.Target.ProviderID != "202" {
		t.Fatalf("providers = %s -> %s, want 101 -> 202", body.Source.ProviderID, body.Target.ProviderID)
	}
	// Preparing the target must not move writes.
	if !body.Source.IsCurrent || body.Target.IsCurrent {
		t.Fatalf("currency = source:%v target:%v, want the source still current", body.Source.IsCurrent, body.Target.IsCurrent)
	}
	if body.ItemsTotal != 0 || body.ItemsCopied != 0 {
		t.Fatalf("progress = %d/%d, want no migration work yet", body.ItemsCopied, body.ItemsTotal)
	}
	if body.Progress == nil || body.Progress.Phase != string(storagereplacement.PhasePrepare) || body.Progress.SeedingComplete || body.Progress.Percent != nil {
		t.Fatalf("structured progress = %#v, want indeterminate provider replacement progress", body.Progress)
	}
	if body.Progress.Scope != "provider_replacement" ||
		!strings.Contains(rawBody, `"items_active":0`) ||
		!strings.Contains(rawBody, `"items_retrying":0`) ||
		!strings.Contains(rawBody, `"items_waiting_source":0`) ||
		!strings.Contains(rawBody, `"items_failed":0`) {
		t.Fatalf("replacement progress wire contract = %s", rawBody)
	}
}

// Automatic selection must exclude every provider the bucket has ever used.
func TestAPIStartDataSetReplacementAutomaticMode(t *testing.T) {
	// 101 already serves this bucket, so automatic selection has to walk past it.
	selector := &stubProviderSelector{providers: []string{"101", "303"}}
	fixture := newReplacementAPIFixture(t, selector)

	rec := fixture.start(t, `{"mode":"automatic"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d body=%s, want 201", rec.Code, rec.Body.String())
	}
	body := decodeReplacement(t, rec)
	if body.Target.ProviderID != "303" || body.SelectionMode != string(storagereplacement.SelectionModeAutomatic) {
		t.Fatalf("body = %#v, want the automatically selected provider", body)
	}
}

func TestAPIStartDataSetReplacementIsIdempotent(t *testing.T) {
	selector := &stubProviderSelector{providers: []string{"202", "303"}}
	fixture := newReplacementAPIFixture(t, selector)
	body := `{"mode":"manual","provider_id":"202","client_request_id":"same-confirmation"}`

	first := fixture.startRaw(t, body)
	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d body=%s, want 201", first.Code, first.Body.String())
	}
	firstReplacement := decodeReplacement(t, first)
	ctx := context.Background()
	if err := fixture.srv.repos.Contents.MarkDataSetReady(ctx, repository.MarkDataSetReadyInput{
		ID: firstReplacement.Target.ID, DataSetID: onChainIDValue("2002"),
	}); err != nil {
		t.Fatalf("MarkDataSetReady: %v", err)
	}
	bound, err := fixture.srv.repos.Replacements.GetByID(ctx, firstReplacement.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := fixture.srv.repos.Replacements.Activate(ctx, firstReplacement.ID, bound.TaskGeneration, *bound.TaskID); err != nil {
		t.Fatalf("Activate: %v", err)
	}
	replay := fixture.startRaw(t, body)
	if replay.Code != http.StatusOK {
		t.Fatalf("replay status = %d body=%s, want 200", replay.Code, replay.Body.String())
	}
	if got := decodeReplacement(t, replay); got.ID != firstReplacement.ID {
		t.Fatalf("replay replacement = %d, want original %d", got.ID, firstReplacement.ID)
	}
	if selector.calls != 1 {
		t.Fatalf("provider inventory calls = %d, want replay before inventory lookup", selector.calls)
	}

	conflict := fixture.startRaw(t, `{"mode":"manual","provider_id":"303","client_request_id":"same-confirmation"}`)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("conflict status = %d body=%s, want 409", conflict.Code, conflict.Body.String())
	}
	if got := decodeAPIError(t, conflict)["code"]; got != storagereplacement.CodeIdempotencyConflict {
		t.Fatalf("conflict code = %q, want %q", got, storagereplacement.CodeIdempotencyConflict)
	}
}

func TestAPIStartDataSetReplacementAutomaticReplayIgnoresRegistryDrift(t *testing.T) {
	selector := &stubProviderSelector{providers: []string{"202"}}
	fixture := newReplacementAPIFixture(t, selector)
	body := `{"mode":"automatic","client_request_id":"automatic-replay"}`
	first := fixture.startRaw(t, body)
	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d body=%s, want 201", first.Code, first.Body.String())
	}
	original := decodeReplacement(t, first)
	selector.providers = []string{"303"}
	replay := fixture.startRaw(t, body)
	if replay.Code != http.StatusOK {
		t.Fatalf("replay status = %d body=%s, want 200", replay.Code, replay.Body.String())
	}
	got := decodeReplacement(t, replay)
	if got.ID != original.ID || got.Target.ProviderID != original.Target.ProviderID {
		t.Fatalf("replay = replacement %d provider %s, want %d/%s", got.ID, got.Target.ProviderID, original.ID, original.Target.ProviderID)
	}
	if selector.calls != 1 {
		t.Fatalf("provider inventory calls = %d, want the replay to avoid registry drift", selector.calls)
	}
}

func TestAPIStartDataSetReplacementRejections(t *testing.T) {
	cases := []struct {
		name     string
		body     string
		selector providerReplacementSelector
		status   int
		code     string
	}{
		{name: "unknown mode", body: `{"mode":"guess"}`, status: http.StatusBadRequest, code: storagereplacement.CodeTargetInvalid},
		{name: "manual without provider", body: `{"mode":"manual"}`, status: http.StatusBadRequest, code: storagereplacement.CodeTargetInvalid},
		{name: "manual naming the source", body: `{"mode":"manual","provider_id":"101"}`, status: http.StatusBadRequest, code: storagereplacement.CodeTargetInvalid},
		{name: "manual provider unavailable", body: `{"mode":"manual","provider_id":"202"}`, selector: &stubProviderSelector{providers: []string{"303"}}, status: http.StatusBadRequest, code: storagereplacement.CodeTargetUnavailable},
		{name: "automatic with a provider", body: `{"mode":"automatic","provider_id":"202"}`, status: http.StatusBadRequest, code: storagereplacement.CodeTargetInvalid},
		{name: "unknown field", body: `{"mode":"manual","provider":"202"}`, status: http.StatusBadRequest},
		{name: "automatic without a storage service", body: `{"mode":"automatic"}`, status: http.StatusServiceUnavailable},
		{
			name:     "no eligible provider",
			body:     `{"mode":"automatic"}`,
			selector: &stubProviderSelector{providers: []string{"101"}},
			status:   http.StatusConflict,
			code:     "required_provider_unavailable",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newReplacementAPIFixture(t, tc.selector)
			rec := fixture.start(t, tc.body)
			if rec.Code != tc.status {
				t.Fatalf("status = %d body=%s, want %d", rec.Code, rec.Body.String(), tc.status)
			}
			if tc.code != "" {
				if got := decodeAPIError(t, rec)["code"]; got != tc.code {
					t.Fatalf("code = %q, want %q", got, tc.code)
				}
			}
		})
	}
}

// A replica still setting up its storage service is not offered for
// replacement, and a request for it is refused with a stable code.
func TestAPIStartDataSetReplacementWaitsForSourceCreation(t *testing.T) {
	fixture := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"202"}})
	replaceable := func() bool {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/buckets/"+fixture.bucket.Name, nil)
		rec := httptest.NewRecorder()
		fixture.mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET bucket status = %d body=%s", rec.Code, rec.Body.String())
		}
		var detail bucketDetailResponse
		if err := json.NewDecoder(rec.Body).Decode(&detail); err != nil {
			t.Fatalf("decode bucket: %v", err)
		}
		for _, dataSet := range detail.DataSets {
			if dataSet.ID == fixture.source.ID {
				return dataSet.Replaceable
			}
		}
		t.Fatalf("bucket data sets = %#v, want source %d", detail.DataSets, fixture.source.ID)
		return false
	}
	if !replaceable() {
		t.Fatal("ready source replaceable = false, want true")
	}

	if _, err := fixture.srv.db.NewUpdate().Model((*model.StorageDataSet)(nil)).
		Set("status = ?", model.StorageDataSetStatusCreating).
		Where("id = ?", fixture.source.ID).
		Exec(context.Background()); err != nil {
		t.Fatalf("mark source creating: %v", err)
	}
	if replaceable() {
		t.Fatal("creating source replaceable = true, want false")
	}
	rec := fixture.start(t, `{"mode":"manual","provider_id":"202"}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d body=%s, want 409", rec.Code, rec.Body.String())
	}
	if got := decodeAPIError(t, rec)["code"]; got != storagereplacement.CodeSourceOutcomeUnknown {
		t.Fatalf("code = %q, want %q", got, storagereplacement.CodeSourceOutcomeUnknown)
	}
}

func TestAPIStartDataSetReplacementRequiresClientRequestID(t *testing.T) {
	fixture := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"202"}})
	rec := fixture.startRaw(t, `{"mode":"manual","provider_id":"202"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d body=%s, want 400", rec.Code, rec.Body.String())
	}
}

func TestAPIStartDataSetReplacementRejectsSecondConfirmation(t *testing.T) {
	fixture := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"202", "303"}})
	if rec := fixture.start(t, `{"mode":"manual","provider_id":"202"}`); rec.Code != http.StatusCreated {
		t.Fatalf("first confirmation status = %d", rec.Code)
	}
	// An active replacement reserves its source even before target creation.
	rec := fixture.start(t, `{"mode":"manual","provider_id":"303"}`)
	if rec.Code != http.StatusConflict || decodeAPIError(t, rec)["code"] != storagereplacement.CodeTargetCreating {
		t.Fatalf("second confirmation status = %d body=%s, want target creation conflict", rec.Code, rec.Body.String())
	}
}

func TestAPIRetryStorageReplacementStates(t *testing.T) {
	selector := &stubProviderSelector{providers: []string{"202"}}
	fixture := newReplacementAPIFixture(t, selector)
	ctx := context.Background()
	rec := fixture.start(t, `{"mode":"automatic"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("confirmation status = %d", rec.Code)
	}
	created := decodeReplacement(t, rec)

	retry := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/tasks/"+strconv.FormatInt(fixture.replacementTaskID(t, created.ID), 10)+"/retry", nil)
		out := httptest.NewRecorder()
		fixture.mux.ServeHTTP(out, req)
		return out
	}

	// Work that is still progressing is not the operator's to retry.
	out := retry()
	if out.Code != http.StatusConflict {
		t.Fatalf("retry while preparing = %d, want 409", out.Code)
	}
	if got := decodeAPIError(t, out)["code"]; got != "task_retry_unsupported" {
		t.Fatalf("code = %q, want %q", got, storagereplacement.CodeNotRetryable)
	}

	if err := fixture.srv.repos.Replacements.MarkFailed(ctx, created.ID, nil, "target creation exhausted"); err != nil {
		t.Fatalf("MarkFailed: %v", err)
	}
	sourceID := fixture.replacementTaskID(t, created.ID)
	if _, err := fixture.srv.db.NewUpdate().Model((*model.Task)(nil)).Set("status = ?", model.TaskStatusFailed).Set("finished_at = ?", time.Now()).Set("failure_reason = ?", "replacement_failed").Where("id = ?", sourceID).Exec(ctx); err != nil {
		t.Fatal(err)
	}
	selector.providers = []string{"303"}
	out = retry()
	if out.Code != http.StatusAccepted {
		t.Fatalf("retry after failure = %d %s", out.Code, out.Body.String())
	}
	var started struct {
		TaskID int64 `json:"task_id"`
	}
	decodeJSON(t, out, &started)
	if started.TaskID == sourceID || started.TaskID == 0 {
		t.Fatalf("retry did not create new round: %#v", started)
	}
	resumed, err := fixture.srv.repos.Replacements.GetByID(ctx, created.ID)
	if err != nil || resumed.TargetDataSetID != created.Target.ID || selector.calls != 1 {
		t.Fatalf("retry changed target: replacement=%#v inventory calls=%d err=%v", resumed, selector.calls, err)
	}

	req := httptest.NewRequest(http.MethodPost, "/api/v1/tasks/999999/retry", nil)
	out = httptest.NewRecorder()
	fixture.mux.ServeHTTP(out, req)
	if out.Code != http.StatusNotFound {
		t.Fatalf("retry unknown replacement = %d, want 404", out.Code)
	}
}

func TestRetirementRetryWarningMatchesManualRetry(t *testing.T) {
	ctx := t.Context()
	f := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"202"}})
	created := decodeReplacement(t, f.start(t, `{"mode":"manual","provider_id":"202"}`))
	repos := f.srv.repos
	row, err := repos.Replacements.GetByID(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := repos.Contents.MarkDataSetReady(ctx, repository.MarkDataSetReadyInput{ID: row.TargetDataSetID, DataSetID: onChainIDValue("2002")}); err != nil {
		t.Fatal(err)
	}
	if err := repos.Replacements.Activate(ctx, row.ID, row.TaskGeneration, *row.TaskID); err != nil {
		t.Fatal(err)
	}
	if err := repos.Replacements.BeginRetirement(ctx, row.ID); err != nil {
		t.Fatal(err)
	}
	task, _, err := f.srv.taskService.Enqueue(ctx, taskengine.EnqueueRequest{
		Type:  model.TaskTypeStorageDataSetRetire,
		Input: storagereplacement.RetireInput{ReplacementID: row.ID, DataSetID: row.SourceDataSetID, Generation: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := repos.Contents.BindDataSetRetirementTask(ctx, row.SourceDataSetID, 1, task.ID); err != nil {
		t.Fatal(err)
	}
	f.mux.HandleFunc("GET /api/v1/tasks", f.srv.handleAPITasks)
	f.mux.HandleFunc("GET /api/v1/tasks/{id}", f.srv.handleAPIGetTask)
	request := func(method, path string, status int, body any) {
		t.Helper()
		rr := httptest.NewRecorder()
		f.mux.ServeHTTP(rr, httptest.NewRequest(method, path, nil))
		if rr.Code != status {
			t.Fatalf("%s %s = %d %s", method, path, rr.Code, rr.Body.String())
		}
		decodeJSON(t, rr, body)
	}
	for _, tc := range []struct {
		reason, checkpoint         string
		relay, reverted, relayRisk bool
	}{
		{"attempts_exhausted", `{"evidence_version":1,"relay_only":true,"relay_pending":true}`, false, false, false},
		{"attempts_exhausted", `{"evidence_version":1,"relay_only":true,"relay_pending":true,"relay_observation_exhausted":true}`, true, false, true},
		{"termination_confirmation_failed", `{"evidence_version":1,"direct":true,"attempt_no":1,"transaction_hash":"0xsubmitted","confirmed_tx_hash":"0xfailed","receipt_status":0}`, false, true, false},
		{"termination_confirmation_failed", `{"attempt_no":1,"retry_unresolved_relay":true,"transaction_hash":"0xsubmitted","confirmed_tx_hash":"0xfailed","receipt_status":0}`, false, true, true},
	} {
		if _, err := f.srv.db.NewUpdate().Model((*model.Task)(nil)).Set("status = ?", model.TaskStatusFailed).
			Set("failure_reason = ?", tc.reason).Set("checkpoint_json = ?", json.RawMessage(tc.checkpoint)).
			Set("last_error = ?", "Once retries run out, Retry may submit a paid termination from your wallet. HTTP 503").
			Set("finished_at = ?", time.Now()).Where("id = ?", task.ID).Exec(ctx); err != nil {
			t.Fatal(err)
		}
		path := "/api/v1/tasks/" + strconv.FormatInt(task.ID, 10)
		var list taskListResponse
		var detail struct {
			Task taskListItem `json:"task"`
		}
		var bucket bucketDetailResponse
		request(http.MethodGet, "/api/v1/tasks?type=storage_dataset_retire&status=failed", http.StatusOK, &list)
		request(http.MethodGet, path, http.StatusOK, &detail)
		request(http.MethodGet, "/api/v1/buckets/"+f.bucket.Name, http.StatusOK, &bucket)
		if len(list.Tasks) != 1 || len(bucket.Replacements) != 1 {
			t.Fatalf("tasks = %d, replacements = %d", len(list.Tasks), len(bucket.Replacements))
		}
		warning := detail.Task.RetryWarning
		if warning == nil || strings.Contains(*warning, "fee") != (tc.relay || tc.reverted) || strings.Contains(*warning, "provider") != tc.relayRisk {
			t.Fatalf("retry warning for %s = %#v", tc.checkpoint, detail.Task)
		}
		wantError := "Could not confirm whether the service has ended."
		if tc.reverted {
			wantError = "Could not end the service. The transaction reverted."
		}
		for _, got := range []*string{detail.Task.LastError, list.Tasks[0].LastError, bucket.Replacements[0].LastError} {
			if got == nil || *got != wantError {
				t.Fatalf("unexpected retirement error: %v", got)
			}
		}
		for _, got := range []*string{list.Tasks[0].RetryWarning, bucket.Replacements[0].RetryWarning} {
			if got == nil || *got != *warning {
				t.Fatalf("retry warning differs from task detail %q", *warning)
			}
		}
		var started, replay struct {
			TaskID int64 `json:"task_id"`
		}
		request(http.MethodPost, path+"/retry", http.StatusAccepted, &started)
		request(http.MethodPost, path+"/retry", http.StatusAccepted, &replay)
		if replay != started || started.TaskID == task.ID {
			t.Fatalf("retry = %v, replay = %v", started, replay)
		}
		task, err = repos.Tasks.GetByID(ctx, started.TaskID)
		if err != nil || task == nil {
			t.Fatalf("successor = %#v, %v", task, err)
		}
		var next storagereplacement.RetirementEvidence
		if err := json.Unmarshal(task.Checkpoint, &next); err != nil || next.RetryFailedTransaction != tc.reverted || next.RetryUnresolvedRelay != tc.relay {
			t.Fatalf("successor authorization = %s, %v", task.Checkpoint, err)
		}
		detail.Task = taskListItem{}
		request(http.MethodGet, path, http.StatusOK, &detail)
		if detail.Task.Retryable || detail.Task.RetryWarning != nil {
			t.Fatalf("superseded task still offers a retry: %#v", detail.Task)
		}
	}
}

func TestReplacementResponseShowsBoundRetirementFailureWithoutChangingDomainEvidence(t *testing.T) {
	for _, tc := range []struct {
		name             string
		abandoned        bool
		cleanupAttention bool
	}{
		{name: "source"},
		{name: "source with persisted attention", cleanupAttention: true},
		{name: "unused target", abandoned: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			abandoned := tc.abandoned
			f := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"202", "303"}})
			ctx := t.Context()
			created := decodeReplacement(t, f.start(t, `{"mode":"manual","provider_id":"202"}`))
			row, err := f.srv.repos.Replacements.GetByID(ctx, created.ID)
			if err != nil {
				t.Fatal(err)
			}
			if err := f.srv.repos.Contents.MarkDataSetReady(ctx, repository.MarkDataSetReadyInput{ID: row.TargetDataSetID, DataSetID: onChainIDValue("2002")}); err != nil {
				t.Fatal(err)
			}
			dataSetID := row.SourceDataSetID
			if abandoned {
				if err := f.srv.repos.Replacements.MarkFailed(ctx, row.ID, nil, "replacement stopped"); err != nil {
					t.Fatal(err)
				}
				if _, err := f.srv.db.NewUpdate().Model((*model.Task)(nil)).Set("status = ?", model.TaskStatusFailed).Set("finished_at = ?", time.Now()).Where("id = ?", *row.TaskID).Exec(ctx); err != nil {
					t.Fatal(err)
				}
				if rr := f.start(t, `{"mode":"manual","provider_id":"303"}`); rr.Code != http.StatusCreated {
					t.Fatalf("superseding replacement = %d %s", rr.Code, rr.Body.String())
				}
				dataSetID = row.TargetDataSetID
			} else {
				if err := f.srv.repos.Replacements.Activate(ctx, row.ID, row.TaskGeneration, *row.TaskID); err != nil {
					t.Fatal(err)
				}
				if err := f.srv.repos.Replacements.BeginRetirement(ctx, row.ID); err != nil {
					t.Fatal(err)
				}
			}
			if tc.cleanupAttention {
				if err := f.srv.repos.Replacements.MarkCleanupAttention(ctx, row.ID, "private retirement diagnostic"); err != nil {
					t.Fatal(err)
				}
				listed := f.srv.bucketReplacementResponses(ctx, f.bucket.Name, f.bucket.ID)
				if len(listed) != 1 || listed[0].LastError == nil || *listed[0].LastError != "Could not confirm whether the service has ended." {
					t.Fatalf("retirement without a bound task = %#v", listed)
				}
			}
			retirement, _, err := f.srv.taskService.Enqueue(ctx, taskengine.EnqueueRequest{
				Type:  model.TaskTypeStorageDataSetRetire,
				Input: storagereplacement.RetireInput{ReplacementID: row.ID, DataSetID: dataSetID, Generation: 1},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := f.srv.repos.Contents.BindDataSetRetirementTask(ctx, dataSetID, 1, retirement.ID); err != nil {
				t.Fatal(err)
			}
			role := storagereplacement.TerminationRoleSource
			if abandoned {
				role = storagereplacement.TerminationRoleAbandonedTarget
			}
			evidence := repository.RecordTerminationEvidenceInput{
				ReplacementID: row.ID, DataSetID: dataSetID, Generation: 1, TaskID: retirement.ID, Role: role,
				AttemptNo: 1, TxHash: "0xtermination",
			}
			if _, err := f.srv.repos.Replacements.BeginTerminationAttempt(ctx, repository.BeginTerminationAttemptInput{
				ReplacementID: row.ID, DataSetID: dataSetID, Generation: 1, TaskID: retirement.ID, Role: role,
				AttemptNo: 1, AttemptedAt: time.Now().UTC(),
			}); err != nil {
				t.Fatal(err)
			}
			err = f.srv.repos.Replacements.RecordTerminationEvidence(ctx, evidence)
			if err != nil {
				t.Fatal(err)
			}
			pending, err := f.srv.repos.Replacements.GetByID(ctx, row.ID)
			if err != nil {
				t.Fatal(err)
			}
			pendingResponse, err := f.srv.providerReplacementResponse(ctx, f.bucket.Name, pending)
			if err != nil {
				t.Fatal(err)
			}
			termination := pendingResponse.Source.Termination
			if abandoned {
				termination = pendingResponse.Target.Termination
			}
			if termination == nil || termination.TxHash == nil || *termination.TxHash != evidence.TxHash || termination.ConfirmedTxHash != nil || termination.Epoch != nil {
				t.Fatalf("pending termination = %#v", termination)
			}
			if termination.AttemptNo == nil || *termination.AttemptNo != 1 || termination.ReceiptStatus != nil || len(termination.Attempts) != 1 {
				t.Fatalf("pending termination attempts = %#v", termination)
			}
			evidence.ConfirmedTxHash, evidence.ReceiptStatus = "0xfailed-termination", new(uint64(0))
			if err := f.srv.repos.Replacements.RecordTerminationEvidence(ctx, evidence); err != nil {
				t.Fatal(err)
			}
			if _, err := f.srv.db.NewUpdate().Model((*model.Task)(nil)).Set("status = ?", model.TaskStatusFailed).
				Set("failure_reason = ?", "termination_confirmation_failed").Set("last_error = ?", "Termination transaction failed").
				Set("checkpoint_json = ?", json.RawMessage(`{"attempt_no":1,"transaction_hash":"0xtermination","confirmed_tx_hash":"0xfailed-termination","receipt_status":0}`)).
				Set("finished_at = ?", time.Now()).Where("id = ?", retirement.ID).Exec(ctx); err != nil {
				t.Fatal(err)
			}
			retirement, err = f.srv.taskService.Retry(ctx, retirement.ID)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.srv.repos.Replacements.BeginTerminationAttempt(ctx, repository.BeginTerminationAttemptInput{
				ReplacementID: row.ID, DataSetID: dataSetID, Generation: 1, TaskID: retirement.ID, Role: role,
				PreviousAttemptNo: 1, AttemptNo: 2, AttemptedAt: time.Now().UTC(),
			}); err != nil {
				t.Fatal(err)
			}
			evidence.AttemptNo, evidence.TaskID, evidence.TxHash = 2, retirement.ID, "0xretry-termination"
			evidence.ConfirmedTxHash, evidence.ReceiptStatus = "", nil
			if err := f.srv.repos.Replacements.RecordTerminationEvidence(ctx, evidence); err != nil {
				t.Fatal(err)
			}
			evidence.Epoch, evidence.ConfirmedTxHash = new(int64(123)), "0xconfirmed-termination"
			evidence.ReceiptStatus = new(uint64(1))
			if err := f.srv.repos.Replacements.RecordTerminationEvidence(ctx, evidence); err != nil {
				t.Fatal(err)
			}
			if _, err := f.srv.db.NewUpdate().Model((*model.Task)(nil)).Set("status = ?", model.TaskStatusFailed).
				Set("failure_reason = ?", "attempts_exhausted").Set("last_error = ?", "private retirement diagnostic").
				Set("finished_at = ?", time.Now()).Where("id = ?", retirement.ID).Exec(ctx); err != nil {
				t.Fatal(err)
			}
			before, err := f.srv.repos.Replacements.GetByID(ctx, row.ID)
			if err != nil {
				t.Fatal(err)
			}
			response, err := f.srv.providerReplacementResponse(ctx, f.bucket.Name, before)
			if err != nil {
				t.Fatal(err)
			}
			wantStatus := string(storagereplacement.StatusCleanupAttention)
			if abandoned {
				wantStatus = string(storagereplacement.StatusSuperseded)
			}
			if response.Status != wantStatus || !response.RetirementAttention || !response.Retryable || response.RetryTaskID == nil || *response.RetryTaskID != retirement.ID || response.LastError == nil || *response.LastError != "Could not confirm whether the service has ended." {
				t.Fatalf("retirement response = %#v", response)
			}
			termination = response.Source.Termination
			if abandoned {
				termination = response.Target.Termination
			}
			if termination == nil || termination.TxHash == nil || *termination.TxHash != evidence.TxHash || termination.ConfirmedTxHash == nil || *termination.ConfirmedTxHash != evidence.ConfirmedTxHash || termination.Epoch == nil || *termination.Epoch != *evidence.Epoch {
				t.Fatalf("confirmed termination = %#v", termination)
			}
			if termination.AttemptNo == nil || *termination.AttemptNo != 2 || termination.ReceiptStatus == nil || *termination.ReceiptStatus != 1 {
				t.Fatalf("latest termination outcome = %#v", termination)
			}
			if len(termination.Attempts) != 2 {
				t.Fatalf("termination history has %d attempts, want 2", len(termination.Attempts))
			}
			failedAttempt, confirmedAttempt := termination.Attempts[0], termination.Attempts[1]
			if failedAttempt.AttemptNo != 1 || failedAttempt.TxHash == nil || *failedAttempt.TxHash != "0xtermination" || failedAttempt.ConfirmedTxHash == nil || *failedAttempt.ConfirmedTxHash != "0xfailed-termination" {
				t.Fatalf("failed transaction hashes = %#v", failedAttempt)
			}
			if failedAttempt.ReceiptStatus == nil || *failedAttempt.ReceiptStatus != 0 || failedAttempt.TaskID == nil || failedAttempt.AttemptedAt == nil {
				t.Fatalf("failed transaction context = %#v", failedAttempt)
			}
			if confirmedAttempt.AttemptNo != 2 || confirmedAttempt.ReceiptStatus == nil || *confirmedAttempt.ReceiptStatus != 1 || confirmedAttempt.TaskID == nil || *confirmedAttempt.TaskID != retirement.ID {
				t.Fatalf("confirmed transaction context = %#v", confirmedAttempt)
			}
			listed := f.srv.bucketReplacementResponses(ctx, f.bucket.Name, f.bucket.ID)
			var listedTermination *replacementTerminationResponse
			for _, replacement := range listed {
				if replacement.ID == row.ID {
					listedTermination = replacement.Source.Termination
					if abandoned {
						listedTermination = replacement.Target.Termination
					}
				}
			}
			if listedTermination == nil || len(listedTermination.Attempts) != 2 || listedTermination.Attempts[0].ReceiptStatus == nil || *listedTermination.Attempts[0].ReceiptStatus != 0 {
				t.Fatalf("bucket response lost failed transaction: %#v", listedTermination)
			}
			after, err := f.srv.repos.Replacements.GetByID(ctx, row.ID)
			if err != nil || after.Status != before.Status || after.LastError != nil && (before.LastError == nil || *after.LastError != *before.LastError) {
				t.Fatalf("presentation changed replacement: before=%#v after=%#v err=%v", before, after, err)
			}
			if abandoned {
				if after.AbandonedTerminationEpoch == nil || *after.AbandonedTerminationEpoch != *evidence.Epoch {
					t.Fatalf("lost target termination evidence: %#v", after)
				}
			} else if after.TerminationEpoch == nil || *after.TerminationEpoch != *evidence.Epoch {
				t.Fatalf("lost source termination evidence: %#v", after)
			}
			retryPath := "/api/v1/tasks/" + strconv.FormatInt(*response.RetryTaskID, 10) + "/retry"
			retry := httptest.NewRecorder()
			f.mux.ServeHTTP(retry, httptest.NewRequest(http.MethodPost, retryPath, nil))
			if retry.Code != http.StatusAccepted {
				t.Fatalf("retirement Retry = %d %s", retry.Code, retry.Body.String())
			}
			var started struct {
				TaskID int64 `json:"task_id"`
			}
			decodeJSON(t, retry, &started)
			bound, err := f.srv.repos.Contents.GetDataSetBindingByID(ctx, dataSetID)
			if err != nil || bound.RetirementTaskID == nil || *bound.RetirementTaskID != started.TaskID || started.TaskID == retirement.ID {
				t.Fatalf("Retry did not transfer retirement ownership: %#v %v", bound, err)
			}
			after, err = f.srv.repos.Replacements.GetByID(ctx, row.ID)
			if err != nil || after.Status != before.Status || before.LastError != nil && (after.LastError == nil || *after.LastError != *before.LastError) {
				t.Fatalf("Retry changed replacement identity: %#v %v", after, err)
			}
			if !abandoned && (after.TerminationEpoch == nil || *after.TerminationEpoch != *evidence.Epoch) ||
				abandoned && (after.AbandonedTerminationEpoch == nil || *after.AbandonedTerminationEpoch != *evidence.Epoch) {
				t.Fatalf("Retry changed termination evidence: %#v", after)
			}
			response, err = f.srv.providerReplacementResponse(ctx, f.bucket.Name, after)
			wantStatus = string(after.Status)
			if tc.cleanupAttention {
				wantStatus = string(storagereplacement.StatusRetiring)
			}
			if err != nil || response.RetirementAttention || response.Retryable || response.LastError != nil || response.Status != wantStatus {
				t.Fatalf("Retry retained stale failure presentation: %#v %v", response, err)
			}
		})
	}
}

func TestAPIRetryStorageReplacementRejectsPermanentTargetConflict(t *testing.T) {
	fixture := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"202"}})
	body := `{"mode":"manual","provider_id":"202","client_request_id":"permanent-failure"}`
	rec := fixture.startRaw(t, body)
	if rec.Code != http.StatusCreated {
		t.Fatalf("confirmation status = %d body=%s", rec.Code, rec.Body.String())
	}
	created := decodeReplacement(t, rec)
	reason := storagereplacement.FailureReasonTargetInUse
	if err := fixture.srv.repos.Replacements.MarkFailed(context.Background(), created.ID, &reason, "target already serves the bucket"); err != nil {
		t.Fatalf("MarkFailed: %v", err)
	}

	replay := fixture.startRaw(t, body)
	if replay.Code != http.StatusOK {
		t.Fatalf("replay status = %d body=%s, want 200", replay.Code, replay.Body.String())
	}
	if got := decodeReplacement(t, replay).FailureReason; got != string(reason) {
		t.Fatalf("failure_reason = %q, want %q", got, reason)
	}

	req := httptest.NewRequest(http.MethodPost, "/api/v1/tasks/"+strconv.FormatInt(fixture.replacementTaskID(t, created.ID), 10)+"/retry", nil)
	retry := httptest.NewRecorder()
	fixture.mux.ServeHTTP(retry, req)
	if retry.Code != http.StatusConflict {
		t.Fatalf("retry status = %d body=%s, want 409", retry.Code, retry.Body.String())
	}
	if got := decodeAPIError(t, retry)["code"]; got != "task_retry_unsupported" {
		t.Fatalf("retry code = %q, want %q", got, storagereplacement.CodeTargetInUse)
	}
}

func (f *replacementAPIFixture) listProviders(t *testing.T) *httptest.ResponseRecorder {
	t.Helper()
	path := "/api/v1/buckets/" + f.bucket.Name + "/data-sets/" +
		strconv.FormatInt(f.source.ID, 10) + "/replacement/providers"
	rec := httptest.NewRecorder()
	f.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

// The chooser reports the same eligibility the confirmation enforces, and keeps
// ineligible providers visible with the reason.
func TestAPIListDataSetReplacementProviders(t *testing.T) {
	fixture := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"101", "303"}})
	rec := fixture.listProviders(t)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s, want 200", rec.Code, rec.Body.String())
	}
	var body struct {
		Providers []replacementProviderResponse `json:"providers"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode providers: %v", err)
	}
	if len(body.Providers) != 2 {
		t.Fatalf("providers = %#v, want every approved provider listed", body.Providers)
	}
	source, replacement := body.Providers[0], body.Providers[1]
	if source.ProviderID != "101" || source.ManualSelectable ||
		source.ManualBlockReason != providerIneligibleCurrentSource {
		t.Fatalf("source provider = %#v, want it listed but not choosable", source)
	}
	if replacement.ProviderID != "303" || !replacement.ManualSelectable || replacement.ManualBlockReason != "" {
		t.Fatalf("replacement provider = %#v, want it choosable", replacement)
	}
	if !source.UploadSpeedTestable || !replacement.UploadSpeedTestable || source.UploadSpeedUnavailableReason != "" || replacement.UploadSpeedUnavailableReason != "" {
		t.Fatalf("speed test eligibility depended on replacement eligibility: source=%#v replacement=%#v", source, replacement)
	}
}

func TestReplacementRequiresSuccessfulCurrentURLUploadSpeed(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reason string
	}{
		{name: "not tested", reason: "upload_speed_untested"},
		{name: "failed", reason: "upload_speed_failed"},
		{name: "previous URL", reason: "upload_speed_untested"},
		{name: "retesting success"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"202"}})
			ctx := t.Context()
			query := fixture.srv.db.NewUpdate().Model((*providerbenchmark.Result)(nil)).Where("provider_id = ?", "202")
			switch tc.name {
			case "not tested":
				if _, err := fixture.srv.db.NewDelete().Model((*providerbenchmark.Result)(nil)).Where("provider_id = ?", "202").Exec(ctx); err != nil {
					t.Fatal(err)
				}
			case "failed":
				seedUploadSpeedHistory(t, fixture.srv, "202", "https://provider.example")
				if _, err := query.Set("state = ?", providerbenchmark.StateFailed).Set("duration_ms = NULL").Set("bytes_per_second = NULL").Set("failure_code = ?", "upload_failed").Exec(ctx); err != nil {
					t.Fatal(err)
				}
			case "previous URL":
				if _, err := query.Set("service_url_hash = ?", providerbenchmark.URLHash("https://old.example")).Exec(ctx); err != nil {
					t.Fatal(err)
				}
			case "retesting success":
				input := providerbenchmark.Input{ProviderID: "202", ServiceURLHash: providerbenchmark.URLHash("https://provider.example")}
				if _, _, err := fixture.srv.taskService.EnqueueTx(ctx, taskengine.EnqueueRequest{Type: model.TaskTypeProviderUploadSpeedTest, Input: input}, func(ctx context.Context, repos *repository.Repositories, task *model.Task, _ bool) error {
					return repos.ProviderUploadSpeed.Begin(ctx, input.ProviderID, input.ServiceURLHash, task.ID)
				}); err != nil {
					t.Fatal(err)
				}
			}
			listed := fixture.listProviders(t)
			var body struct {
				Providers []replacementProviderResponse `json:"providers"`
			}
			if listed.Code != http.StatusOK {
				t.Fatalf("list: %d %s", listed.Code, listed.Body.String())
			}
			if err := json.Unmarshal(listed.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if len(body.Providers) != 1 || body.Providers[0].ManualSelectable != (tc.reason == "") || body.Providers[0].ManualBlockReason != tc.reason {
				t.Fatalf("provider speed eligibility = %+v, want %q", body.Providers, tc.reason)
			}
			if tc.name == "failed" && (body.Providers[0].UploadSpeedTest == nil || body.Providers[0].UploadSpeedTest.State != "failed" || body.Providers[0].UploadSpeedTest.LastSuccess == nil || body.Providers[0].UploadSpeedTest.LastSuccess.BytesPerSecond != providerbenchmark.SampleBytes) {
				t.Fatalf("failed candidate lost reference measurement = %+v", body.Providers[0].UploadSpeedTest)
			}
			rec := fixture.start(t, `{"mode":"manual","provider_id":"202"}`)
			if tc.reason == "" {
				if rec.Code != http.StatusCreated {
					t.Fatalf("retesting target: %d %s", rec.Code, rec.Body.String())
				}
			} else {
				apiError := decodeAPIError(t, rec)
				if rec.Code != http.StatusBadRequest || apiError["code"] != storagereplacement.CodeTargetUnavailable || !strings.Contains(apiError["error"], "successful upload speed test") {
					t.Fatalf("unmeasured target: %d %+v", rec.Code, apiError)
				}
			}
		})
	}
}

func TestAPIListDataSetReplacementProvidersRejections(t *testing.T) {
	t.Run("without a storage service", func(t *testing.T) {
		fixture := newReplacementAPIFixture(t, nil)
		if rec := fixture.listProviders(t); rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d body=%s, want 503", rec.Code, rec.Body.String())
		}
	})
	t.Run("unknown data set", func(t *testing.T) {
		fixture := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"303"}})
		fixture.source.ID = 987654
		if rec := fixture.listProviders(t); rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d body=%s, want 404", rec.Code, rec.Body.String())
		}
	})
}

func (f *replacementAPIFixture) replacementTaskID(t *testing.T, id int64) int64 {
	t.Helper()
	row, err := f.srv.repos.Replacements.GetByID(t.Context(), id)
	if err != nil || row == nil || row.TaskID == nil {
		t.Fatalf("replacement owner = %#v %v", row, err)
	}
	return *row.TaskID
}

func TestReplacementSelectionTreatsACreationRefusalAsTemporary(t *testing.T) {
	for _, tc := range []struct {
		name         string
		mode         string
		otherBucket  bool
		submitted    bool
		age          time.Duration
		wantProvider string
		wantCode     string
	}{
		{name: "automatic skips a provider that refused another bucket", mode: "automatic", otherBucket: true, wantCode: "no_eligible_provider"},
		{name: "automatic returns to a provider after its refusal expires", mode: "automatic", age: repository.CreationRefusalWindow + time.Hour, wantProvider: "202"},
		{name: "automatic stays away from a provider that was sent a transaction", mode: "automatic", submitted: true, age: repository.CreationRefusalWindow + time.Hour, wantCode: storagereplacement.CodeNoEligibleProvider},
		{name: "manual accepts a recent refusal", mode: "manual", wantProvider: "202"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newReplacementAPIFixture(t, &stubProviderSelector{providers: []string{"202"}})
			fixture.srv.WithProviderTier(providerselect.TierNone)
			fixture.srv.WithObjectStorage(&testutil.MockStorageClient{})
			ctx := t.Context()
			if _, err := fixture.srv.db.NewUpdate().Model((*model.StorageDataSet)(nil)).
				Set("generation = 2").Where("id = ?", fixture.source.ID).Exec(ctx); err != nil {
				t.Fatal(err)
			}
			bucketID := fixture.bucket.ID
			if tc.otherBucket {
				other := &model.Bucket{Name: "other-bucket", Status: model.BucketStatusActive, DefaultCopies: 1, MinimumDurableCopies: 1}
				if err := fixture.srv.repos.Buckets.Create(ctx, other); err != nil {
					t.Fatal(err)
				}
				bucketID = other.ID
			}
			clientID := onChainIDValue("9001")
			evidence, err := json.Marshal(model.DataSetCreationRejection{
				Version: model.DataSetCreationRejectionVersion, StatusCode: http.StatusForbidden, RejectedAt: time.Now().UTC().Add(-tc.age),
				ClientDataSetID: clientID, Payer: testutil.DefaultContextIdentity.Payer, ChainID: uint64(testutil.DefaultContextIdentity.ChainID),
				RecordKeeper: testutil.DefaultContextIdentity.RecordKeeper, ServiceURL: "https://provider.example",
			})
			if err != nil {
				t.Fatal(err)
			}
			testutil.OpenBucketReplicaSlots(t, fixture.srv.db, bucketID, 1)
			previous := &model.StorageDataSet{
				BucketID: bucketID, ProviderID: onChainIDValue("202"), CopyIndex: 0, Generation: 1, IsCurrent: false,
				Status: model.StorageDataSetStatusRetired, ClientDataSetID: &clientID, CreationRejection: evidence,
			}
			if tc.submitted {
				txHash := "0xsubmitted"
				previous.TxHash = &txHash
			}
			if _, err := fixture.srv.db.NewInsert().Model(previous).Exec(ctx); err != nil {
				t.Fatalf("seed refused generation: %v", err)
			}

			var listed struct {
				Providers []replacementProviderResponse `json:"providers"`
			}
			if rec := fixture.listProviders(t); rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &listed) != nil || len(listed.Providers) != 1 {
				t.Fatalf("providers: %d %s", rec.Code, rec.Body.String())
			}
			refused := listed.Providers[0]
			if !refused.ManualSelectable || refused.PreviouslyUsed != tc.submitted || (refused.CreationRefusedAt != "") != (tc.age == 0) {
				t.Fatalf("listed provider = %#v", refused)
			}

			body := `{"mode":"automatic"}`
			if tc.mode == "manual" {
				body = `{"mode":"manual","provider_id":"202"}`
			}
			rec := fixture.start(t, body)
			if tc.wantCode != "" {
				if rec.Code != http.StatusConflict || decodeAPIError(t, rec)["code"] != tc.wantCode {
					t.Fatalf("status = %d body=%s, want %s", rec.Code, rec.Body.String(), tc.wantCode)
				}
				return
			}
			if rec.Code != http.StatusCreated || decodeReplacement(t, rec).Target.ProviderID != tc.wantProvider {
				t.Fatalf("status = %d body=%s, want provider %s", rec.Code, rec.Body.String(), tc.wantProvider)
			}
		})
	}
}
