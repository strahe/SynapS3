package repository_test

import (
	"encoding/json"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/providerbenchmark"
	"github.com/strahe/synaps3/internal/providerselect"
)

func TestProviderSelectionIgnoresRetiredLoadAndOldURLSpeed(t *testing.T) {
	db := testDB(t)
	repos := repository.NewRepositories(db)
	ctx := t.Context()
	bucket := &model.Bucket{Name: "selection-load", DefaultCopies: 2, MinimumDurableCopies: 1}
	if err := repos.Buckets.Create(ctx, bucket); err != nil {
		t.Fatal(err)
	}
	old, err := repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{BucketID: bucket.ID, ProviderID: onChainID(t, "101"), CopyIndex: 0})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.NewUpdate().Model((*model.StorageDataSet)(nil)).Set("status = ?", model.StorageDataSetStatusRetired).Set("is_current = false").Where("id = ?", old.ID).Exec(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{BucketID: bucket.ID, ProviderID: onChainID(t, "202"), CopyIndex: 0}); err != nil {
		t.Fatal(err)
	}
	row := enqueueProviderSpeedTask(t, repos, "101", providerbenchmark.URLHash("https://old.example"), "selection-speed")
	if err := repos.ProviderUploadSpeed.Begin(ctx, "101", providerbenchmark.URLHash("https://old.example"), row.ID); err != nil {
		t.Fatal(err)
	}
	if err := repos.ProviderUploadSpeed.Finish(ctx, "101", row.ID, providerbenchmark.StateSucceeded, providerbenchmark.SampleBytes, 1000, providerbenchmark.SampleBytes, ""); err != nil {
		t.Fatal(err)
	}
	in := providerselect.Inventory{Admission: providerselect.Admission{Tier: providerselect.TierNone}, Candidates: []providerselect.Candidate{
		{ID: onChainID(t, "101"), ServiceURL: "https://new.example", BytesPerSecond: 99},
		{ID: onChainID(t, "202"), ServiceURL: "https://other.example"},
	}}
	if err := repos.EnrichProviderCandidates(ctx, &in); err != nil {
		t.Fatal(err)
	}
	if in.Candidates[0].Load != 0 || in.Candidates[0].BytesPerSecond != 0 || in.Candidates[1].Load != 1 {
		t.Fatalf("load and speed = %#v", in.Candidates)
	}
	excluded, _, err := repos.ProviderSelectionState(ctx, bucket.ID, 0, in.Admission)
	if err != nil || excluded["101"] != "" || excluded["202"] != providerselect.ExclusionBucketInUse {
		t.Fatalf("provider reuse = %v, err=%v", excluded, err)
	}
	in.Candidates[0].ServiceURL = "https://old.example"
	if err := repos.EnrichProviderCandidates(ctx, &in); err != nil {
		t.Fatal(err)
	}
	if in.Candidates[0].BytesPerSecond <= 0 {
		t.Fatal("matching completed speed test was ignored")
	}
	retest := enqueueProviderSpeedTask(t, repos, "101", providerbenchmark.URLHash("https://old.example"), "selection-speed-retest")
	if err := repos.ProviderUploadSpeed.Begin(ctx, "101", providerbenchmark.URLHash("https://old.example"), retest.ID); err != nil {
		t.Fatal(err)
	}
	if err := repos.EnrichProviderCandidates(ctx, &in); err != nil {
		t.Fatal(err)
	}
	if in.Candidates[0].BytesPerSecond != providerbenchmark.SampleBytes {
		t.Fatalf("speed during retest = %d, want %d", in.Candidates[0].BytesPerSecond, providerbenchmark.SampleBytes)
	}
}

func TestCreationRefusalsFollowWindowScopeAndIdentity(t *testing.T) {
	db := testDB(t)
	repos := repository.NewRepositories(db)
	ctx := t.Context()
	keeper, otherKeeper := common.HexToAddress("0x01"), common.HexToAddress("0x02")
	const url = "https://provider.example"
	refused := &model.Bucket{Name: "refusal-scope", DefaultCopies: 1, MinimumDurableCopies: 1}
	other := &model.Bucket{Name: "refusal-scope-other", DefaultCopies: 1, MinimumDurableCopies: 1}
	for _, bucket := range []*model.Bucket{refused, other} {
		if err := repos.Buckets.Create(ctx, bucket); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC()
	for i, tc := range []struct {
		provider string
		status   int
		at       time.Time
		keeper   common.Address
	}{
		{provider: "400", status: http.StatusBadRequest, at: now, keeper: keeper},
		{provider: "403", status: http.StatusForbidden, at: now, keeper: keeper},
		{provider: "expired", status: http.StatusForbidden, at: now.Add(-repository.CreationRefusalWindow - time.Hour), keeper: keeper},
		{provider: "moved", status: http.StatusForbidden, at: now, keeper: keeper},
		{provider: "keeper", status: http.StatusForbidden, at: now, keeper: otherKeeper},
	} {
		providerID := onChainID(t, strconv.Itoa(1001+i))
		binding, err := repos.Contents.EnsureDataSetBinding(ctx, repository.EnsureDataSetBindingInput{BucketID: refused.ID, ProviderID: providerID, CopyIndex: 0})
		if err != nil {
			t.Fatal(err)
		}
		clientID := onChainID(t, strconv.FormatInt(binding.ID+5000, 10))
		evidence, err := json.Marshal(model.DataSetCreationRejection{
			Version: model.DataSetCreationRejectionVersion, StatusCode: tc.status, RejectedAt: tc.at, ClientDataSetID: clientID,
			Payer: common.HexToAddress("0x03"), ChainID: 314159, RecordKeeper: tc.keeper, ServiceURL: url,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.NewUpdate().Model((*model.StorageDataSet)(nil)).
			Set("client_data_set_id = ?", clientID).Set("creation_rejection = ?", json.RawMessage(evidence)).
			Set("status = ?", model.StorageDataSetStatusRetired).Set("is_current = false").
			Where("id = ?", binding.ID).Exec(ctx); err != nil {
			t.Fatal(err)
		}
		t.Run(tc.provider, func(t *testing.T) {
			candidates := []providerselect.Candidate{{ID: providerID, ProfileURL: url}}
			if tc.provider == "moved" {
				candidates[0].ProfileURL = "https://moved.example"
			}
			same, err := repos.CreationRefusals(ctx, refused.ID, keeper, candidates)
			if err != nil {
				t.Fatal(err)
			}
			elsewhere, err := repos.CreationRefusals(ctx, other.ID, keeper, candidates)
			if err != nil {
				t.Fatal(err)
			}
			_, skippedHere := same[providerID.String()]
			_, skippedElsewhere := elsewhere[providerID.String()]
			wantHere := tc.provider == "400" || tc.provider == "403"
			if skippedHere != wantHere || skippedElsewhere != (tc.provider == "403") {
				t.Fatalf("skipped here=%v elsewhere=%v", skippedHere, skippedElsewhere)
			}
		})
	}
}
