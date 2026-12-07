package repository

import (
	"context"
	"net/http"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/providerselect"
	"github.com/strahe/synaps3/internal/storagereplacement"
	"github.com/strahe/synaps3/internal/types"
)

func (r *Repositories) EnrichProviderCandidates(ctx context.Context, in *providerselect.Inventory) error {
	in.UploadSpeedRequired = true
	ids := make([]types.OnChainID, len(in.Candidates))
	raw := make([]string, len(ids))
	for i, c := range in.Candidates {
		ids[i], raw[i] = c.ID, c.ID.String()
	}
	loads, err := r.Contents.ProviderDataSetLoads(ctx, ids)
	if err != nil {
		return err
	}
	speeds, err := r.ProviderUploadSpeed.ListByProviderIDs(ctx, raw)
	if err != nil {
		return err
	}
	for i := range in.Candidates {
		c := &in.Candidates[i]
		c.Load = loads[c.ID.String()]
		c.BytesPerSecond = 0
		c.UploadSpeedSettled = false
		row, ok := speeds[c.ID.String()]
		if ok {
			c.BytesPerSecond, c.UploadSpeedSettled = row.Outcome(c.ServiceURL)
		}
	}
	return nil
}

// CreationRefusalWindow is how long a refusal to create a data set keeps a
// provider out of automatic selection.
const CreationRefusalWindow = 24 * time.Hour

// CreationRefusals maps each provider that automatic selection skips for the
// bucket to its latest refusal within CreationRefusalWindow: any refusal of
// this bucket, and a 401 or 403 of any bucket. A refusal counts only for the
// record keeper it answered and while the candidate keeps the profile URL the
// provider had then.
func (r *Repositories) CreationRefusals(ctx context.Context, bucketID int64, recordKeeper common.Address, candidates []providerselect.Candidate) (map[string]time.Time, error) {
	rows, err := r.Contents.ListDataSetCreationRejections(ctx, time.Now().Add(-CreationRefusalWindow))
	if err != nil {
		return nil, err
	}
	profileURLs := make(map[string]string, len(candidates))
	for _, candidate := range candidates {
		profileURLs[candidate.ID.String()] = candidate.ProfileURL
	}
	refused := make(map[string]time.Time)
	for i := range rows {
		evidence := rows[i].CreationRejectionEvidence()
		if evidence == nil || evidence.RecordKeeper != recordKeeper {
			continue
		}
		if rows[i].BucketID != bucketID && evidence.StatusCode != http.StatusUnauthorized && evidence.StatusCode != http.StatusForbidden {
			continue
		}
		key := rows[i].ProviderID.String()
		if evidence.ServiceURL == "" || evidence.ServiceURL != profileURLs[key] {
			continue
		}
		if evidence.RejectedAt.After(refused[key]) {
			refused[key] = evidence.RejectedAt
		}
	}
	return refused, nil
}

// ProviderSelectionState uses the existing binding and replacement ledgers.
// Failed replacements remain reservations because their accepted target can retry.
// A generation in released is about to give up its slot and no longer counts
// as a trusted provider.
func (r *Repositories) ProviderSelectionState(ctx context.Context, bucketID, sourceID int64, admission providerselect.Admission, released ...int64) (map[string]providerselect.ExclusionReason, bool, error) {
	bindings, err := r.Contents.ListDataSetBindings(ctx, bucketID)
	if err != nil {
		return nil, false, err
	}
	replacements, err := r.Replacements.ListForBucket(ctx, bucketID, 0)
	if err != nil {
		return nil, false, err
	}
	blocked := map[int64]bool{sourceID: true}
	for _, id := range released {
		blocked[id] = true
	}
	for _, row := range replacements {
		if row.Status != storagereplacement.StatusCompleted && row.Status != storagereplacement.StatusSuperseded {
			blocked[row.SourceDataSetID], blocked[row.TargetDataSetID] = true, true
		}
	}
	excluded := make(map[string]providerselect.ExclusionReason)
	hasTrusted := admission.Tier == providerselect.TierNone
	for _, binding := range bindings {
		if binding.Status == model.StorageDataSetStatusRetired {
			continue
		}
		excluded[binding.ProviderID.String()] = providerselect.ExclusionBucketInUse
		if binding.IsCurrent && !blocked[binding.ID] && admission.Trusted(binding.ProviderID) {
			hasTrusted = true
		}
	}
	return excluded, hasTrusted, nil
}

// ValidateProviderSelection runs inside the caller's bucket-locked transaction.
func (r *Repositories) ValidateProviderSelection(ctx context.Context, bucketID, sourceID int64, admission providerselect.Admission, targets []types.OnChainID) error {
	if !admission.Tier.Valid() {
		return ErrInvalidInput
	}
	if admission.Tier == providerselect.TierNone {
		return nil
	}
	_, hasTrusted, err := r.ProviderSelectionState(ctx, bucketID, sourceID, admission)
	if err != nil {
		return err
	}
	if !admission.Satisfied(hasTrusted, targets...) {
		return providerselect.ErrNoTrustedProvider
	}
	return nil
}
