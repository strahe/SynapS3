package admin

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/observability"
	"github.com/strahe/synaps3/internal/providerbenchmark"
	"github.com/strahe/synaps3/internal/providerselect"
	"github.com/strahe/synaps3/internal/storagepipeline"
	"github.com/strahe/synaps3/internal/storagereplacement"
	idtypes "github.com/strahe/synaps3/internal/types"
	taskengine "github.com/strahe/synaps3/internal/worker"
)

// providerReplacementSelector resolves the provider an automatic replacement
// should use. It is injected so the admin API stays testable without a live
// storage service.
type providerReplacementSelector interface {
	ListReplacementProviderObservations(context.Context, *idtypes.OnChainID) ([]observability.ProviderObservation, error)
}

// WithProviderReplacement enables the provider replacement endpoints. Without it
// they report that Filecoin storage is unavailable.
func (s *Server) WithProviderReplacement(selector providerReplacementSelector) *Server {
	s.replacementSelector = selector
	return s
}

type startReplacementRequest struct {
	Mode                 string `json:"mode"`
	ProviderID           string `json:"provider_id"`
	ClientRequestID      string `json:"client_request_id"`
	PriceListFingerprint string `json:"price_list_fingerprint"`
}

// providerReplacementResponse is the operator-facing view of one replacement.
// Counts are deliberately named for what they measure: a confirmation talks
// about referenced versions, progress talks about stored content.
type providerReplacementResponse struct {
	ID                     int64   `json:"id"`
	BucketName             string  `json:"bucket_name"`
	CopyIndex              int     `json:"copy_index"`
	Status                 string  `json:"status"`
	WaitReason             string  `json:"wait_reason,omitempty"`
	WaitMessage            string  `json:"wait_message,omitempty"`
	FailureReason          string  `json:"failure_reason,omitempty"`
	Retryable              bool    `json:"retryable"`
	RetryTaskID            *int64  `json:"retry_task_id"`
	RetryWarning           *string `json:"retry_warning,omitempty"`
	RetryUnavailableReason string  `json:"retry_unavailable_reason,omitempty"`
	RetirementAttention    bool    `json:"retirement_attention,omitempty"`
	SelectionMode          string  `json:"selection_mode"`

	Source replacementDataSetResponse `json:"source"`
	Target replacementDataSetResponse `json:"target"`

	ItemsTotal       int                          `json:"items_total"`
	ItemsCopied      int                          `json:"items_copied"`
	Progress         *replacementProgressResponse `json:"progress,omitempty"`
	LastError        *string                      `json:"last_error"`
	TerminationEpoch *int64                       `json:"termination_epoch"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type replacementProgressResponse struct {
	Scope               string  `json:"scope"`
	Phase               string  `json:"phase"`
	SeedingComplete     bool    `json:"seeding_complete"`
	ItemsTotal          int     `json:"items_total"`
	ItemsProcessed      int     `json:"items_processed"`
	ItemsCopied         int     `json:"items_copied"`
	ItemsNoLongerNeeded int     `json:"items_no_longer_needed"`
	ItemsPending        int     `json:"items_pending"`
	ItemsActive         int     `json:"items_active"`
	ItemsAttention      int     `json:"items_attention"`
	ItemsRetrying       int     `json:"items_retrying"`
	ItemsWaitingSource  int     `json:"items_waiting_source"`
	ItemsFailed         int     `json:"items_failed"`
	Percent             *int    `json:"percent,omitempty"`
	NextRetryAt         *string `json:"next_retry_at,omitempty"`
}

type replacementTerminationResponse struct {
	TxHash          *string                                 `json:"tx_hash"`
	ConfirmedTxHash *string                                 `json:"confirmed_tx_hash"`
	ReceiptStatus   *uint64                                 `json:"receipt_status"`
	AttemptNo       *int64                                  `json:"attempt_no"`
	Epoch           *int64                                  `json:"epoch"`
	Attempts        []replacementTerminationAttemptResponse `json:"attempts"`
}

type replacementTerminationAttemptResponse struct {
	ID              int64      `json:"id"`
	AttemptNo       int64      `json:"attempt_no"`
	TaskID          *int64     `json:"task_id"`
	AttemptedAt     *time.Time `json:"attempted_at"`
	TxHash          *string    `json:"tx_hash"`
	ConfirmedTxHash *string    `json:"confirmed_tx_hash"`
	ReceiptStatus   *uint64    `json:"receipt_status"`
	UnsentAt        *time.Time `json:"unsent_at"`
}

type replacementDataSetResponse struct {
	TxHash           *string                         `json:"tx_hash"`
	ConfirmedTxHash  *string                         `json:"confirmed_tx_hash"`
	Termination      *replacementTerminationResponse `json:"termination"`
	ID               int64                           `json:"id"`
	Generation       int64                           `json:"generation"`
	IsCurrent        bool                            `json:"is_current"`
	Status           string                          `json:"status"`
	ProviderID       string                          `json:"provider_id"`
	DataSetID        *string                         `json:"data_set_id"`
	ProviderIdentity *providerIdentityResponse       `json:"provider_identity,omitempty"`
}

// handleAPIStartDataSetReplacement is the only entry point that authorizes a
// provider replacement. One confirmation covers the new paid service, the
// topology switch, the migration, and retirement of the old service once the
// safety gate passes.
func (s *Server) handleAPIStartDataSetReplacement(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !bucketNameRe.MatchString(name) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid bucket name"})
		return
	}
	dataSetID, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || dataSetID <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid data set id"})
		return
	}
	var req startReplacementRequest
	if !decodeBucketStrictJSON(w, r, &req) {
		return
	}
	req.ClientRequestID = strings.TrimSpace(req.ClientRequestID)
	req.PriceListFingerprint = strings.TrimSpace(req.PriceListFingerprint)
	if req.ClientRequestID == "" || len(req.ClientRequestID) > 128 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "client_request_id is required"})
		return
	}
	if len(req.PriceListFingerprint) != 64 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "price list review is required"})
		return
	}

	ctx := r.Context()
	bucket, ok := s.replacementBucket(w, ctx, name)
	if !ok {
		return
	}

	mode := storagereplacement.SelectionMode(req.Mode)
	if !mode.Valid() {
		s.writeReplacementError(w, storagereplacement.ErrInvalidTarget, name)
		return
	}
	if s.writeReplacementReplay(w, ctx, bucket, dataSetID, req, mode) {
		return
	}
	source, sourceErr := s.repos.Contents.GetDataSetBindingByID(ctx, dataSetID)
	if sourceErr != nil || source == nil || source.BucketID != bucket.ID {
		if s.writeReplacementReplay(w, ctx, bucket, dataSetID, req, mode) {
			return
		}
		if sourceErr != nil {
			s.logger.Error("api: failed to load data set for replacement", "error", sourceErr, "dataSetID", dataSetID)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
		} else {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "data set not found"})
		}
		return
	}
	source, preflight, err := s.preflightReplacementSource(ctx, bucket, dataSetID)
	if err != nil {
		if s.writeReplacementReplay(w, ctx, bucket, dataSetID, req, mode) {
			return
		}
		s.writeReplacementError(w, err, name)
		return
	}
	price, priceErr := s.currentWarmStoragePrice(ctx)
	if priceErr != nil {
		if s.writeReplacementReplay(w, ctx, bucket, dataSetID, req, mode) {
			return
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "price list unavailable", "code": "price_list_unavailable"})
		return
	}
	if !price.SupportedToken {
		if s.writeReplacementReplay(w, ctx, bucket, dataSetID, req, mode) {
			return
		}
		writeJSON(w, http.StatusConflict, map[string]string{"error": "unsupported price token", "code": "unsupported_price_token"})
		return
	}
	if price.Fingerprint != req.PriceListFingerprint {
		if s.writeReplacementReplay(w, ctx, bucket, dataSetID, req, mode) {
			return
		}
		writeJSON(w, http.StatusConflict, map[string]string{"error": "price list changed", "code": "price_list_changed"})
		return
	}
	targetProvider, admission, err := s.resolveReplacementProvider(ctx, bucket, source, mode, req.ProviderID)
	if err != nil {
		if s.writeReplacementReplay(w, ctx, bucket, dataSetID, req, mode) {
			return
		}
		s.writeReplacementError(w, err, name)
		return
	}

	if s.taskService == nil || s.replacementMessages == nil {
		if s.writeReplacementReplay(w, ctx, bucket, dataSetID, req, mode) {
			return
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "task service unavailable"})
		return
	}
	var row *storagereplacement.Replacement
	created := false
	err = s.repos.WithTx(ctx, func(txRepos *repository.Repositories) error {
		row = nil
		created = false
		var authorizeErr error
		if err := txRepos.Buckets.LockByID(ctx, bucket.ID); err != nil {
			return err
		}
		existing, err := txRepos.Replacements.GetByClientRequestID(ctx, bucket.ID, req.ClientRequestID)
		if err != nil {
			return err
		}
		if existing == nil {
			if err := txRepos.ValidateProviderSelection(ctx, bucket.ID, source.ID, admission, []idtypes.OnChainID{targetProvider}); err != nil {
				return err
			}
		}
		row, created, authorizeErr = txRepos.Replacements.Authorize(ctx, repository.AuthorizeReplacementInput{
			BucketID: bucket.ID, SourceDataSetID: source.ID, SelectionMode: mode,
			TargetProviderID: targetProvider, ClientRequestID: req.ClientRequestID,
			PriceListFingerprint: req.PriceListFingerprint,
			Preflight:            preflight,
		})
		if authorizeErr != nil || !created {
			return authorizeErr
		}
		target, err := txRepos.Contents.GetDataSetBindingByID(ctx, row.TargetDataSetID)
		if err != nil {
			return err
		}
		if target != nil && target.EnsureTaskID == nil {
			if err := s.replacementMessages.Handover(ctx, txRepos, storagepipeline.EnsureDataSet{BindingID: target.ID}); err != nil {
				return err
			}
		}
		if err := s.enqueueReplacementCoordinator(ctx, txRepos, row); err != nil {
			return err
		}
		predecessors, err := txRepos.Replacements.ListUnscheduledSuperseded(ctx, row.ID)
		if err != nil {
			return err
		}
		for i := range predecessors {
			if err := s.enqueueReplacementCoordinator(ctx, txRepos, &predecessors[i]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		s.writeReplacementError(w, err, name)
		return
	}
	response, err := s.providerReplacementResponse(ctx, bucket.Name, row)
	if err != nil {
		s.logger.Error("api: failed to build replacement response", "error", err, "replacementID", row.ID)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, response)
}

func (s *Server) enqueueReplacementCoordinator(ctx context.Context, repos *repository.Repositories, row *storagereplacement.Replacement) error {
	taskRow, _, err := s.taskService.EnqueueInTransaction(ctx, repos, taskengine.EnqueueRequest{
		Type:  model.TaskTypeProviderReplacementCoordinate,
		Input: storagereplacement.CoordinateInput{ReplacementID: row.ID, Generation: row.TaskGeneration},
	})
	if err != nil {
		return err
	}
	if err := repos.Replacements.BindTask(ctx, row.ID, row.TaskGeneration, taskRow.ID); err != nil {
		return err
	}
	row.TaskID = &taskRow.ID
	return nil
}

func (s *Server) preflightReplacementSource(ctx context.Context, bucket *model.Bucket, id int64) (*model.StorageDataSet, *repository.ReplacementPreflight, error) {
	check, err := s.repos.Replacements.Preflight(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	source := &check.Source
	if source.BucketID != bucket.ID {
		return nil, nil, repository.ErrNotFound
	}
	return source, check, nil
}

func (s *Server) writeReplacementReplay(w http.ResponseWriter, ctx context.Context, bucket *model.Bucket, dataSetID int64, req startReplacementRequest, mode storagereplacement.SelectionMode) bool {
	existing, err := s.repos.Replacements.GetByClientRequestID(ctx, bucket.ID, req.ClientRequestID)
	if err != nil {
		s.writeReplacementError(w, err, bucket.Name)
		return true
	}
	if existing == nil {
		return false
	}
	if !replacementReplayMatches(existing, dataSetID, mode, req.ProviderID, req.PriceListFingerprint) {
		s.writeReplacementError(w, storagereplacement.ErrIdempotencyConflict, bucket.Name)
		return true
	}
	response, err := s.providerReplacementResponse(ctx, bucket.Name, existing)
	if err != nil {
		s.logger.Error("api: failed to build replacement replay response", "error", err, "replacementID", existing.ID)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
		return true
	}
	writeJSON(w, http.StatusOK, response)
	return true
}

func replacementReplayMatches(
	row *storagereplacement.Replacement,
	sourceDataSetID int64,
	mode storagereplacement.SelectionMode,
	requested string,
	priceListFingerprint string,
) bool {
	if row.SourceDataSetID != sourceDataSetID || row.SelectionMode != mode || row.PriceListFingerprint != priceListFingerprint {
		return false
	}
	if mode == storagereplacement.SelectionModeAutomatic {
		return strings.TrimSpace(requested) == ""
	}
	providerID, err := idtypes.ParseOnChainID("provider_id", requested)
	return err == nil && row.RequestedProviderID != nil && row.RequestedProviderID.Equal(providerID)
}

// resolveReplacementProvider turns the operator's choice into one provider.
// Automatic selection ranks eligible providers using the bucket preference.
func (s *Server) resolveReplacementProvider(ctx context.Context, bucket *model.Bucket, source *model.StorageDataSet, mode storagereplacement.SelectionMode, requested string) (idtypes.OnChainID, providerselect.Admission, error) {
	var admission providerselect.Admission
	var requestedID *idtypes.OnChainID
	if mode == storagereplacement.SelectionModeManual {
		id, err := idtypes.ParseOnChainID("provider_id", requested)
		if err != nil || id.IsZero() || id.Equal(source.ProviderID) {
			return idtypes.OnChainID{}, admission, storagereplacement.ErrInvalidTarget
		}
		requestedID = &id
	} else if mode != storagereplacement.SelectionModeAutomatic || requested != "" {
		return idtypes.OnChainID{}, admission, storagereplacement.ErrInvalidTarget
	}
	if s.replacementSelector == nil || s.observability == nil {
		return idtypes.OnChainID{}, admission, errReplacementUnavailable
	}
	admission, err := s.observability.SelectionAdmission(ctx, s.anchorProviderTier)
	if err != nil {
		return idtypes.OnChainID{}, admission, fmt.Errorf("%w: %v", errApprovalCheckUnavailable, err)
	}
	candidates, err := s.replacementProviderCandidatesFor(ctx, bucket, source, requestedID)
	if err != nil {
		return idtypes.OnChainID{}, admission, err
	}
	if requestedID != nil {
		valid := false
		for _, candidate := range candidates {
			if candidate.ProviderID.Equal(*requestedID) {
				if candidate.IneligibleReason == providerIneligibleServesBucket {
					return idtypes.OnChainID{}, admission, storagereplacement.ErrTargetInUse
				}
				if candidate.IneligibleReason == "upload_speed_untested" || candidate.IneligibleReason == "upload_speed_failed" {
					return idtypes.OnChainID{}, admission, errors.Join(storagereplacement.ErrTargetUnavailable, errReplacementUploadSpeedUnavailable)
				}
				valid = candidate.Eligible
			}
		}
		if !valid {
			return idtypes.OnChainID{}, admission, storagereplacement.ErrTargetUnavailable
		}
	}
	excluded, hasTrusted, err := s.repos.ProviderSelectionState(ctx, bucket.ID, source.ID, admission)
	if err != nil {
		return idtypes.OnChainID{}, admission, err
	}
	if requestedID != nil {
		if !admission.Satisfied(hasTrusted, *requestedID) {
			return idtypes.OnChainID{}, admission, providerselect.ErrNoTrustedProvider
		}
		return *requestedID, admission, nil
	}
	bindings, err := s.repos.Contents.ListDataSetBindings(ctx, bucket.ID)
	if err != nil {
		return idtypes.OnChainID{}, admission, err
	}
	for i := range bindings {
		key := bindings[i].ProviderID.String()
		if excluded[key] != providerselect.ExclusionBucketInUse && !bindings[i].RefusedBeforeCreation() {
			excluded[key] = providerselect.ExclusionPreviouslyUsed
		}
	}
	in := providerselect.Inventory{Admission: admission, UploadSpeedRequired: true}
	for _, candidate := range candidates {
		in.Candidates = append(in.Candidates, candidate.Selection)
		if key := candidate.ProviderID.String(); candidate.CreationRefusedAt != nil && excluded[key] == "" {
			excluded[key] = providerselect.ExclusionCreationRefused
		}
	}
	selected, err := providerselect.Select(in, bucket.ProviderSelectionStrategy, 1, excluded, hasTrusted)
	if err != nil {
		if errors.Is(err, providerselect.ErrNoTrustedProvider) && slices.ContainsFunc(candidates, func(candidate replacementProviderCandidate) bool {
			return candidate.Eligible && candidate.PreviouslyUsed && admission.Satisfied(hasTrusted, candidate.ProviderID)
		}) {
			err = errors.Join(err, errReplacementManualProviderAvailable)
		}
		return idtypes.OnChainID{}, admission, err
	}
	if len(selected) == 0 {
		return idtypes.OnChainID{}, admission, storagereplacement.ErrNoEligibleProvider
	}
	return selected[0].ID, admission, nil
}

// replacementProviderCandidates lists every observed provider together with
// whether this replica can move to it under the shared availability checks.
func (s *Server) replacementProviderCandidates(
	ctx context.Context,
	bucket *model.Bucket,
	source *model.StorageDataSet,
) ([]replacementProviderCandidate, error) {
	return s.replacementProviderCandidatesFor(ctx, bucket, source, nil)
}

func (s *Server) replacementProviderCandidatesFor(
	ctx context.Context,
	bucket *model.Bucket,
	source *model.StorageDataSet,
	requested *idtypes.OnChainID,
) ([]replacementProviderCandidate, error) {
	if s.replacementSelector == nil || s.observability == nil {
		return nil, errReplacementUnavailable
	}
	observations, err := s.replacementSelector.ListReplacementProviderObservations(ctx, requested)
	if err != nil {
		return nil, err
	}
	providers := make([]idtypes.OnChainID, 0, len(observations))
	for _, item := range observations {
		providers = append(providers, item.Facts.ProviderID)
	}
	bindings, err := s.repos.Contents.ListDataSetBindings(ctx, bucket.ID)
	if err != nil {
		return nil, err
	}
	candidates := replacementProviderCandidates(providers, bindings, source)
	profiles, err := s.repos.Observability.ProviderProfiles(ctx, providers)
	if err != nil {
		return nil, err
	}
	observed := make(map[string]observability.ProviderObservation, len(observations))
	for _, item := range observations {
		observed[item.Facts.ProviderID.String()] = item
	}
	in := providerselect.Inventory{Candidates: make([]providerselect.Candidate, len(candidates))}
	now := time.Now().UTC()
	for i := range candidates {
		item := observed[candidates[i].ProviderID.String()]
		candidates[i].Observation = &item
		profile, hasProfile := profiles[candidates[i].ProviderID.String()]
		if hasProfile {
			copy := profile
			candidates[i].Profile = &copy
			candidates[i].ApprovedFresh = profile.ApprovedCheckedAt != nil &&
				!profile.ApprovedCheckedAt.IsZero() && now.Sub(*profile.ApprovedCheckedAt) <= 2*s.observability.RefreshInterval()
		}
		c := providerselect.Candidate{ID: candidates[i].ProviderID, Active: hasProfile && profile.Active && item.Facts.Active != nil && *item.Facts.Active, HasPDP: item.Facts.HasPDP != nil && *item.Facts.HasPDP, HasProfile: hasProfile, Healthy: item.Signal.Status == observability.StatusAvailable, Fresh: !item.Signal.Freshness.Stale, ProfileURL: profile.ServiceURL, TierListed: profile.Approved || profile.Endorsed, TieBreak: rand.Uint64(), ObservationCheckedAt: item.Signal.Freshness.LastCheckedAt}
		if item.Facts.ServiceURL != nil {
			c.ServiceURL = *item.Facts.ServiceURL
		}
		in.Candidates[i] = c
	}
	if err := s.repos.EnrichProviderCandidates(ctx, &in); err != nil {
		return nil, err
	}
	refused, err := s.creationRefusals(ctx, bucket.ID, in.Candidates)
	if err != nil {
		return nil, err
	}
	for i, c := range in.Candidates {
		candidates[i].Selection = c
		if at, ok := refused[c.ID.String()]; ok {
			candidates[i].CreationRefusedAt = &at
		}
		if !candidates[i].Eligible {
			continue
		}
		if reason := c.IneligibleReason(); reason != "" {
			candidates[i].Eligible = false
			candidates[i].IneligibleReason = reason
			continue
		}
		diagnostics := providerselect.Diagnose(providerselect.Inventory{Candidates: []providerselect.Candidate{c}, UploadSpeedRequired: true}, 1, nil, true)
		if len(diagnostics.Rejections) > 0 {
			candidates[i].Eligible = false
			candidates[i].IneligibleReason = diagnostics.Rejections[0].Reason
		}
	}
	return candidates, nil
}

// creationRefusals reports the candidates automatic selection skips because
// they recently refused to create a data set. Without a storage client the
// record keeper is unknown and nothing is skipped.
func (s *Server) creationRefusals(ctx context.Context, bucketID int64, candidates []providerselect.Candidate) (map[string]time.Time, error) {
	if s.objectStorage == nil {
		return nil, nil
	}
	return s.repos.CreationRefusals(ctx, bucketID, s.objectStorage.ContextIdentity().RecordKeeper, candidates)
}

var (
	errReplacementUnavailable             = errors.New("filecoin storage is unavailable")
	errApprovalCheckUnavailable           = errors.New("provider requirement check is unavailable")
	errReplacementManualProviderAvailable = errors.New("eligible replacement provider requires manual selection")
	errReplacementUploadSpeedUnavailable  = errors.New("provider needs a successful upload speed test")
)

func (s *Server) writeReplacementError(w http.ResponseWriter, err error, bucketName string) {
	code := storagereplacement.Code(err)
	switch {
	case errors.Is(err, providerselect.ErrUploadSpeedTestsPending):
		writeJSON(w, http.StatusConflict, map[string]string{"error": "Could not choose a provider until upload speed tests finish. Try again shortly.", "code": "provider_speed_tests"})
	case errors.Is(err, errReplacementUploadSpeedUnavailable):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Could not select this provider. A successful upload speed test is required.", "code": code})
	case errors.Is(err, storagereplacement.ErrSourceRunning):
		writeJSON(w, http.StatusConflict, map[string]string{"error": "Storage setup is running. Try again shortly.", "code": code})
	case errors.Is(err, storagereplacement.ErrSourceOutcomeUnknown):
		message := "Could not confirm whether storage setup succeeded. Check the setup task before replacing the provider."
		if detail, ok := errors.AsType[*storagereplacement.SourceOutcomeError](err); ok {
			message = detail.Message
		}
		writeJSON(w, http.StatusConflict, map[string]string{"error": message, "code": code})
	case errors.Is(err, providerselect.ErrNoTrustedProvider):
		message := "Replacement must retain a provider that meets the configured requirement"
		if errors.Is(err, errReplacementManualProviderAvailable) {
			message = "Could not choose an unused provider that meets the configured requirement. Choose a provider manually."
		}
		writeJSON(w, http.StatusConflict, map[string]string{"error": message, "code": "required_provider_unavailable"})
	case errors.Is(err, providerselect.ErrCandidatesTemporarilyUnavailable):
		writeJSON(w, http.StatusConflict, map[string]string{"error": "No provider is currently available for automatic selection. Refresh providers and try again, or choose a provider manually.", "code": "no_eligible_provider"})
	case errors.Is(err, errApprovalCheckUnavailable):
		s.logger.Warn("api: provider requirement check failed", "error", err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Could not confirm the provider requirement. Try again.", "code": "approval_check_unavailable"})
	case errors.Is(err, errReplacementUnavailable):
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Filecoin storage is unavailable"})
	case errors.Is(err, storagereplacement.ErrInvalidTarget):
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "choose a different provider for this replica",
			"code":  code,
		})
	case errors.Is(err, repository.ErrInvalidInput):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid replacement request"})
	case errors.Is(err, repository.ErrNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
	case errors.Is(err, storagereplacement.ErrActiveReplacement):
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "this replica is already being replaced",
			"code":  code,
		})
	case errors.Is(err, storagereplacement.ErrTargetCreating):
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "the earlier replacement of this replica is still setting up its data set",
			"code":  code,
		})
	case errors.Is(err, storagereplacement.ErrTargetInUse):
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "that provider already stores a replica of this bucket",
			"code":  code,
		})
	case errors.Is(err, storagereplacement.ErrNoEligibleProvider):
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "Could not choose an unused provider. Choose a provider manually.",
			"code":  code,
		})
	case errors.Is(err, storagereplacement.ErrTargetUnavailable):
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "that provider is not currently available for replacement",
			"code":  code,
		})
	case errors.Is(err, storagereplacement.ErrIdempotencyConflict):
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "client_request_id already belongs to a different replacement request",
			"code":  code,
		})
	case errors.Is(err, storagereplacement.ErrSourceNotCurrent):
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "this replica no longer receives writes, so replacing it would change nothing",
			"code":  code,
		})
	case errors.Is(err, storagereplacement.ErrSuperseded):
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "a newer replacement has taken over this replica",
			"code":  code,
		})
	case errors.Is(err, storagereplacement.ErrNotRetryable):
		message := "This replacement cannot be retried in its current state."
		if reason, ok := errors.AsType[*storagereplacement.NotRetryableError](err); ok {
			message = reason.Message
		}
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": message,
			"code":  code,
		})
	case errors.Is(err, storagereplacement.ErrTaskRunning):
		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "replacement work is still running; try again shortly",
			"code":  code,
		})
	case errors.Is(err, repository.ErrConflict):
		writeJSON(w, http.StatusConflict, map[string]string{"error": "replacement state changed; refresh and try again"})
	default:
		s.logger.Error("api: provider replacement failed", "error", err, "bucket", bucketName)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
	}
}

func (s *Server) providerReplacementResponse(ctx context.Context, bucketName string, row *storagereplacement.Replacement) (providerReplacementResponse, error) {
	progresses, err := s.repos.Replacements.ReplacementProgresses(ctx, []int64{row.ID})
	if err != nil {
		return providerReplacementResponse{}, err
	}
	progress, ok := progresses[row.ID]
	if !ok {
		return providerReplacementResponse{}, fmt.Errorf("provider replacement %d progress: %w", row.ID, repository.ErrNotFound)
	}
	attempts, err := s.repos.Replacements.ListTerminationAttempts(ctx, []int64{row.ID})
	if err != nil {
		return providerReplacementResponse{}, err
	}
	return s.providerReplacementResponseWithProgress(ctx, bucketName, row, progress, attempts)
}

func (s *Server) providerReplacementResponseWithProgress(
	ctx context.Context,
	bucketName string,
	row *storagereplacement.Replacement,
	progress storagereplacement.ProgressSnapshot,
	attempts []storagereplacement.TerminationAttempt,
) (providerReplacementResponse, error) {
	source, err := s.repos.Contents.GetDataSetBindingByID(ctx, row.SourceDataSetID)
	if err != nil {
		return providerReplacementResponse{}, err
	}
	target, err := s.repos.Contents.GetDataSetBindingByID(ctx, row.TargetDataSetID)
	if err != nil {
		return providerReplacementResponse{}, err
	}
	var retryTask, retirementTask *model.Task
	if row.Status == storagereplacement.StatusRetiring || row.Status == storagereplacement.StatusCleanupAttention || row.Status == storagereplacement.StatusSuperseded {
		retirementDataSet := source
		if row.Status == storagereplacement.StatusSuperseded {
			retirementDataSet = target
		}
		if retirementDataSet != nil && retirementDataSet.RetirementTaskID != nil {
			retirementTask, err = s.repos.Tasks.GetByID(ctx, *retirementDataSet.RetirementTaskID)
			if err != nil {
				return providerReplacementResponse{}, err
			}
		}
		retryTask = retirementTask
	} else if row.TaskID != nil {
		retryTask, err = s.repos.Tasks.GetByID(ctx, *row.TaskID)
		if err != nil {
			return providerReplacementResponse{}, err
		}
	}
	retryID, retryReason, err := s.inspectTaskRetry(ctx, retryTask)
	if err != nil {
		return providerReplacementResponse{}, err
	}
	identities := s.providerIdentities(ctx, replacementProviderIDs(source, target))
	response := providerReplacementResponse{
		Retryable: retryID != nil, RetryTaskID: retryID, RetryUnavailableReason: retryReason,
		RetryWarning:  taskRetryWarning(retryTask, retryID),
		ID:            row.ID,
		BucketName:    bucketName,
		CopyIndex:     row.CopyIndex,
		Status:        string(row.Status),
		SelectionMode: string(row.SelectionMode),
		Source:        replacementDataSetView(source, identities),
		Target:        replacementDataSetView(target, identities),
		ItemsTotal:    progress.ItemsTotal,
		ItemsCopied:   progress.ItemsCopied,
		Progress: &replacementProgressResponse{
			Scope: "provider_replacement", Phase: string(progress.Phase), SeedingComplete: progress.SeedingComplete,
			ItemsTotal: progress.ItemsTotal, ItemsProcessed: progress.ItemsProcessed,
			ItemsCopied: progress.ItemsCopied, ItemsNoLongerNeeded: progress.ItemsNoLongerNeeded,
			ItemsPending: progress.ItemsPending, ItemsActive: progress.ItemsActive,
			ItemsAttention: progress.ItemsAttention, ItemsRetrying: progress.ItemsRetrying,
			ItemsWaitingSource: progress.ItemsWaitingSource, ItemsFailed: progress.ItemsFailed,
			Percent: progress.Percent,
		},
		LastError:        row.LastError,
		TerminationEpoch: row.TerminationEpoch,
		CreatedAt:        row.CreatedAt,
		UpdatedAt:        row.UpdatedAt,
	}
	response.Source.Termination = replacementTerminationView(row, storagereplacement.TerminationRoleSource, attempts)
	response.Target.Termination = replacementTerminationView(row, storagereplacement.TerminationRoleAbandonedTarget, attempts)
	if progress.NextRetryAt != nil {
		value := progress.NextRetryAt.Format(time.RFC3339)
		response.Progress.NextRetryAt = &value
	}
	if row.WaitReason != nil {
		response.WaitReason = string(*row.WaitReason)
		response.WaitMessage = row.WaitReason.Message()
	}
	if row.FailureReason != nil {
		response.FailureReason = string(*row.FailureReason)
	}
	if retirementTask != nil && retirementTask.Status == model.TaskStatusFailed && retirementTask.SupersededAt == nil {
		response.RetirementAttention = true
		response.LastError = taskLastError(retirementTask.Type, retirementTask.FailureReason, retirementTask.LastError)
		response.WaitReason, response.WaitMessage = "", ""
		response.Progress.Phase = string(storagereplacement.PhaseNone)
		if row.Status != storagereplacement.StatusSuperseded {
			response.Status = string(storagereplacement.StatusCleanupAttention)
		}
	} else if retirementTask != nil &&
		(retirementTask.Status == model.TaskStatusPending || retirementTask.Status == model.TaskStatusRunning) {
		response.LastError = nil
		response.WaitReason, response.WaitMessage = "", ""
		if row.Status == storagereplacement.StatusCleanupAttention {
			response.Status = string(storagereplacement.StatusRetiring)
			response.Progress.Phase = string(storagereplacement.PhaseRetire)
		}
	} else if row.Status == storagereplacement.StatusCleanupAttention || row.Status == storagereplacement.StatusRetiring {
		response.LastError = taskLastError(model.TaskTypeStorageDataSetRetire, nil, row.LastError)
	}
	if progress.FundingWaitMessage != nil && row.Status.Active() && !response.RetirementAttention {
		response.WaitReason = string(storagereplacement.WaitReasonFunding)
		response.WaitMessage = *progress.FundingWaitMessage
		if response.WaitMessage == "" {
			response.WaitMessage = storagereplacement.WaitReasonFunding.Message()
		}
	}
	return response, nil
}

func replacementTerminationView(row *storagereplacement.Replacement, role storagereplacement.TerminationRole, attempts []storagereplacement.TerminationAttempt) *replacementTerminationResponse {
	result := &replacementTerminationResponse{
		TxHash: row.TerminationTxHash, ConfirmedTxHash: row.TerminationConfirmedTxHash,
		ReceiptStatus: row.TerminationReceiptStatus, Epoch: row.TerminationEpoch,
		Attempts: make([]replacementTerminationAttemptResponse, 0),
	}
	attemptNo := row.TerminationAttemptNo
	if role == storagereplacement.TerminationRoleAbandonedTarget {
		result.TxHash, result.ConfirmedTxHash = row.AbandonedTerminationTxHash, row.AbandonedTerminationConfirmedTxHash
		result.ReceiptStatus, result.Epoch = row.AbandonedTerminationReceiptStatus, row.AbandonedTerminationEpoch
		attemptNo = row.AbandonedTerminationAttemptNo
	}
	if attemptNo > 0 {
		result.AttemptNo = new(attemptNo)
	}
	for _, attempt := range attempts {
		if attempt.Role != role {
			continue
		}
		result.Attempts = append(result.Attempts, replacementTerminationAttemptResponse{
			ID: attempt.ID, AttemptNo: attempt.AttemptNo, TaskID: attempt.TaskID, AttemptedAt: attempt.AttemptedAt,
			TxHash: attempt.TxHash, ConfirmedTxHash: attempt.ConfirmedTxHash, ReceiptStatus: attempt.ReceiptStatus, UnsentAt: attempt.UnsentAt,
		})
		if result.AttemptNo == nil || attempt.AttemptNo >= *result.AttemptNo {
			result.AttemptNo = new(attempt.AttemptNo)
			result.TxHash, result.ConfirmedTxHash = attempt.TxHash, attempt.ConfirmedTxHash
			result.ReceiptStatus = attempt.ReceiptStatus
		}
	}
	if result.AttemptNo == nil && result.TxHash == nil && result.ConfirmedTxHash == nil && result.Epoch == nil && len(result.Attempts) == 0 {
		return nil
	}
	return result
}

func replacementProviderIDs(sets ...*model.StorageDataSet) []idtypes.OnChainID {
	ids := make([]idtypes.OnChainID, 0, len(sets))
	for _, set := range sets {
		if set != nil {
			ids = append(ids, set.ProviderID)
		}
	}
	return ids
}

func replacementDataSetView(set *model.StorageDataSet, identities map[string]*providerIdentityResponse) replacementDataSetResponse {
	if set == nil {
		return replacementDataSetResponse{}
	}
	view := replacementDataSetResponse{
		ID:              set.ID,
		Generation:      set.Generation,
		IsCurrent:       set.IsCurrent,
		Status:          string(set.Status),
		ProviderID:      set.ProviderID.String(),
		DataSetID:       onChainIDStringPtr(set.DataSetID),
		TxHash:          set.TxHash,
		ConfirmedTxHash: set.ConfirmedTxHash,
	}
	if identity, ok := identities[set.ProviderID.String()]; ok {
		view.ProviderIdentity = identity
	}
	return view
}

// bucketReplacementResponses returns the bucket's whole replacement history,
// newest first, so the dashboard can show what happened as well as what is
// happening.
func (s *Server) bucketReplacementResponses(ctx context.Context, bucketName string, bucketID int64) []providerReplacementResponse {
	rows, err := s.repos.Replacements.ListForBucket(ctx, bucketID, 50)
	if err != nil {
		s.logger.Error("api: failed to list provider replacements", "error", err, "bucketID", bucketID)
		return nil
	}
	replacementIDs := make([]int64, 0, len(rows))
	for i := range rows {
		replacementIDs = append(replacementIDs, rows[i].ID)
	}
	progresses, err := s.repos.Replacements.ReplacementProgresses(ctx, replacementIDs)
	if err != nil {
		s.logger.Error("api: failed to load provider replacement progress", "error", err, "bucketID", bucketID)
		return nil
	}
	attempts, err := s.repos.Replacements.ListTerminationAttempts(ctx, replacementIDs)
	if err != nil {
		s.logger.Error("api: failed to load termination transactions", "error", err, "bucketID", bucketID)
		return nil
	}
	attemptsByReplacement := make(map[int64][]storagereplacement.TerminationAttempt, len(rows))
	for _, attempt := range attempts {
		attemptsByReplacement[attempt.ReplacementID] = append(attemptsByReplacement[attempt.ReplacementID], attempt)
	}
	out := make([]providerReplacementResponse, 0, len(rows))
	for i := range rows {
		progress, ok := progresses[rows[i].ID]
		if !ok {
			continue
		}
		response, err := s.providerReplacementResponseWithProgress(ctx, bucketName, &rows[i], progress, attemptsByReplacement[rows[i].ID])
		if err != nil {
			s.logger.Error("api: failed to build replacement response", "error", err, "replacementID", rows[i].ID)
			continue
		}
		out = append(out, response)
	}
	return out
}

// replacementSubject resolves the bucket and the replica a replacement acts on,
// writing the response itself when either is missing.
func (s *Server) replacementSubject(
	w http.ResponseWriter,
	ctx context.Context,
	name string,
	dataSetID int64,
) (*model.Bucket, *model.StorageDataSet, bool) {
	bucket, ok := s.replacementBucket(w, ctx, name)
	if !ok {
		return nil, nil, false
	}
	source, ok := s.replacementDataSet(w, ctx, bucket, dataSetID)
	return bucket, source, ok
}

func (s *Server) replacementBucket(w http.ResponseWriter, ctx context.Context, name string) (*model.Bucket, bool) {
	bucket, err := s.repos.Buckets.GetByName(ctx, name)
	if err != nil {
		s.logger.Error("api: failed to load bucket for replacement", "error", err, "bucket", name)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
		return nil, false
	}
	if bucket == nil || !bucket.Status.IsAdminVisible() {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "bucket not found"})
		return nil, false
	}
	return bucket, true
}

func (s *Server) replacementDataSet(w http.ResponseWriter, ctx context.Context, bucket *model.Bucket, dataSetID int64) (*model.StorageDataSet, bool) {
	source, err := s.repos.Contents.GetDataSetBindingByID(ctx, dataSetID)
	if err != nil {
		s.logger.Error("api: failed to load data set for replacement", "error", err, "dataSetID", dataSetID)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
		return nil, false
	}
	if source == nil || source.BucketID != bucket.ID {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "data set not found"})
		return nil, false
	}
	return source, true
}

// replacementProviderResponse is one row of the provider chooser. Ineligible
// providers are included with the reason, so an operator can see why the
// provider they were looking for cannot take this replica.
type replacementProviderResponse struct {
	ProviderID                   string                             `json:"provider_id"`
	ManualSelectable             bool                               `json:"manual_selectable"`
	ManualBlockReason            string                             `json:"manual_block_reason,omitempty"`
	ApprovedFresh                bool                               `json:"approved_fresh"`
	PreviouslyUsed               bool                               `json:"previously_used"`
	CreationRefusedAt            string                             `json:"creation_refused_at,omitempty"`
	ProviderIdentity             *providerIdentityResponse          `json:"provider_identity,omitempty"`
	ProviderProfile              *observability.ProviderProfile     `json:"provider_profile,omitempty"`
	Observation                  *observability.ProviderObservation `json:"observation,omitempty"`
	UploadSpeedTest              *providerUploadSpeedView           `json:"upload_speed_test,omitempty"`
	UploadSpeedTestable          bool                               `json:"upload_speed_testable"`
	UploadSpeedUnavailableReason string                             `json:"upload_speed_unavailable_reason,omitempty"`
}

// handleAPIListDataSetReplacementProviders lists the providers this replica can
// move to. It reports the same eligibility the confirmation enforces, so the
// chooser never offers something the confirmation would reject.
func (s *Server) handleAPIListDataSetReplacementProviders(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !bucketNameRe.MatchString(name) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid bucket name"})
		return
	}
	dataSetID, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || dataSetID <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid data set id"})
		return
	}
	ctx := r.Context()
	bucket, source, ok := s.replacementSubject(w, ctx, name, dataSetID)
	if !ok {
		return
	}
	if _, _, err := s.repos.Replacements.SourceEligibility(ctx, source.ID); err != nil {
		s.writeReplacementError(w, err, name)
		return
	}
	candidates, err := s.replacementProviderCandidates(ctx, bucket, source)
	if err != nil {
		s.writeReplacementError(w, err, name)
		return
	}
	admission, err := s.observability.SelectionAdmission(ctx, s.anchorProviderTier)
	if err != nil {
		s.writeReplacementError(w, fmt.Errorf("%w: %v", errApprovalCheckUnavailable, err), name)
		return
	}
	_, hasTrusted, err := s.repos.ProviderSelectionState(ctx, bucket.ID, source.ID, admission)
	if err != nil {
		s.writeReplacementError(w, err, name)
		return
	}
	for i := range candidates {
		if candidates[i].Eligible && !admission.Satisfied(hasTrusted, candidates[i].ProviderID) {
			candidates[i].Eligible = false
			candidates[i].IneligibleReason = "required_provider_unavailable"
		}
	}

	providerIDs := make([]idtypes.OnChainID, 0, len(candidates))
	for _, candidate := range candidates {
		providerIDs = append(providerIDs, candidate.ProviderID)
	}
	profiles := make(map[string]observability.ProviderProfile, len(candidates))
	for _, candidate := range candidates {
		if candidate.Profile != nil {
			profiles[candidate.ProviderID.String()] = *candidate.Profile
		}
	}
	identities := s.providerIdentitiesFromProfiles(profiles)
	keys := make([]string, 0, len(providerIDs))
	for _, id := range providerIDs {
		keys = append(keys, id.String())
	}
	speedTests, err := s.repos.ProviderUploadSpeed.ListByProviderIDs(ctx, keys)
	if err != nil {
		s.writeReplacementError(w, err, name)
		return
	}
	hashes := make(map[string]string, len(candidates))
	for _, candidate := range candidates {
		var observedServiceURL *string
		if candidate.Observation != nil {
			observedServiceURL = candidate.Observation.Facts.ServiceURL
		}
		if url := uploadSpeedServiceURL(candidate.Profile, observedServiceURL); url != "" {
			hashes[candidate.ProviderID.String()] = providerbenchmark.URLHash(url)
		}
	}
	history := s.uploadSpeedHistory(ctx, hashes)

	providers := make([]replacementProviderResponse, 0, len(candidates))
	for _, candidate := range candidates {
		view := replacementProviderResponse{
			ProviderID:        candidate.ProviderID.String(),
			ManualSelectable:  candidate.Eligible,
			ManualBlockReason: candidate.IneligibleReason,
			ApprovedFresh:     candidate.ApprovedFresh,
			PreviouslyUsed:    candidate.PreviouslyUsed,
			ProviderIdentity:  providerIdentityFromSnapshot(identities, candidate.ProviderID),
			Observation:       candidate.Observation,
			ProviderProfile:   candidate.Profile,
		}
		if candidate.CreationRefusedAt != nil {
			view.CreationRefusedAt = candidate.CreationRefusedAt.UTC().Format(time.RFC3339)
		}
		var test *providerbenchmark.Result
		if row, ok := speedTests[candidate.ProviderID.String()]; ok {
			test = &row
			var observedServiceURL *string
			if candidate.Observation != nil {
				observedServiceURL = candidate.Observation.Facts.ServiceURL
			}
			view.UploadSpeedTest = s.uploadSpeedViewWithRetry(ctx, candidate.ProviderID.String(), row, view.ProviderProfile, observedServiceURL)
			if success, ok := history[candidate.ProviderID.String()]; ok {
				view.UploadSpeedTest.LastSuccess = &success
			}
		}
		view.UploadSpeedTestable, view.UploadSpeedUnavailableReason = uploadSpeedAvailability(candidate.Observation, view.ProviderProfile, test)
		if s.taskService == nil {
			view.UploadSpeedTestable = false
			view.UploadSpeedUnavailableReason = "Upload speed testing is unavailable. Try again."
		}
		providers = append(providers, view)
	}
	writeJSON(w, http.StatusOK, map[string]any{"providers": providers})
}
