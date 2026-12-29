package task_test

import (
	"bytes"
	"context"
	"errors"
	"math/big"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/storagecommit"
	"github.com/strahe/synaps3/internal/storagepipeline"
	"github.com/strahe/synaps3/internal/synapse"
	sdkcosts "github.com/strahe/synapse-go/costs"
	"github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
)

func TestCommitFundingPricesTheMembersThatFitAndAllowsDeletion(t *testing.T) {
	ctx := t.Context()
	f := newRegistrationFixture(t, 4, nil, time.Hour)
	f.provider.maxSigned = 2
	requestID, taskID := f.collect(t)
	if _, err := f.runtime.repos.Contents.RequestCommitSeal(ctx, requestID); err != nil {
		t.Fatal(err)
	}
	row, err := f.runtime.repos.Tasks.GetByID(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	var quotes [][]uint64
	f.runtime.storage.PrepareBatchFunc = func(_ context.Context, sizes []uint64, target synapse.StorageTarget) (*sdkcosts.MultiContextCosts, error) {
		if target != f.provider.target {
			t.Errorf("unexpected batch target %v", target)
		}
		quotes = append(quotes, sizes)
		if len(sizes) > 1 {
			return &sdkcosts.MultiContextCosts{DepositNeeded: big.NewInt(125_000_000_000_000_000)}, nil
		}
		return &sdkcosts.MultiContextCosts{Ready: true}, nil
	}
	row = runOneStorageTask(t, f.runtime, row, model.TaskStatusPending)
	if len(quotes) != 1 || !slices.Equal(quotes[0], []uint64{128, 128}) || row.WaitReason == nil || *row.WaitReason != "funding" ||
		row.RetryCount != 0 || len(row.Checkpoint) != 0 || row.StatusMessage == nil || !strings.Contains(*row.StatusMessage, "0.125 USDFC") {
		t.Fatalf("manual seal: %s, quotes=%v", describeTask(row), quotes)
	}
	request := f.request(t, requestID)
	if sends, _ := f.provider.sent(); len(sends) != 0 || request.Status != storagecommit.RequestStatusCollecting ||
		request.SealRequestedAt == nil || request.SealedAt != nil || request.ExtraDataHex != nil {
		t.Fatalf("unfunded batch = %+v, sends=%v", request, sends)
	}
	version, err := f.runtime.repos.Objects.GetCurrentVersionByBucketAndKey(ctx, f.dataSet.BucketID, "object-0")
	if err != nil || version == nil {
		t.Fatalf("get version = %v, %v", version, err)
	}
	if _, err := f.runtime.repos.Objects.DeleteObjectVersionPermanently(ctx, repository.DeleteObjectVersionInput{
		BucketID: version.BucketID, Key: version.Key, VersionID: version.VersionID,
	}); err != nil {
		t.Fatal(err)
	}
	wakeTask(t, f.runtime, taskID)
	row = runOneStorageTask(t, f.runtime, row, model.TaskStatusPending)
	sends, _ := f.provider.sent()
	if len(quotes) != 2 || !slices.Equal(quotes[1], []uint64{128}) || len(sends) != 1 || len(sends[0]) != 1 ||
		sends[0][0].String() != f.pieceCID(t, f.copies[1]) {
		t.Fatalf("after deletion: quotes=%v, sends=%v", quotes, sends)
	}
	wakeTask(t, f.runtime, taskID)
	runOneStorageTask(t, f.runtime, row, model.TaskStatusCompleted)
	if len(quotes) != 2 {
		t.Fatalf("confirmation repriced a submitted request: %v", quotes)
	}
}

func TestReadyCommitRechecksFundingAfterNonceAndWritableChecks(t *testing.T) {
	for _, landed := range []bool{false, true} {
		name := "piece expired while waiting for approval"
		if landed {
			name = "late confirmation"
		}
		t.Run(name, func(t *testing.T) {
			parked := &droppedPieces{missing: map[string]bool{}}
			f := newRegistrationFixture(t, 2, parked, 0)
			f.provider.script = []sendOutcome{sendRefuse, sendRefuse}
			requestID, taskID := f.collect(t)
			row, err := f.runtime.repos.Tasks.GetByID(t.Context(), taskID)
			if err != nil {
				t.Fatal(err)
			}
			row = runOneStorageTask(t, f.runtime, row, model.TaskStatusPending)
			original := f.request(t, requestID)
			checkpoint := row.Checkpoint
			if original.Status != storagecommit.RequestStatusReady || original.ExtraDataHex == nil || original.FirstSentAt == nil {
				t.Fatalf("refused batch = %+v", original)
			}
			nonceReads := f.provider.nonces.Reads()
			var quotes, writable int
			f.provider.target.CheckWritableFunc = func(context.Context) error {
				writable++
				return nil
			}
			f.runtime.storage.PrepareBatchFunc = func(_ context.Context, sizes []uint64, _ synapse.StorageTarget) (*sdkcosts.MultiContextCosts, error) {
				quotes++
				if f.provider.nonces.Reads()-nonceReads != quotes || writable != quotes || !slices.Equal(sizes, []uint64{128, 128}) {
					t.Errorf("quote %d: sizes=%v, nonce reads=%d, writable checks=%d", quotes, sizes, f.provider.nonces.Reads()-nonceReads, writable)
				}
				return &sdkcosts.MultiContextCosts{NeedsFWSSMaxApproval: quotes == 1, Ready: quotes > 1}, nil
			}
			f.retryRefusedNow(t, requestID, taskID)
			row = runOneStorageTask(t, f.runtime, row, model.TaskStatusPending)
			waiting := f.request(t, requestID)
			sends, extras := f.provider.sent()
			if quotes != 1 || len(sends) != 1 || row.RetryCount != 1 || row.WaitReason == nil || *row.WaitReason != "funding" ||
				row.StatusMessage == nil || !strings.Contains(*row.StatusMessage, "approval") || !bytes.Equal(row.Checkpoint, checkpoint) ||
				waiting.Status != storagecommit.RequestStatusReady || waiting.ExtraDataHex == nil || *waiting.ExtraDataHex != *original.ExtraDataHex ||
				waiting.FirstSentAt == nil || !waiting.FirstSentAt.Equal(*original.FirstSentAt) || waiting.Refusals != original.Refusals {
				t.Fatalf("approval wait: %s, batch=%+v, quotes=%d, sends=%v", describeTask(row), waiting, quotes, sends)
			}
			if landed {
				f.provider.nonces.ConsumeRequest(extras[0], f.provider.dataSet, sdktypes.NewBigInt(100), sends[0])
			} else {
				parked.drop(sends[0][0].String())
				wakeTask(t, f.runtime, taskID)
				row = runOneStorageTask(t, f.runtime, row, model.TaskStatusPending)
				member := loadCopy(t, f.runtime, f.copies[0].ID)
				if member.Status != model.StorageCopyStatusPending || member.ActiveTaskID == nil || member.CommitPosition == nil || *member.CommitPosition != 0 {
					t.Fatalf("expired member did not return to transfer at its original position: %+v", member)
				}
				parked.restore(sends[0][0].String())
				f.finishTransfer(t, f.copies[0])
				f.retryRefusedNow(t, requestID, taskID)
				row = runOneStorageTask(t, f.runtime, row, model.TaskStatusPending)
			}
			wakeTask(t, f.runtime, taskID)
			runOneStorageTask(t, f.runtime, row, model.TaskStatusCompleted)
			sends, extras = f.provider.sent()
			want := 3
			if landed {
				want = 1
			}
			if quotes != want || len(sends) != want || !sameSends(sends, extras) || f.request(t, requestID).Status != storagecommit.RequestStatusConfirmed {
				t.Fatalf("recovered batch: quotes=%d, sends=%v, want %d", quotes, sends, want)
			}
		})
	}
}

func TestCommitFundingErrorsDoNotBecomeFundingWaits(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		status model.TaskStatus
		reason string
	}{
		{"rail unavailable", errors.New("rail unavailable"), model.TaskStatusPending, ""},
		{"missing estimate", nil, model.TaskStatusPending, ""},
		{"conflicting binding", storage.ErrDataSetCorrelationConflict, model.TaskStatusFailed, "dataset_correlation_conflict"},
		{"changed wallet", storagepipeline.ErrExecutionIdentityChanged, model.TaskStatusFailed, "storage_identity_changed"},
		{"ended payments", &storage.DataSetPDPPaymentTerminatedError{PDPEndEpoch: 100}, model.TaskStatusCompleted, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRegistrationFixture(t, 1, nil, 0)
			f.runtime.storage.PrepareBatchFunc = func(context.Context, []uint64, synapse.StorageTarget) (*sdkcosts.MultiContextCosts, error) {
				return nil, tc.err
			}
			requestID, taskID := f.collect(t)
			row, err := f.runtime.repos.Tasks.GetByID(t.Context(), taskID)
			if err != nil {
				t.Fatal(err)
			}
			row = runOneStorageTask(t, f.runtime, row, tc.status)
			request := f.request(t, requestID)
			if sends, _ := f.provider.sent(); len(sends) != 0 || row.WaitReason != nil || request.ExtraDataHex != nil {
				t.Fatalf("unexpected submission or wait: %s, batch=%+v, sends=%v", describeTask(row), request, sends)
			}
			if tc.reason != "" && (row.FailureReason == nil || *row.FailureReason != tc.reason) {
				t.Fatalf("failure reason = %v, want %s", row.FailureReason, tc.reason)
			}
			if tc.status == model.TaskStatusPending && (row.RetryCount != 1 || row.LastError == nil) {
				t.Fatalf("missing quote retry: %s", describeTask(row))
			}
			if tc.status == model.TaskStatusCompleted {
				const want = "Could not submit the batch. Data set payments ended."
				member := loadCopy(t, f.runtime, f.copies[0].ID)
				if request.Status != storagecommit.RequestStatusAbandoned || derefTaskField(request.LastError) != want ||
					derefTaskField(member.LastError) != want || derefTaskField(row.StatusMessage) != want {
					t.Fatalf("ended payments: batch=%+v, copy=%+v, task=%s", request, member, describeTask(row))
				}
			}
		})
	}
}
