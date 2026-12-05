package storageremoval

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// verifiedVerifiers maps each PDPVerifier release whose removal scheduling and
// deletion evidence SynapS3 relies on to its limit on removals queued in one
// data set; 0 means the release has no limit.
var verifiedVerifiers = map[string]int{"3.5.0": 2000, "3.6.0": 0}

var ErrVerifierUnverified = errors.New("this SynapS3 version does not support PDPVerifier contract version")

// CheckVerifier returns nil for a verified PDPVerifier release.
func CheckVerifier(version string) error {
	_, err := RemovalQueueLimit(version)
	return err
}

// RemovalQueueLimit returns a verified release's limit on removals queued in
// one data set; 0 means no limit.
func RemovalQueueLimit(version string) (int, error) {
	limit, ok := verifiedVerifiers[strings.TrimSpace(version)]
	if !ok {
		return 0, fmt.Errorf("%w %q; update SynapS3", ErrVerifierUnverified, version)
	}
	return limit, nil
}

// NextSendSet rejects members outside an exposed authorization's exact set.
// An empty previous set represents a batch without an exposed authorization.
func NextSendSet(previous, candidate []int64) ([]int64, error) {
	result := slices.Compact(slices.Sorted(slices.Values(candidate)))
	for _, id := range result {
		if id <= 0 || len(previous) > 0 && !slices.Contains(previous, id) {
			return nil, errors.New("removal send is not a subset of its authorization")
		}
	}
	return result, nil
}

type FailedReceiptClass int

const (
	FailedReceiptInsufficient FailedReceiptClass = iota
	FailedReceiptCollision
	FailedReceiptReverted
)

type ReceiptPiece struct {
	Removed     bool
	Queued      bool
	BlockNumber uint64
}

func ClassifyFailedReceipt(pieces []ReceiptPiece, receiptBlock uint64, receiptStable bool) FailedReceiptClass {
	if !receiptStable || len(pieces) == 0 {
		return FailedReceiptInsufficient
	}
	for _, piece := range pieces {
		if piece.BlockNumber < receiptBlock {
			return FailedReceiptInsufficient
		}
	}
	for _, piece := range pieces {
		if piece.Removed || piece.Queued {
			return FailedReceiptCollision
		}
	}
	return FailedReceiptReverted
}

func ConfirmationTimeoutStart(firstAttempted, workStarted time.Time) time.Time {
	if workStarted.After(firstAttempted) {
		return workStarted
	}
	return firstAttempted
}

func RemovalStalledAfter(period, window time.Duration) time.Duration { return 2*period + window }
