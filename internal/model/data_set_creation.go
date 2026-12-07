package model

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/strahe/synaps3/internal/types"
)

const DataSetCreationRejectionVersion = 2

// DataSetCreationRejection records a provider's refusal of a create request
// that was never submitted to the chain. ServiceURL is the provider's profile
// URL at the time, empty when it had no profile.
type DataSetCreationRejection struct {
	Version         int             `json:"version"`
	StatusCode      int             `json:"status_code"`
	RejectedAt      time.Time       `json:"rejected_at"`
	ClientDataSetID types.OnChainID `json:"client_data_set_id"`
	Payer           common.Address  `json:"payer"`
	ChainID         uint64          `json:"chain_id"`
	RecordKeeper    common.Address  `json:"record_keeper"`
	ServiceURL      string          `json:"service_url,omitempty"`
}

func (r DataSetCreationRejection) Valid() bool {
	refused := r.StatusCode == http.StatusBadRequest || r.StatusCode == http.StatusUnauthorized || r.StatusCode == http.StatusForbidden
	return r.Version == DataSetCreationRejectionVersion && refused && !r.RejectedAt.IsZero() &&
		!r.ClientDataSetID.IsZero() && r.Payer != (common.Address{}) && r.ChainID != 0 && r.RecordKeeper != (common.Address{})
}

// CreationRejectionEvidence returns the refusal recorded for the generation's
// own create request, or nil when it has none.
func (d *StorageDataSet) CreationRejectionEvidence() *DataSetCreationRejection {
	if len(d.CreationRejection) == 0 || d.ClientDataSetID == nil {
		return nil
	}
	var evidence DataSetCreationRejection
	if json.Unmarshal(d.CreationRejection, &evidence) != nil || !evidence.Valid() || !evidence.ClientDataSetID.Equal(*d.ClientDataSetID) {
		return nil
	}
	return &evidence
}

// RefusedBeforeCreation reports a retired generation whose provider refused
// to create its data set and never submitted a request for it, so the
// provider never stored anything for it.
func (d *StorageDataSet) RefusedBeforeCreation() bool {
	return d.Status == StorageDataSetStatusRetired && d.DataSetID == nil &&
		d.TxHash == nil && d.ConfirmedTxHash == nil && d.CreateStatusURL == nil && d.CreationRejectionEvidence() != nil
}
