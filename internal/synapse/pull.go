package synapse

import (
	"context"
	"fmt"
	"strings"

	"github.com/ipfs/go-cid"
	"github.com/strahe/synapse-go/pdp"
	"github.com/strahe/synapse-go/storage"
)

// ReplayAcceptedPull repeats the original public POST once. Curio may admit
// new work if it no longer has the accepted request.
func (c *dataSetTargetAdapter) ReplayAcceptedPull(ctx context.Context, pieceCID cid.Cid, sourceURL string, extraData []byte) (storage.PullStatus, error) {
	mode := strings.TrimSpace(c.dataSet.DataSetMetadata()["read"])
	if mode != "" && !strings.EqualFold(mode, string(storage.ReadPublic)) {
		return "", fmt.Errorf("%w: pull replay requires a public data set", storage.ErrAuthorization)
	}
	client := c.providerHTTP
	if client == nil {
		client = NewProviderHTTPClient(defaultPDPStatusTimeout, false)
	}
	provider, err := pdp.New(c.ServiceURL(), pdp.WithHTTPClient(client), pdp.WithMaxRetries(0))
	if err != nil {
		return "", err
	}
	id := c.dataSet.DataSetID()
	result, err := provider.PullPieces(ctx, pdp.PullRequest{
		RecordKeeper: c.ContextIdentity().RecordKeeper,
		DataSetID:    &id,
		ReadMode:     pdp.ReadPublic,
		Pieces:       []pdp.PullPieceInput{{PieceCID: pieceCID, SourceURL: sourceURL}},
		ExtraData:    extraData,
	})
	if err != nil {
		return "", NormalizeProviderOperationError(ctx, err)
	}
	if len(result.Pieces) > 1 {
		return "", fmt.Errorf("%w: duplicate pull piece", pdp.ErrInvalidStatus)
	}
	return storage.PullStatus(result.Status), nil
}
