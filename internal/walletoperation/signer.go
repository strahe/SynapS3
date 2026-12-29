package walletoperation

import (
	"encoding/hex"
	"errors"
	"strings"

	"github.com/strahe/synapse-go/signer"
)

// NewStorageSigner loads the configured wallet for storage authorizations.
func NewStorageSigner(privateKey string) (signer.StorageSigner, error) {
	raw, err := hex.DecodeString(strings.TrimPrefix(strings.TrimSpace(privateKey), "0x"))
	defer clear(raw)
	if err != nil || len(raw) != 32 {
		return nil, errors.New("expected a 32-byte hex wallet key")
	}
	return signer.NewSecp256k1SignerFromBytes(raw)
}
