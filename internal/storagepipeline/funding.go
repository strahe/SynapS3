package storagepipeline

import (
	"math/big"
	"strings"

	sdkcosts "github.com/strahe/synapse-go/costs"
)

func UploadFundingWaitMessage(costs *sdkcosts.MultiContextCosts) string {
	var needs []string
	if costs != nil && costs.DepositNeeded != nil && costs.DepositNeeded.Sign() > 0 {
		amount := new(big.Rat).SetFrac(costs.DepositNeeded, big.NewInt(1e18)).FloatString(18)
		amount = strings.TrimSuffix(strings.TrimRight(amount, "0"), ".")
		needs = append(needs, "a deposit of "+amount+" USDFC")
	}
	if costs != nil && costs.NeedsFWSSMaxApproval {
		needs = append(needs, "approval for storage payments")
	}
	if len(needs) == 0 {
		return "Waiting for Filecoin payment funding"
	}
	return "Waiting for " + strings.Join(needs, " and ")
}
