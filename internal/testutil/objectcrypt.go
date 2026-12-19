package testutil

import "github.com/strahe/synaps3/internal/objectcrypt"

// WalletPrivateKey is the wallet key of test deployments.
const WalletPrivateKey = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"

var objectCrypt = func() *objectcrypt.Service {
	service, err := objectcrypt.New(WalletPrivateKey)
	if err != nil {
		panic(err)
	}
	return service
}()

// ObjectCrypt returns the encryption service of the test wallet.
func ObjectCrypt() *objectcrypt.Service { return objectCrypt }
