package admin

import (
	"context"
	"encoding/json"
	"math"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/strahe/synaps3/internal/config"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/testutil"
)

func walletTestTokens(whole int64) *big.Int {
	return new(big.Int).Mul(big.NewInt(whole), new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil))
}

func walletTestGauge(t *testing.T, gauge prometheus.Gauge) float64 {
	t.Helper()
	var metric dto.Metric
	if err := gauge.Write(&metric); err != nil {
		t.Fatal(err)
	}
	return metric.GetGauge().GetValue()
}

// walletGaugesAtStart is what the wallet gauges report before anything sets
// them.
var walletGaugesAtStart = func() map[string]float64 {
	values := map[string]float64{}
	for name, gauge := range map[string]prometheus.Gauge{
		"fil balance":     WalletFILBalance,
		"usdfc balance":   WalletUSDFCBalance,
		"funds":           PaymentAccountFunds,
		"available funds": PaymentAccountAvailableFunds,
		"spend per day":   PaymentAccountSpendPerDay,
		"runway":          PaymentAccountRunwaySeconds,
	} {
		var metric dto.Metric
		if err := gauge.Write(&metric); err != nil {
			panic(err)
		}
		values[name] = metric.GetGauge().GetValue()
	}
	return values
}()

func TestWalletGaugesReportNoValueBeforeTheWalletIsRead(t *testing.T) {
	for name, value := range walletGaugesAtStart {
		if !math.IsNaN(value) {
			t.Errorf("%s gauge = %v before the wallet was read, want NaN", name, value)
		}
	}
}

func walletTestHealth(t *testing.T, srv *Server) (int, healthResponse) {
	t.Helper()
	rr := httptest.NewRecorder()
	srv.handleHealthz(rr, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	var health healthResponse
	if err := json.NewDecoder(rr.Body).Decode(&health); err != nil {
		t.Fatal(err)
	}
	return rr.Code, health
}

func TestWalletMetricsFeedGaugesAndHealthWarning(t *testing.T) {
	db := testutil.NewTestDB(t)
	lowRunway := int64(10 * 24 * 60 * 60)
	account := &synapse.PaymentAccountInfo{
		Funds: walletTestTokens(5), AvailableFunds: walletTestTokens(2),
		LockupRatePerDay: walletTestTokens(1), RunwaySeconds: &lowRunway,
	}
	wallet := &testutil.MockWalletQuerier{GetWalletInfoFunc: func(context.Context) (*synapse.WalletInfo, error) {
		return &synapse.WalletInfo{
			FILGasBalance: walletTestTokens(3), USDFCWalletBalance: walletTestTokens(7), PaymentAccount: account,
		}, nil
	}}
	srv := newTestServer(":0", db, &stubCache{rootDir: t.TempDir()}, 1<<30, repository.NewRepositories(db), nil, wallet, config.DefaultFilecoinCopies, testLogger())
	sample := func() {
		srv.invalidateWalletCache()
		srv.refreshWalletMetrics(t.Context())
	}

	if code, health := walletTestHealth(t, srv); code != http.StatusOK || health.Status != "ok" {
		t.Fatalf("health before any sample = %d %#v, want 200 ok", code, health)
	}

	sample()
	for name, check := range map[string]struct {
		gauge prometheus.Gauge
		want  float64
	}{
		"fil balance":     {WalletFILBalance, 3},
		"usdfc balance":   {WalletUSDFCBalance, 7},
		"funds":           {PaymentAccountFunds, 5},
		"available funds": {PaymentAccountAvailableFunds, 2},
		"spend per day":   {PaymentAccountSpendPerDay, 1},
		"runway":          {PaymentAccountRunwaySeconds, float64(lowRunway)},
		"success":         {WalletMetricsCollectionSuccess, 1},
	} {
		if got := walletTestGauge(t, check.gauge); got != check.want {
			t.Errorf("%s gauge = %v, want %v", name, got, check.want)
		}
	}
	code, health := walletTestHealth(t, srv)
	if code != http.StatusOK || health.Status != "warning" || len(health.Warnings) != 1 || health.Warnings[0] != "funds: payment runway is under 30 days" {
		t.Fatalf("health with a low runway = %d %#v, want 200 warning", code, health)
	}

	lowAccount := account
	account = nil
	sample()
	if walletTestGauge(t, WalletMetricsCollectionSuccess) != 0 || walletTestGauge(t, PaymentAccountFunds) != 5 {
		t.Fatal("incomplete sample replaced the previous values or reported success")
	}
	if _, health := walletTestHealth(t, srv); health.Status != "warning" {
		t.Fatalf("health after an incomplete sample = %#v, want the last known warning", health)
	}

	expired := int64(0)
	lowAccount.RunwaySeconds = &expired
	account = lowAccount
	sample()
	if _, health := walletTestHealth(t, srv); health.Status != "warning" || health.Warnings[0] != "funds: payment runway has expired" {
		t.Fatalf("health with an expired runway = %#v", health)
	}

	account = &synapse.PaymentAccountInfo{
		Funds: walletTestTokens(5), AvailableFunds: walletTestTokens(5), LockupRatePerDay: big.NewInt(0), NoActiveSpend: true,
	}
	sample()
	if got := walletTestGauge(t, PaymentAccountRunwaySeconds); !math.IsInf(got, 1) {
		t.Fatalf("runway gauge with nothing being paid = %v, want +Inf", got)
	}
	if code, health := walletTestHealth(t, srv); code != http.StatusOK || health.Status != "ok" || len(health.Warnings) != 0 {
		t.Fatalf("health with nothing being paid = %d %#v, want 200 ok", code, health)
	}
}

func TestHealthzStaysUnhealthyWhenItAlsoHasWarnings(t *testing.T) {
	db := testutil.NewTestDB(t)
	srv := newTestServer(":0", db, &stubCache{rootDir: t.TempDir()}, 1<<30, repository.NewRepositories(db), nil, nil, config.DefaultFilecoinCopies, testLogger())
	runway := synapse.ReadinessStatusWarning
	srv.paymentRunway.Store(&runway)
	_ = db.Close()

	code, health := walletTestHealth(t, srv)
	if code != http.StatusServiceUnavailable || health.Status != "unhealthy" || len(health.Warnings) != 1 {
		t.Fatalf("health with an error and a warning = %d %#v, want 503 unhealthy with the warning", code, health)
	}
}
