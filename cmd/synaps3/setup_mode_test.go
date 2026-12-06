package main

import (
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/config"
)

func TestShouldStartSetupModeAllowsMissingManualCredentials(t *testing.T) {
	cfg := validServeConfig(t)
	cfg.Filecoin.PrivateKey = ""

	for _, want := range []string{"filecoin.private_key"} {
		if !hasServeConfigFieldError(cfg.FieldValidationErrors(), want) {
			t.Fatalf("FieldValidationErrors() missing %q: %#v", want, cfg.FieldValidationErrors())
		}
	}

	if !shouldStartSetupMode(cfg.FieldValidationErrors()) {
		t.Fatal("missing manual credentials should allow setup mode")
	}
}

func TestShouldStartSetupModeRequiresAdminAuthConfig(t *testing.T) {
	cfg := validServeConfig(t)
	cfg.Admin.Auth.PasswordHash = ""

	if shouldStartSetupMode(cfg.FieldValidationErrors()) {
		t.Fatal("missing admin auth config should remain fatal")
	}
}

func TestShouldStartSetupModeAllowsEditableConfigErrors(t *testing.T) {
	cfg := validServeConfig(t)
	cfg.Server.Port = "not-a-port"
	cfg.S3.Region = ""
	cfg.Filecoin.RPCURL = "ftp://example.invalid/rpc"
	cfg.Filecoin.AnchorProviderTier = "unknown"
	cfg.Cache.MaxSizeGB = 0
	cfg.Worker.Tasks.Concurrency = 0
	cfg.Worker.Tasks.PollInterval = 0
	cfg.Worker.Tasks.LeaseDuration = 0
	cfg.Worker.Tasks.RemovalMaxPieces = 0
	cfg.Worker.Tasks.RemovalMaxWait = time.Hour
	cfg.Logging.Level = "verbose"
	cfg.Logging.S3Access.Level = "verbose"

	if !shouldStartSetupMode(cfg.FieldValidationErrors()) {
		t.Fatal("editable config validation errors should allow setup mode")
	}
}

func TestShouldStartSetupModeRejectsManualOnlyErrors(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*config.Config)
	}{
		{
			name: "database driver",
			mutate: func(cfg *config.Config) {
				cfg.Database.Driver = "mysql"
			},
		},
		{
			name: "admin address",
			mutate: func(cfg *config.Config) {
				cfg.Admin.Addr = ""
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validServeConfig(t)
			tt.mutate(cfg)

			if shouldStartSetupMode(cfg.FieldValidationErrors()) {
				t.Fatal("manual-only config errors should remain fatal")
			}
		})
	}
}

func validServeConfig(t *testing.T) *config.Config {
	t.Helper()

	cfg, err := config.DefaultConfig()
	if err != nil {
		t.Fatalf("DefaultConfig: %v", err)
	}
	cfg.Filecoin.PrivateKey = "filecoin-private-key"
	cfg.Database.DSN = "postgres://synaps3:password@127.0.0.1:5432/synaps3?sslmode=disable"
	cfg.Admin.Auth.PasswordHash = "$2a$10$7EqJtq98hPqEX7fNZaFWoOhi6r4aIvJrDWHtqK4V0GaQYe7TzTx6W"
	cfg.Admin.Auth.SessionSecret = "admin-session-secret-with-enough-entropy"
	return cfg
}

func hasServeConfigFieldError(errs []config.FieldError, field string) bool {
	for _, err := range errs {
		if err.Field == field {
			return true
		}
	}
	return false
}
