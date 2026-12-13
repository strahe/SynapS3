package config

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// validConfig returns a Config that passes Validate().
func validConfig() *Config {
	cfg, err := DefaultConfig()
	if err != nil {
		panic(err)
	}
	cfg.Filecoin.PrivateKey = "filecoin-private-key"
	cfg.Database.DSN = "postgres://synaps3:password@127.0.0.1:5432/synaps3?sslmode=disable"
	cfg.Admin.Auth.PasswordHash = "$2a$10$7EqJtq98hPqEX7fNZaFWoOhi6r4aIvJrDWHtqK4V0GaQYe7TzTx6W"
	cfg.Admin.Auth.SessionSecret = "admin-session-secret-with-enough-entropy"
	return cfg
}

func TestValidate_DefaultConfig(t *testing.T) {
	cfg := validConfig()
	if cfg.Worker.Tasks.Concurrency != 12 || cfg.Worker.Tasks.UploadConcurrency != 4 {
		t.Fatalf("default task concurrency = %d/%d, want 12/4", cfg.Worker.Tasks.Concurrency, cfg.Worker.Tasks.UploadConcurrency)
	}
	if cfg.Cache.EvictionPolicy != "lru" ||
		cfg.Cache.LRUHighWatermarkPercent != 80 ||
		cfg.Cache.LRULowWatermarkPercent != 50 {
		t.Fatalf("default cache config = %#v, want lru with 80/50 watermarks", cfg.Cache)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid config, got: %v", err)
	}
	if cfg.Filecoin.UploadSpeedTest.AutoScope != "trusted" || cfg.Filecoin.UploadSpeedTest.RetestInterval != 0 {
		t.Fatalf("default speed test config = %#v, want trusted with periodic tests disabled", cfg.Filecoin.UploadSpeedTest)
	}
}

func TestLoadAdminTrustedProxiesFromConfigAndEnv(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(path, []byte(`
[filecoin]
private_key = "filecoin-private-key"

[database]
dsn = "file://`+filepath.ToSlash(filepath.Join(dir, "synaps3.db"))+`"

[cache]
dir = "`+filepath.ToSlash(filepath.Join(dir, "cache"))+`"

[admin]
trusted_proxies = ["10.0.0.0/24", "127.0.0.1"]

[admin.auth]
password_hash = "$2a$10$7EqJtq98hPqEX7fNZaFWoOhi6r4aIvJrDWHtqK4V0GaQYe7TzTx6W"
session_secret = "admin-session-secret-with-enough-entropy"
`), 0o600); err != nil {
		t.Fatalf("WriteFile config: %v", err)
	}
	t.Setenv("SYNAPS3_ADMIN_TRUSTED_PROXIES", "192.0.2.0/24, 198.51.100.7 ")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	want := []string{"192.0.2.0/24", "198.51.100.7"}
	if strings.Join(cfg.Admin.TrustedProxies, ",") != strings.Join(want, ",") {
		t.Fatalf("Admin.TrustedProxies = %#v, want %#v", cfg.Admin.TrustedProxies, want)
	}
}

func TestValidateAdminTrustedProxies(t *testing.T) {
	cfg := validConfig()
	cfg.Admin.TrustedProxies = []string{"10.0.0.0/24", "127.0.0.1"}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() valid trusted proxies error = %v", err)
	}

	cfg.Admin.TrustedProxies = []string{"not-an-ip"}
	err := cfg.Validate()
	if err == nil || !strings.Contains(err.Error(), "admin.trusted_proxies") {
		t.Fatalf("Validate() error = %v, want admin.trusted_proxies error", err)
	}
}

func TestDefaultFilecoinRPCURLsReturnsKnownNetworkCopy(t *testing.T) {
	defaults := DefaultFilecoinRPCURLs()
	if defaults["calibration"] != "https://api.calibration.node.glif.io/rpc/v1" {
		t.Fatalf("calibration rpc = %q", defaults["calibration"])
	}
	if defaults["mainnet"] != "https://api.node.glif.io/rpc/v1" {
		t.Fatalf("mainnet rpc = %q", defaults["mainnet"])
	}

	defaults["mainnet"] = "https://mutated.example.invalid"
	got, ok := DefaultFilecoinRPCURL(" Mainnet ")
	if !ok {
		t.Fatal("DefaultFilecoinRPCURL(Mainnet) ok = false, want true")
	}
	if got != "https://api.node.glif.io/rpc/v1" {
		t.Fatalf("mainnet rpc after caller mutation = %q", got)
	}
}

func TestValidate_TLS_MissingCert(t *testing.T) {
	cfg := validConfig()
	cfg.Server.TLS.Enabled = true
	cfg.Server.TLS.KeyFile = "/path/to/key.pem"

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for missing cert_file")
	}
	if !strings.Contains(err.Error(), "cert_file") {
		t.Fatalf("expected cert_file error, got: %v", err)
	}
}

func TestValidate_TLS_MissingKey(t *testing.T) {
	cfg := validConfig()
	cfg.Server.TLS.Enabled = true
	cfg.Server.TLS.CertFile = "/path/to/cert.pem"

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for missing key_file")
	}
	if !strings.Contains(err.Error(), "key_file") {
		t.Fatalf("expected key_file error, got: %v", err)
	}
}

func TestValidate_InvalidEvictionPolicy(t *testing.T) {
	cfg := validConfig()
	cfg.Cache.EvictionPolicy = "random"

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for invalid eviction policy")
	}
	if !strings.Contains(err.Error(), "eviction_policy") {
		t.Fatalf("expected eviction_policy error, got: %v", err)
	}
}

func TestValidate_InvalidDriver(t *testing.T) {
	cfg := validConfig()
	cfg.Database.Driver = "mysql"

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for invalid driver")
	}
	if !strings.Contains(err.Error(), "database.driver must be postgres") {
		t.Fatalf("expected database.driver error, got: %v", err)
	}
}

func TestValidate_MaxOpenConns_Zero(t *testing.T) {
	cfg := validConfig()
	cfg.Database.MaxOpenConns = 0

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for MaxOpenConns=0")
	}
	if !strings.Contains(err.Error(), "max_open_conns") {
		t.Fatalf("expected max_open_conns error, got: %v", err)
	}
}

func TestValidate_EmptyFilecoinPrivateKey(t *testing.T) {
	cfg := validConfig()
	cfg.Filecoin.PrivateKey = ""

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for empty filecoin private_key")
	}
	if !strings.Contains(err.Error(), "filecoin.private_key") {
		t.Fatalf("expected filecoin.private_key error, got: %v", err)
	}
}

func TestValidate_InvalidNetwork(t *testing.T) {
	cfg := validConfig()
	cfg.Filecoin.Network = "devnet"

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for invalid network")
	}
	if !strings.Contains(err.Error(), "filecoin.network") {
		t.Fatalf("expected filecoin.network error, got: %v", err)
	}
}

func TestValidate_WorkerConcurrency(t *testing.T) {
	for _, tt := range []struct {
		name        string
		concurrency int
		upload      int
		field       string
	}{
		{name: "global zero", concurrency: 0, upload: 4, field: "worker.tasks.concurrency"},
		{name: "global negative", concurrency: -1, upload: 4, field: "worker.tasks.concurrency"},
		{name: "upload zero", concurrency: 12, upload: 0, field: "worker.tasks.upload_concurrency"},
		{name: "upload negative", concurrency: 12, upload: -1, field: "worker.tasks.upload_concurrency"},
		{name: "upload above global", concurrency: 2, upload: 4},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			cfg.Worker.Tasks.Concurrency = tt.concurrency
			cfg.Worker.Tasks.UploadConcurrency = tt.upload
			err := cfg.Validate()
			if tt.field == "" {
				if err != nil {
					t.Fatalf("expected valid concurrency, got: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.field) {
				t.Fatalf("expected %s error, got: %v", tt.field, err)
			}
		})
	}
}

func TestValidate_WorkerPollInterval_Zero(t *testing.T) {
	cfg := validConfig()
	cfg.Worker.Tasks.PollInterval = 0

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for poll_interval=0")
	}
	if !strings.Contains(err.Error(), "poll_interval") {
		t.Fatalf("expected poll_interval error, got: %v", err)
	}
}

func TestValidate_FilecoinDefaultCopiesZero(t *testing.T) {
	cfg := validConfig()
	cfg.Filecoin.DefaultCopies = 0

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for filecoin default_copies=0")
	}
	if !strings.Contains(err.Error(), "filecoin.default_copies") {
		t.Fatalf("expected filecoin.default_copies error, got: %v", err)
	}
}

func TestValidate_FilecoinDefaultCopiesTooHigh(t *testing.T) {
	cfg := validConfig()
	cfg.Filecoin.DefaultCopies = 9

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for filecoin default_copies=9")
	}
	if !strings.Contains(err.Error(), "filecoin.default_copies") {
		t.Fatalf("expected filecoin.default_copies error, got: %v", err)
	}
}

func TestValidate_EditableSettingsFields(t *testing.T) {
	tests := []struct {
		name   string
		field  string
		mutate func(*Config)
	}{
		{
			name: "provider requirement", field: "filecoin.anchor_provider_tier",
			mutate: func(cfg *Config) { cfg.Filecoin.AnchorProviderTier = "any" },
		},
		{
			name: "speed test scope", field: "filecoin.upload_speed_test.auto_scope",
			mutate: func(cfg *Config) { cfg.Filecoin.UploadSpeedTest.AutoScope = "none" },
		},
		{
			name: "negative speed test interval", field: "filecoin.upload_speed_test.retest_interval",
			mutate: func(cfg *Config) { cfg.Filecoin.UploadSpeedTest.RetestInterval = -time.Second },
		},
		{
			name:  "server port",
			field: "server.port",
			mutate: func(cfg *Config) {
				cfg.Server.Port = "not-a-port"
			},
		},
		{
			name:  "s3 region",
			field: "s3.region",
			mutate: func(cfg *Config) {
				cfg.S3.Region = ""
			},
		},
		{
			name: "max buckets per user", field: "s3.max_buckets_per_user",
			mutate: func(cfg *Config) { cfg.S3.MaxBucketsPerUser = 0 },
		},
		{
			name:  "filecoin rpc url",
			field: "filecoin.rpc_url",
			mutate: func(cfg *Config) {
				cfg.Filecoin.RPCURL = "ftp://example.invalid/rpc"
			},
		},
		{
			name: "worker removal max pieces", field: "worker.tasks.removal_max_pieces",
			mutate: func(cfg *Config) { cfg.Worker.Tasks.RemovalMaxPieces = MaxRemovalMaxPieces + 1 },
		},
		{
			name: "worker removal pieces zero", field: "worker.tasks.removal_max_pieces",
			mutate: func(cfg *Config) { cfg.Worker.Tasks.RemovalMaxPieces = 0 },
		},
		{
			name: "worker removal max wait negative", field: "worker.tasks.removal_max_wait",
			mutate: func(cfg *Config) { cfg.Worker.Tasks.RemovalMaxWait = -time.Second },
		},
		{
			name: "worker removal max wait", field: "worker.tasks.removal_max_wait",
			mutate: func(cfg *Config) { cfg.Worker.Tasks.RemovalMaxWait = MaxRemovalMaxWait + time.Second },
		},
		{
			name:  "worker commit max pieces",
			field: "worker.tasks.commit_max_pieces",
			mutate: func(cfg *Config) {
				cfg.Worker.Tasks.CommitMaxPieces = MaxCommitMaxPieces + 1
			},
		},
		{
			name:  "worker commit max wait negative",
			field: "worker.tasks.commit_max_wait",
			mutate: func(cfg *Config) {
				cfg.Worker.Tasks.CommitMaxWait = -time.Second
			},
		},
		{
			name:  "worker commit max wait",
			field: "worker.tasks.commit_max_wait",
			mutate: func(cfg *Config) {
				cfg.Worker.Tasks.CommitMaxWait = MaxCommitMaxWait + time.Second
			},
		},
		{
			name:  "worker commit backlog below registration size",
			field: "worker.tasks.commit_max_backlog",
			mutate: func(cfg *Config) {
				cfg.Worker.Tasks.CommitMaxBacklog = cfg.Worker.Tasks.CommitMaxPieces - 1
			},
		},
		{
			name:  "filecoin default copies",
			field: "filecoin.default_copies",
			mutate: func(cfg *Config) {
				cfg.Filecoin.DefaultCopies = 0
			},
		},
		{
			name:  "filecoin observability interval",
			field: "filecoin.observability.interval",
			mutate: func(cfg *Config) {
				cfg.Filecoin.Observability.Interval = 0
			},
		},
		{
			name:  "filecoin observability timeout",
			field: "filecoin.observability.timeout",
			mutate: func(cfg *Config) {
				cfg.Filecoin.Observability.Timeout = 0
			},
		},
		{
			name:  "filecoin observability concurrency",
			field: "filecoin.observability.concurrency",
			mutate: func(cfg *Config) {
				cfg.Filecoin.Observability.Concurrency = 0
			},
		},
		{
			name:  "logging level",
			field: "logging.level",
			mutate: func(cfg *Config) {
				cfg.Logging.Level = "verbose"
			},
		},
		{
			name:  "logging format",
			field: "logging.format",
			mutate: func(cfg *Config) {
				cfg.Logging.Format = "xml"
			},
		},
		{
			name:  "s3 access logging level",
			field: "logging.s3_access.level",
			mutate: func(cfg *Config) {
				cfg.Logging.S3Access.Level = "verbose"
			},
		},
		{
			name:  "admin auth username",
			field: "admin.auth.username",
			mutate: func(cfg *Config) {
				cfg.Admin.Auth.Username = ""
			},
		},
		{
			name:  "admin auth password hash",
			field: "admin.auth.password_hash",
			mutate: func(cfg *Config) {
				cfg.Admin.Auth.PasswordHash = ""
			},
		},
		{
			name:  "admin auth password hash format",
			field: "admin.auth.password_hash",
			mutate: func(cfg *Config) {
				cfg.Admin.Auth.PasswordHash = "not-a-bcrypt-hash"
			},
		},
		{
			name:  "admin auth session secret",
			field: "admin.auth.session_secret",
			mutate: func(cfg *Config) {
				cfg.Admin.Auth.SessionSecret = ""
			},
		},
		{
			name:  "admin auth session ttl",
			field: "admin.auth.session_ttl",
			mutate: func(cfg *Config) {
				cfg.Admin.Auth.SessionTTL = 0
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			tt.mutate(cfg)

			if !hasConfigFieldError(cfg.FieldValidationErrors(), tt.field) {
				t.Fatalf("FieldValidationErrors() missing %q: %#v", tt.field, cfg.FieldValidationErrors())
			}
		})
	}
}

func TestValidate_MultipleErrors(t *testing.T) {
	cfg := validConfig()
	cfg.Database.Driver = "mysql"
	cfg.Database.MaxOpenConns = 0
	cfg.S3.Region = ""
	cfg.Filecoin.Network = "devnet"

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected multiple errors")
	}

	msg := err.Error()
	for _, want := range []string{"database.driver", "max_open_conns", "s3.region", "filecoin.network"} {
		if !strings.Contains(msg, want) {
			t.Errorf("expected error to mention %q, got: %v", want, msg)
		}
	}
}

func TestLoad_DefaultConfig(t *testing.T) {
	home := t.TempDir()
	withUserHomeDir(t, home)

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load('') failed: %v", err)
	}

	def, err := DefaultConfig()
	if err != nil {
		t.Fatalf("DefaultConfig() failed: %v", err)
	}
	if cfg.Server.Port != def.Server.Port {
		t.Errorf("Server.Port = %q, want %q", cfg.Server.Port, def.Server.Port)
	}
	if cfg.Database.Driver != def.Database.Driver {
		t.Errorf("Database.Driver = %q, want %q", cfg.Database.Driver, def.Database.Driver)
	}
	if cfg.Cache.MaxSizeGB != def.Cache.MaxSizeGB {
		t.Errorf("Cache.MaxSizeGB = %d, want %d", cfg.Cache.MaxSizeGB, def.Cache.MaxSizeGB)
	}
	if cfg.Worker.Tasks.Concurrency != def.Worker.Tasks.Concurrency {
		t.Errorf("Worker.Tasks.Concurrency = %d, want %d", cfg.Worker.Tasks.Concurrency, def.Worker.Tasks.Concurrency)
	}
	if cfg.Worker.Tasks.PollInterval != def.Worker.Tasks.PollInterval {
		t.Errorf("Worker.Tasks.PollInterval = %s, want %s", cfg.Worker.Tasks.PollInterval, def.Worker.Tasks.PollInterval)
	}
	if cfg.Worker.Tasks.CommitMaxWait != 30*time.Minute {
		t.Errorf("Worker.Tasks.CommitMaxWait = %s, want 30m", cfg.Worker.Tasks.CommitMaxWait)
	}
	if cfg.Worker.Tasks.CommitSealOnCachePressure {
		t.Error("cache pressure sealing must default to disabled")
	}
	if cfg.Filecoin.DefaultCopies != 3 {
		t.Errorf("Filecoin.DefaultCopies = %d, want 3", cfg.Filecoin.DefaultCopies)
	}
	if cfg.Filecoin.AnchorProviderTier != "approved" {
		t.Errorf("Filecoin.AnchorProviderTier = %q, want approved", cfg.Filecoin.AnchorProviderTier)
	}
	if cfg.Filecoin.Observability.Interval != 5*time.Minute {
		t.Errorf("Filecoin.Observability.Interval = %s, want 5m", cfg.Filecoin.Observability.Interval)
	}
	if cfg.Filecoin.Observability.Timeout != 5*time.Second {
		t.Errorf("Filecoin.Observability.Timeout = %s, want 5s", cfg.Filecoin.Observability.Timeout)
	}
	if cfg.Filecoin.Observability.Concurrency != 8 {
		t.Errorf("Filecoin.Observability.Concurrency = %d, want 8", cfg.Filecoin.Observability.Concurrency)
	}
	if cfg.Logging.Format != "text" {
		t.Errorf("Logging.Format = %q, want text", cfg.Logging.Format)
	}
	if !cfg.Logging.S3Access.Enabled {
		t.Error("Logging.S3Access.Enabled = false, want true")
	}
	if cfg.Logging.S3Access.Level != "info" {
		t.Errorf("Logging.S3Access.Level = %q, want info", cfg.Logging.S3Access.Level)
	}

	wantAppDir := filepath.Join(home, ".synaps3")
	if cfg.Database.Driver != "postgres" || cfg.Database.DSN != "" {
		t.Errorf("Database = %q %q, want postgres without a default DSN", cfg.Database.Driver, cfg.Database.DSN)
	}
	if cfg.Cache.Dir != filepath.Join(wantAppDir, "cache") {
		t.Errorf("Cache.Dir = %q, want %q", cfg.Cache.Dir, filepath.Join(wantAppDir, "cache"))
	}
}

func TestLoad_CommitMaxWait(t *testing.T) {
	withUserHomeDir(t, t.TempDir())
	for _, source := range []string{"toml", "env"} {
		for _, tt := range []struct {
			value string
			want  time.Duration
		}{
			{"0s", 0},
			{"30s", 30 * time.Second},
			{"30m", 30 * time.Minute},
		} {
			t.Run(source+"/"+tt.value, func(t *testing.T) {
				var path string
				if source == "env" {
					t.Setenv("SYNAPS3_WORKER_TASKS_COMMIT_MAX_WAIT", tt.value)
				} else {
					path = filepath.Join(t.TempDir(), "config.toml")
					data := []byte("[worker.tasks]\ncommit_max_wait = " + strconv.Quote(tt.value) + "\n")
					if err := os.WriteFile(path, data, 0o600); err != nil {
						t.Fatalf("write config: %v", err)
					}
				}
				cfg, err := Load(path)
				if err != nil {
					t.Fatalf("Load: %v", err)
				}
				if cfg.Worker.Tasks.CommitMaxWait != tt.want {
					t.Fatalf("CommitMaxWait = %s, want %s", cfg.Worker.Tasks.CommitMaxWait, tt.want)
				}
				validationCfg := validConfig()
				validationCfg.Worker.Tasks.CommitMaxWait = cfg.Worker.Tasks.CommitMaxWait
				if err := validationCfg.Validate(); err != nil {
					t.Fatalf("Validate: %v", err)
				}
			})
		}
	}
}

func TestLoad_EnvOverride(t *testing.T) {
	t.Setenv("SYNAPS3_SERVER_PORT", ":9999")
	t.Setenv("SYNAPS3_DATABASE_MAX_OPEN_CONNS", "7")

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load('') with env override failed: %v", err)
	}
	if cfg.Server.Port != ":9999" {
		t.Errorf("Server.Port = %q, want %q", cfg.Server.Port, ":9999")
	}
	if cfg.Database.MaxOpenConns != 7 {
		t.Errorf("Database.MaxOpenConns = %d, want 7", cfg.Database.MaxOpenConns)
	}
}

func TestLoad_EnvOverridePaths(t *testing.T) {
	home := t.TempDir()
	withUserHomeDir(t, home)

	dbDSN := "file:" + filepath.ToSlash(filepath.Join(t.TempDir(), "custom.db"))
	cacheDir := filepath.Join(t.TempDir(), "custom-cache")
	t.Setenv("SYNAPS3_DATABASE_DSN", dbDSN)
	t.Setenv("SYNAPS3_CACHE_DIR", cacheDir)

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load('') with path env overrides failed: %v", err)
	}
	if cfg.Database.DSN != dbDSN {
		t.Errorf("Database.DSN = %q, want %q", cfg.Database.DSN, dbDSN)
	}
	if cfg.Cache.Dir != cacheDir {
		t.Errorf("Cache.Dir = %q, want %q", cfg.Cache.Dir, cacheDir)
	}
}

func TestLoad_EnvOverrideUnderscoreFields(t *testing.T) {
	t.Setenv("SYNAPS3_SERVER_MAX_CONNECTIONS", "42")
	t.Setenv("SYNAPS3_SERVER_MAX_REQUESTS", "24")
	t.Setenv("SYNAPS3_SERVER_TLS_CERT_FILE", "/tmp/cert.pem")
	t.Setenv("SYNAPS3_SERVER_TLS_KEY_FILE", "/tmp/key.pem")
	t.Setenv("SYNAPS3_FILECOIN_RPC_URL", "https://rpc.env.example")
	t.Setenv("SYNAPS3_FILECOIN_PRIVATE_KEY", "env-private")
	t.Setenv("SYNAPS3_FILECOIN_WITH_CDN", "true")
	t.Setenv("SYNAPS3_FILECOIN_ALLOW_PRIVATE_NETWORKS", "true")
	t.Setenv("SYNAPS3_FILECOIN_DEFAULT_COPIES", "4")
	t.Setenv("SYNAPS3_FILECOIN_ANCHOR_PROVIDER_TIER", "none")
	t.Setenv("SYNAPS3_FILECOIN_OBSERVABILITY_INTERVAL", "3m")
	t.Setenv("SYNAPS3_FILECOIN_OBSERVABILITY_TIMEOUT", "4s")
	t.Setenv("SYNAPS3_FILECOIN_OBSERVABILITY_CONCURRENCY", "6")
	t.Setenv("SYNAPS3_CACHE_MAX_SIZE_GB", "7")
	t.Setenv("SYNAPS3_CACHE_EVICTION_POLICY", "After_Upload")
	t.Setenv("SYNAPS3_CACHE_LRU_HIGH_WATERMARK_PERCENT", "88")
	t.Setenv("SYNAPS3_CACHE_LRU_LOW_WATERMARK_PERCENT", "73")
	t.Setenv("SYNAPS3_WORKER_TASKS_CONCURRENCY", "7")
	t.Setenv("SYNAPS3_WORKER_TASKS_POLL_INTERVAL", "9s")
	t.Setenv("SYNAPS3_WORKER_TASKS_LEASE_DURATION", "2m")
	t.Setenv("SYNAPS3_WORKER_TASKS_UPLOAD_CONCURRENCY", "3")
	t.Setenv("SYNAPS3_WORKER_TASKS_COMMIT_MAX_PIECES", "16")
	t.Setenv("SYNAPS3_WORKER_TASKS_COMMIT_MAX_WAIT", "5s")
	t.Setenv("SYNAPS3_WORKER_TASKS_COMMIT_SEAL_ON_CACHE_PRESSURE", "true")
	t.Setenv("SYNAPS3_WORKER_TASKS_COMMIT_MAX_BACKLOG", "64")
	t.Setenv("SYNAPS3_LOGGING_S3_ACCESS_ENABLED", "false")
	t.Setenv("SYNAPS3_LOGGING_S3_ACCESS_LEVEL", "debug")
	t.Setenv("SYNAPS3_ADMIN_AUTH_PASSWORD_HASH", "$2a$10$7EqJtq98hPqEX7fNZaFWoOhi6r4aIvJrDWHtqK4V0GaQYe7TzTx6W")

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load('') with underscore env overrides failed: %v", err)
	}
	if cfg.Server.MaxConnections != 42 || cfg.Server.MaxRequests != 24 {
		t.Fatalf("server concurrency = %d/%d, want 42/24", cfg.Server.MaxConnections, cfg.Server.MaxRequests)
	}
	if cfg.Server.TLS.CertFile != "/tmp/cert.pem" || cfg.Server.TLS.KeyFile != "/tmp/key.pem" {
		t.Fatalf("tls files = %#v, want env values", cfg.Server.TLS)
	}
	if cfg.Filecoin.RPCURL != "https://rpc.env.example" || cfg.Filecoin.PrivateKey != "env-private" {
		t.Fatalf("filecoin config = %#v, want env values", cfg.Filecoin)
	}
	if !cfg.Filecoin.WithCDN || !cfg.Filecoin.AllowPrivateNetworks || cfg.Filecoin.DefaultCopies != 4 {
		t.Fatalf("filecoin config = %#v, want env values", cfg.Filecoin)
	}
	if cfg.Filecoin.AnchorProviderTier != "none" {
		t.Fatalf("provider requirement = %q, want none", cfg.Filecoin.AnchorProviderTier)
	}
	if cfg.Filecoin.Observability.Interval != 3*time.Minute ||
		cfg.Filecoin.Observability.Timeout != 4*time.Second ||
		cfg.Filecoin.Observability.Concurrency != 6 {
		t.Fatalf("filecoin observability = %#v, want env values", cfg.Filecoin.Observability)
	}
	if cfg.Cache.MaxSizeGB != 7 ||
		cfg.Cache.EvictionPolicy != "after_upload" ||
		cfg.Cache.LRUHighWatermarkPercent != 88 ||
		cfg.Cache.LRULowWatermarkPercent != 73 {
		t.Fatalf("cache config = %#v, want env values", cfg.Cache)
	}
	if cfg.Worker.Tasks.Concurrency != 7 ||
		cfg.Worker.Tasks.PollInterval != 9*time.Second ||
		cfg.Worker.Tasks.LeaseDuration != 2*time.Minute ||
		cfg.Worker.Tasks.UploadConcurrency != 3 ||
		cfg.Worker.Tasks.CommitMaxPieces != 16 ||
		cfg.Worker.Tasks.CommitMaxWait != 5*time.Second ||
		!cfg.Worker.Tasks.CommitSealOnCachePressure ||
		cfg.Worker.Tasks.CommitMaxBacklog != 64 {
		t.Fatalf("task worker = %#v, want env values", cfg.Worker.Tasks)
	}
	if cfg.Logging.S3Access.Enabled || cfg.Logging.S3Access.Level != "debug" {
		t.Fatalf("s3 access logging = %#v, want disabled debug", cfg.Logging.S3Access)
	}
	if cfg.Admin.Auth.PasswordHash != "$2a$10$7EqJtq98hPqEX7fNZaFWoOhi6r4aIvJrDWHtqK4V0GaQYe7TzTx6W" {
		t.Fatalf("admin auth password hash = %q, want env value", cfg.Admin.Auth.PasswordHash)
	}
}

func TestLoad_IgnoresLegacyFilecoinAvailabilityConfig(t *testing.T) {
	legacySection := "avail" + "ability"
	t.Setenv("SYNAPS3_FILECOIN_"+strings.ToUpper(legacySection)+"_INTERVAL", "3m")
	t.Setenv("SYNAPS3_FILECOIN_"+strings.ToUpper(legacySection)+"_TIMEOUT", "4s")
	t.Setenv("SYNAPS3_FILECOIN_"+strings.ToUpper(legacySection)+"_CONCURRENCY", "6")

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load('') with legacy env overrides failed: %v", err)
	}
	if cfg.Filecoin.Observability.Interval != 5*time.Minute ||
		cfg.Filecoin.Observability.Timeout != 5*time.Second ||
		cfg.Filecoin.Observability.Concurrency != 8 {
		t.Fatalf("filecoin observability = %#v, want defaults", cfg.Filecoin.Observability)
	}

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.toml")
	cfgTOML := []byte("[filecoin." + legacySection + "]\ninterval = \"3m\"\ntimeout = \"4s\"\nconcurrency = 6\n")
	if err := os.WriteFile(cfgPath, cfgTOML, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	cfg, err = Load(cfgPath)
	if err != nil {
		t.Fatalf("Load(%q) with legacy section failed: %v", cfgPath, err)
	}
	if cfg.Filecoin.Observability.Interval != 5*time.Minute ||
		cfg.Filecoin.Observability.Timeout != 5*time.Second ||
		cfg.Filecoin.Observability.Concurrency != 8 {
		t.Fatalf("filecoin observability = %#v, want defaults", cfg.Filecoin.Observability)
	}
}

func TestLoad_PartialTOMLKeepsDefaultPaths(t *testing.T) {
	home := t.TempDir()
	withUserHomeDir(t, home)

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.toml")
	cfgTOML := []byte(`[server]
port = ":9999"
`)
	if err := os.WriteFile(cfgPath, cfgTOML, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load(%q) failed: %v", cfgPath, err)
	}
	if cfg.Server.Port != ":9999" {
		t.Fatalf("Server.Port = %q, want :9999", cfg.Server.Port)
	}
	wantAppDir := filepath.Join(home, ".synaps3")
	if cfg.Database.Driver != "postgres" || cfg.Database.DSN != "" {
		t.Errorf("Database = %q %q, want postgres without a default DSN", cfg.Database.Driver, cfg.Database.DSN)
	}
	if cfg.Cache.Dir != filepath.Join(wantAppDir, "cache") {
		t.Errorf("Cache.Dir = %q, want %q", cfg.Cache.Dir, filepath.Join(wantAppDir, "cache"))
	}
}

func TestLoad_TOMLOverridesDefaultPaths(t *testing.T) {
	home := t.TempDir()
	withUserHomeDir(t, home)

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.toml")
	dbDSN := "file:" + filepath.ToSlash(filepath.Join(dir, "custom", "synaps3.db"))
	cacheDir := filepath.Join(dir, "custom-cache")
	cfgTOML := []byte("[database]\ndsn = \"" + dbDSN + "\"\n[cache]\ndir = \"" + filepath.ToSlash(cacheDir) + "\"\n")
	if err := os.WriteFile(cfgPath, cfgTOML, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load(%q) failed: %v", cfgPath, err)
	}
	if cfg.Database.DSN != dbDSN {
		t.Errorf("Database.DSN = %q, want %q", cfg.Database.DSN, dbDSN)
	}
	if cfg.Cache.Dir != filepath.ToSlash(cacheDir) {
		t.Errorf("Cache.Dir = %q, want %q", cfg.Cache.Dir, filepath.ToSlash(cacheDir))
	}
}

func TestLoad_DefaultRuntimePathsHomeError(t *testing.T) {
	original := userHomeDir
	userHomeDir = func() (string, error) {
		return "", errors.New("no home")
	}
	t.Cleanup(func() { userHomeDir = original })

	_, err := Load("")
	if err == nil {
		t.Fatal("expected Load to fail when user home is unavailable")
	}
	if !strings.Contains(err.Error(), "user home") {
		t.Fatalf("expected user home error, got: %v", err)
	}
}

func TestLoad_ExplicitRuntimePathsDoNotRequireHome(t *testing.T) {
	original := userHomeDir
	userHomeDir = func() (string, error) {
		return "", errors.New("no home")
	}
	t.Cleanup(func() { userHomeDir = original })

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.toml")
	dbDSN := "file:" + filepath.ToSlash(filepath.Join(dir, "custom", "synaps3.db"))
	cacheDir := filepath.Join(dir, "custom-cache")
	cfgTOML := []byte("[database]\ndsn = \"" + dbDSN + "\"\n[cache]\ndir = \"" + filepath.ToSlash(cacheDir) + "\"\n")
	if err := os.WriteFile(cfgPath, cfgTOML, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load(%q) failed with explicit runtime paths: %v", cfgPath, err)
	}
	if cfg.Database.DSN != dbDSN {
		t.Errorf("Database.DSN = %q, want %q", cfg.Database.DSN, dbDSN)
	}
	if cfg.Cache.Dir != filepath.ToSlash(cacheDir) {
		t.Errorf("Cache.Dir = %q, want %q", cfg.Cache.Dir, filepath.ToSlash(cacheDir))
	}
}

func TestLoad_FilecoinSDKOptions(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.toml")
	cfgTOML := []byte(`[filecoin]
with_cdn = true
allow_private_networks = true
`)
	if err := os.WriteFile(cfgPath, cfgTOML, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load(%q) failed: %v", cfgPath, err)
	}
	if !cfg.Filecoin.WithCDN {
		t.Fatal("filecoin.with_cdn = false, want true")
	}
	if !cfg.Filecoin.AllowPrivateNetworks {
		t.Fatal("filecoin.allow_private_networks = false, want true")
	}
}

func TestLoad_YAMLConfigIsRejected(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.toml")
	cfgYAML := []byte("server:\n  port: ':9999'\n")
	if err := os.WriteFile(cfgPath, cfgYAML, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	_, err := Load(cfgPath)
	if err == nil {
		t.Fatal("expected YAML config to be rejected")
	}
}

func TestValidate_CacheDir_Empty(t *testing.T) {
	cfg := validConfig()
	cfg.Cache.Dir = ""

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for empty cache dir")
	}
	if !strings.Contains(err.Error(), "cache.dir") {
		t.Fatalf("expected cache.dir error, got: %v", err)
	}
}

func TestValidate_CacheMaxSizeGB_Zero(t *testing.T) {
	cfg := validConfig()
	cfg.Cache.MaxSizeGB = 0

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for MaxSizeGB=0")
	}
	if !strings.Contains(err.Error(), "max_size_gb") {
		t.Fatalf("expected max_size_gb error, got: %v", err)
	}
}

func TestValidate_AdminAddr_Empty(t *testing.T) {
	cfg := validConfig()
	cfg.Admin.Addr = ""

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for empty admin addr")
	}
	if !strings.Contains(err.Error(), "admin.addr") {
		t.Fatalf("expected admin.addr error, got: %v", err)
	}
}

func TestValidate_EvictionPolicy_CaseInsensitive(t *testing.T) {
	for _, policy := range []string{"LRU", "After_Upload", "NONE", "lru", "after_upload", "none"} {
		cfg := validConfig()
		cfg.Cache.EvictionPolicy = policy
		if err := cfg.Validate(); err != nil {
			t.Errorf("eviction_policy=%q should be valid, got: %v", policy, err)
		}
	}
}

func TestNormalizeEvictionPolicy(t *testing.T) {
	for _, tt := range []struct {
		input string
		want  string
	}{
		{input: " LRU ", want: "lru"},
		{input: "After_Upload", want: "after_upload"},
		{input: "NONE", want: "none"},
	} {
		cfg := validConfig()
		cfg.Cache.EvictionPolicy = tt.input
		cfg.Normalize()
		if cfg.Cache.EvictionPolicy != tt.want {
			t.Errorf("Normalize eviction_policy %q = %q, want %q", tt.input, cfg.Cache.EvictionPolicy, tt.want)
		}
	}
}

func TestValidate_LRUWatermarks(t *testing.T) {
	tests := []struct {
		name string
		low  int
		high int
	}{
		{name: "negative low", low: -1, high: 90},
		{name: "low above range", low: 101, high: 90},
		{name: "negative high", low: 0, high: -1},
		{name: "high above range", low: 80, high: 101},
		{name: "both zero", low: 0, high: 0},
		{name: "equal", low: 80, high: 80},
		{name: "low greater", low: 90, high: 80},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			cfg.Cache.LRULowWatermarkPercent = tt.low
			cfg.Cache.LRUHighWatermarkPercent = tt.high
			if err := cfg.Validate(); err == nil {
				t.Fatalf("Validate() with low/high %d/%d succeeded, want error", tt.low, tt.high)
			}
		})
	}

	for _, tt := range []struct {
		low  int
		high int
	}{
		{low: 0, high: 1},
		{low: 99, high: 100},
	} {
		cfg := validConfig()
		cfg.Cache.LRULowWatermarkPercent = tt.low
		cfg.Cache.LRUHighWatermarkPercent = tt.high
		if err := cfg.Validate(); err != nil {
			t.Errorf("Validate() with low/high %d/%d = %v, want valid", tt.low, tt.high, err)
		}
	}
}

func TestValidate_TLS_Disabled_NoCerts(t *testing.T) {
	cfg := validConfig()
	cfg.Server.TLS.Enabled = false
	cfg.Server.TLS.CertFile = ""
	cfg.Server.TLS.KeyFile = ""

	if err := cfg.Validate(); err != nil {
		t.Fatalf("TLS disabled should not require certs, got: %v", err)
	}
}

func TestValidate_WorkerPollInterval_Negative(t *testing.T) {
	cfg := validConfig()
	cfg.Worker.Tasks.PollInterval = -1 * time.Second

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for negative poll_interval")
	}
	if !strings.Contains(err.Error(), "poll_interval") {
		t.Fatalf("expected poll_interval error, got: %v", err)
	}
}

func TestValidate_DatabaseDSN_Empty(t *testing.T) {
	cfg := validConfig()
	cfg.Database.DSN = ""

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for empty DSN")
	}
	if !strings.Contains(err.Error(), "database.dsn") {
		t.Fatalf("expected database.dsn error, got: %v", err)
	}
}

func TestValidate_MaxIdleConns_ExceedsMaxOpen(t *testing.T) {
	cfg := validConfig()
	cfg.Database.MaxOpenConns = 5
	cfg.Database.MaxIdleConns = 10

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for MaxIdleConns > MaxOpenConns")
	}
	if !strings.Contains(err.Error(), "max_idle_conns") {
		t.Fatalf("expected max_idle_conns error, got: %v", err)
	}
}

func TestDefaultConfig_ServerConcurrency(t *testing.T) {
	cfg, err := DefaultConfig()
	if err != nil {
		t.Fatalf("DefaultConfig() failed: %v", err)
	}
	if cfg.Server.MaxConnections != 4096 {
		t.Errorf("Server.MaxConnections = %d, want 4096", cfg.Server.MaxConnections)
	}
	if cfg.Server.MaxRequests != 512 {
		t.Errorf("Server.MaxRequests = %d, want 512", cfg.Server.MaxRequests)
	}
}

func TestDefaultConfig_DatabasePool(t *testing.T) {
	cfg, err := DefaultConfig()
	if err != nil {
		t.Fatalf("DefaultConfig() failed: %v", err)
	}
	if cfg.Database.MaxOpenConns != 32 {
		t.Errorf("Database.MaxOpenConns = %d, want 32", cfg.Database.MaxOpenConns)
	}
	if cfg.Database.MaxIdleConns != 2 {
		t.Errorf("Database.MaxIdleConns = %d, want 2", cfg.Database.MaxIdleConns)
	}
}

func TestValidate_MaxConnections_Zero(t *testing.T) {
	cfg := validConfig()
	cfg.Server.MaxConnections = 0

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for zero MaxConnections")
	}
	if !strings.Contains(err.Error(), "max_connections") {
		t.Fatalf("expected max_connections error, got: %v", err)
	}
}

func TestValidate_MaxRequests_Zero(t *testing.T) {
	cfg := validConfig()
	cfg.Server.MaxRequests = 0

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for zero MaxRequests")
	}
	if !strings.Contains(err.Error(), "max_requests") {
		t.Fatalf("expected max_requests error, got: %v", err)
	}
}

func withUserHomeDir(t *testing.T, home string) {
	t.Helper()
	original := userHomeDir
	userHomeDir = func() (string, error) {
		return home, nil
	}
	t.Cleanup(func() { userHomeDir = original })
}

func hasConfigFieldError(errs []FieldError, field string) bool {
	for _, err := range errs {
		if err.Field == field {
			return true
		}
	}
	return false
}

func TestValidate_MaxRequests_ExceedsMaxConnections(t *testing.T) {
	cfg := validConfig()
	cfg.Server.MaxConnections = 100
	cfg.Server.MaxRequests = 200

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error for MaxRequests > MaxConnections")
	}
	if !strings.Contains(err.Error(), "max_requests") {
		t.Fatalf("expected max_requests error, got: %v", err)
	}
}

func TestValidate_ServerStallTimeouts_MustBePositive(t *testing.T) {
	tests := []struct {
		field string
		set   func(*Config, time.Duration)
	}{
		{"server.read_stall_timeout", func(cfg *Config, d time.Duration) { cfg.Server.ReadStallTimeout = d }},
		{"server.write_stall_timeout", func(cfg *Config, d time.Duration) { cfg.Server.WriteStallTimeout = d }},
	}
	for _, tt := range tests {
		for _, value := range []time.Duration{0, -time.Second} {
			t.Run(tt.field+"="+value.String(), func(t *testing.T) {
				cfg := validConfig()
				tt.set(cfg, value)
				if errs := cfg.FieldValidationErrors(); !hasConfigFieldError(errs, tt.field) {
					t.Fatalf("FieldValidationErrors() = %v, want an error for %s", errs, tt.field)
				}
			})
		}
	}
}

func TestRemovedTaskConfigurationIsRejected(t *testing.T) {
	for _, field := range []string{"max_retries", "retention"} {
		t.Run(field, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.toml")
			if err := os.WriteFile(path, []byte("[worker.tasks]\n"+field+" = 1\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadFile(path); err == nil || !strings.Contains(err.Error(), "has been removed") {
				t.Fatalf("removed field: %v", err)
			}
			envName := "SYNAPS3_WORKER_TASKS_" + strings.ToUpper(field)
			t.Setenv(envName, "1")
			if _, err := Load(""); err == nil || !strings.Contains(err.Error(), envName) {
				t.Fatalf("removed env: %v", err)
			}
		})
	}
}
