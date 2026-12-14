package config

import (
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/knadh/koanf/parsers/toml/v2"
	"github.com/knadh/koanf/providers/env"
	"github.com/knadh/koanf/providers/file"
	"github.com/knadh/koanf/v2"
	cachepkg "github.com/strahe/synaps3/internal/cache"
	"github.com/strahe/synaps3/internal/model"
	"github.com/strahe/synaps3/internal/providerselect"
	"golang.org/x/crypto/bcrypt"
)

const (
	DefaultFilecoinCopies    = 3
	MaxFilecoinDefaultCopies = model.StorageCopiesMax
	DefaultUploadConcurrency = 4
	DefaultMaxBucketsPerUser = 10

	// Registration batching. 200 pieces without metadata stay inside the
	// add-pieces message size limit; legacy data sets are capped lower at run
	// time.
	DefaultCommitMaxPieces  = 32
	MaxCommitMaxPieces      = 200
	DefaultCommitMaxWait    = 30 * time.Minute
	MaxCommitMaxWait        = 30 * time.Minute
	DefaultCommitMaxBacklog = 256
	DefaultRemovalMaxPieces = 100
	MaxRemovalMaxPieces     = 200
	DefaultRemovalMaxWait   = 30 * time.Minute
	MaxRemovalMaxWait       = 30 * time.Minute
)

type Config struct {
	Server   ServerConfig   `koanf:"server"`
	S3       S3Config       `koanf:"s3"`
	Filecoin FilecoinConfig `koanf:"filecoin"`
	Database DatabaseConfig `koanf:"database"`
	Cache    CacheConfig    `koanf:"cache"`
	Worker   WorkerConfig   `koanf:"worker"`
	Logging  LoggingConfig  `koanf:"logging"`
	Admin    AdminConfig    `koanf:"admin"`
}

type ServerConfig struct {
	Port              string        `koanf:"port"`
	TLS               TLSConfig     `koanf:"tls"`
	MaxConnections    int           `koanf:"max_connections"`
	MaxRequests       int           `koanf:"max_requests"`
	ReadStallTimeout  time.Duration `koanf:"read_stall_timeout"`
	WriteStallTimeout time.Duration `koanf:"write_stall_timeout"`
}

type TLSConfig struct {
	Enabled  bool   `koanf:"enabled"`
	CertFile string `koanf:"cert_file"`
	KeyFile  string `koanf:"key_file"`
}

type S3Config struct {
	Region            string `koanf:"region"`
	MaxBucketsPerUser int    `koanf:"max_buckets_per_user"`
	EncryptNewBuckets bool   `koanf:"encrypt_new_buckets"`
}

type FilecoinConfig struct {
	Network              string                        `koanf:"network"` // calibration | mainnet
	RPCURL               string                        `koanf:"rpc_url"`
	PrivateKey           string                        `koanf:"private_key"`
	WithCDN              bool                          `koanf:"with_cdn"`
	AllowPrivateNetworks bool                          `koanf:"allow_private_networks"`
	DefaultCopies        int                           `koanf:"default_copies"`
	AnchorProviderTier   string                        `koanf:"anchor_provider_tier"`
	UploadSpeedTest      FilecoinUploadSpeedTestConfig `koanf:"upload_speed_test"`
	Observability        FilecoinObservabilityConfig   `koanf:"observability"`
}

type FilecoinUploadSpeedTestConfig struct {
	AutoScope      string        `koanf:"auto_scope"`
	RetestInterval time.Duration `koanf:"retest_interval"`
}

type FilecoinObservabilityConfig struct {
	Interval    time.Duration `koanf:"interval"`
	Timeout     time.Duration `koanf:"timeout"`
	Concurrency int           `koanf:"concurrency"`
}

type DatabaseConfig struct {
	Driver       string `koanf:"driver"` // postgres
	DSN          string `koanf:"dsn"`
	MaxOpenConns int    `koanf:"max_open_conns"`
	MaxIdleConns int    `koanf:"max_idle_conns"`
}

type CacheConfig struct {
	Dir                     string `koanf:"dir"`
	MaxSizeGB               int    `koanf:"max_size_gb"`
	EvictionPolicy          string `koanf:"eviction_policy"` // lru | after_upload | none
	LRUHighWatermarkPercent int    `koanf:"lru_high_watermark_percent"`
	LRULowWatermarkPercent  int    `koanf:"lru_low_watermark_percent"`
}

type WorkerConfig struct {
	Tasks TaskWorkerConfig `koanf:"tasks"`
}

type TaskWorkerConfig struct {
	Concurrency               int           `koanf:"concurrency"`
	PollInterval              time.Duration `koanf:"poll_interval"`
	LeaseDuration             time.Duration `koanf:"lease_duration"`
	UploadConcurrency         int           `koanf:"upload_concurrency"`
	CommitMaxPieces           int           `koanf:"commit_max_pieces"`
	CommitMaxWait             time.Duration `koanf:"commit_max_wait"`
	RemovalMaxPieces          int           `koanf:"removal_max_pieces"`
	RemovalMaxWait            time.Duration `koanf:"removal_max_wait"`
	CommitMaxBacklog          int           `koanf:"commit_max_backlog"`
	CommitSealOnCachePressure bool          `koanf:"commit_seal_on_cache_pressure"`
}

type LoggingConfig struct {
	Level    string                `koanf:"level"`  // debug | info | warn | error
	Format   string                `koanf:"format"` // json | text
	S3Access LoggingS3AccessConfig `koanf:"s3_access"`
}

type LoggingS3AccessConfig struct {
	Enabled bool   `koanf:"enabled"`
	Level   string `koanf:"level"` // debug | info | warn | error
}

type AdminConfig struct {
	Addr           string          `koanf:"addr"`
	TrustedProxies []string        `koanf:"trusted_proxies"`
	Auth           AdminAuthConfig `koanf:"auth"`
}

type AdminAuthConfig struct {
	Enabled       bool          `koanf:"enabled"`
	Username      string        `koanf:"username"`
	PasswordHash  string        `koanf:"password_hash"`
	SessionSecret string        `koanf:"session_secret"`
	SessionTTL    time.Duration `koanf:"session_ttl"`
}

const appDataDirName = ".synaps3"

var userHomeDir = os.UserHomeDir

var defaultFilecoinRPCURLs = map[string]string{
	"calibration": "https://api.calibration.node.glif.io/rpc/v1",
	"mainnet":     "https://api.node.glif.io/rpc/v1",
}

// DefaultFilecoinRPCURL returns the built-in RPC URL for a Filecoin network.
func DefaultFilecoinRPCURL(network string) (string, bool) {
	rpcURL, ok := defaultFilecoinRPCURLs[strings.ToLower(strings.TrimSpace(network))]
	return rpcURL, ok
}

// DefaultFilecoinRPCURLs returns a copy of the built-in Filecoin RPC URL map.
func DefaultFilecoinRPCURLs() map[string]string {
	out := make(map[string]string, len(defaultFilecoinRPCURLs))
	maps.Copy(out, defaultFilecoinRPCURLs)
	return out
}

func DefaultConfig() (*Config, error) {
	cfg := defaultConfig()
	if err := applyDefaultRuntimePaths(cfg, false); err != nil {
		return nil, err
	}
	return cfg, nil
}

func defaultConfig() *Config {
	return &Config{
		Server: ServerConfig{
			Port:              ":8080",
			MaxConnections:    4096,
			MaxRequests:       512,
			ReadStallTimeout:  time.Minute,
			WriteStallTimeout: time.Minute,
		},
		S3: S3Config{
			Region:            "us-east-1",
			MaxBucketsPerUser: DefaultMaxBucketsPerUser,
		},
		Filecoin: FilecoinConfig{
			Network:            "calibration",
			RPCURL:             defaultFilecoinRPCURLs["calibration"],
			DefaultCopies:      DefaultFilecoinCopies,
			AnchorProviderTier: string(providerselect.TierApproved),
			UploadSpeedTest:    FilecoinUploadSpeedTestConfig{AutoScope: "trusted"},
			Observability: FilecoinObservabilityConfig{
				Interval:    5 * time.Minute,
				Timeout:     5 * time.Second,
				Concurrency: 8,
			},
		},
		Database: DatabaseConfig{
			Driver:       "postgres",
			MaxOpenConns: 32,
			MaxIdleConns: 2,
		},
		Cache: CacheConfig{
			MaxSizeGB:               100,
			EvictionPolicy:          string(cachepkg.EvictionPolicyLRU),
			LRUHighWatermarkPercent: 80,
			LRULowWatermarkPercent:  50,
		},
		Worker: WorkerConfig{
			Tasks: TaskWorkerConfig{
				Concurrency:               12,
				PollInterval:              5 * time.Second,
				LeaseDuration:             5 * time.Minute,
				UploadConcurrency:         DefaultUploadConcurrency,
				CommitMaxPieces:           DefaultCommitMaxPieces,
				CommitMaxWait:             DefaultCommitMaxWait,
				RemovalMaxPieces:          DefaultRemovalMaxPieces,
				RemovalMaxWait:            DefaultRemovalMaxWait,
				CommitMaxBacklog:          DefaultCommitMaxBacklog,
				CommitSealOnCachePressure: false,
			},
		},
		Logging: LoggingConfig{
			Level:  "info",
			Format: "text",
			S3Access: LoggingS3AccessConfig{
				Enabled: true,
				Level:   "info",
			},
		},
		Admin: AdminConfig{
			Addr: "127.0.0.1:9090",
			Auth: AdminAuthConfig{
				Enabled:    true,
				Username:   "admin",
				SessionTTL: 12 * time.Hour,
			},
		},
	}
}

func defaultAppDataDir() (string, error) {
	home, err := userHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolving user home directory: %w", err)
	}
	if strings.TrimSpace(home) == "" {
		return "", errors.New("resolving user home directory: empty path")
	}
	return filepath.Join(home, appDataDirName), nil
}

func applyDefaultRuntimePaths(cfg *Config, hasCacheDir bool) error {
	if hasCacheDir || strings.TrimSpace(cfg.Cache.Dir) != "" {
		return nil
	}

	appDataDir, err := defaultAppDataDir()
	if err != nil {
		return err
	}
	cfg.Cache.Dir = filepath.Join(appDataDir, "cache")
	return nil
}

// Load reads configuration from a TOML file (if it exists) and overlays
// environment variables prefixed with SYNAPS3_.
func Load(path string) (*Config, error) {
	return load(path, true)
}

// LoadFile reads configuration from TOML only, without environment overlays.
func LoadFile(path string) (*Config, error) {
	return load(path, false)
}

func load(path string, includeEnv bool) (*Config, error) {
	cfg, _, err := loadWithOptions(path, includeEnv, true)
	return cfg, err
}

func loadWithOptions(path string, includeEnv, applyRuntimeDefaults bool) (*Config, PersistedFieldPresence, error) {
	k := koanf.New(".")
	cfg := defaultConfig()
	fileLoaded := false

	// Load from TOML file if provided and exists.
	if path != "" {
		if _, err := os.Stat(path); err == nil {
			if err := k.Load(file.Provider(path), toml.Parser()); err != nil {
				return nil, PersistedFieldPresence{}, fmt.Errorf("loading config file %s: %w", path, err)
			}
			fileLoaded = true
		}
	}
	for _, removed := range []struct{ field, env string }{
		{"worker.tasks.max_retries", "SYNAPS3_WORKER_TASKS_MAX_RETRIES"},
		{"worker.tasks.retention", "SYNAPS3_WORKER_TASKS_RETENTION"},
	} {
		if k.Exists(removed.field) {
			return nil, PersistedFieldPresence{}, fmt.Errorf("configuration key %q has been removed", removed.field)
		}
		if includeEnv {
			if _, exists := os.LookupEnv(removed.env); exists {
				return nil, PersistedFieldPresence{}, fmt.Errorf("environment variable %q has been removed", removed.env)
			}
		}
	}
	presence := persistedFieldPresence(k, fileLoaded)

	if includeEnv {
		// Overlay environment variables: SYNAPS3_SERVER_PORT → server.port
		if err := k.Load(env.ProviderWithValue("SYNAPS3_", ".", func(s, value string) (string, any) {
			if field, ok := EnvFieldForName(s); ok {
				if field == "admin.trusted_proxies" {
					return field, splitEnvList(value)
				}
				return field, value
			}
			return strings.ReplaceAll(
				strings.ToLower(strings.TrimPrefix(s, "SYNAPS3_")),
				"_", ".",
			), value
		}), nil); err != nil {
			return nil, PersistedFieldPresence{}, fmt.Errorf("loading env vars: %w", err)
		}
	}

	if err := k.Unmarshal("", cfg); err != nil {
		return nil, PersistedFieldPresence{}, fmt.Errorf("unmarshalling config: %w", err)
	}
	for _, legacy := range []string{
		"worker.upload",
		"worker.provider_replacement",
		"worker.evictor",
		"worker.storage_cleanup",
	} {
		if k.Exists(legacy) {
			return nil, PersistedFieldPresence{}, fmt.Errorf("configuration key %q is no longer supported; configure worker.tasks instead", legacy)
		}
	}
	cfg.Normalize()
	if applyRuntimeDefaults {
		if err := applyDefaultRuntimePaths(cfg, k.Exists("cache.dir")); err != nil {
			return nil, PersistedFieldPresence{}, fmt.Errorf("loading default runtime paths: %w", err)
		}
	}

	return cfg, presence, nil
}

// Normalize canonicalizes case-insensitive config values without changing
// invalid values that validation must report.
func (c *Config) Normalize() {
	if c == nil {
		return
	}
	if policy, ok := cachepkg.ParseEvictionPolicy(c.Cache.EvictionPolicy); ok {
		c.Cache.EvictionPolicy = string(policy)
	}
}

func persistedFieldPresence(k *koanf.Koanf, fileLoaded bool) PersistedFieldPresence {
	if !fileLoaded {
		return PersistedFieldPresence{}
	}
	return PersistedFieldPresence{
		FilecoinPrivateKey:     k.Exists("filecoin.private_key"),
		DatabaseDriver:         k.Exists("database.driver"),
		DatabaseDSN:            k.Exists("database.dsn"),
		DatabaseMaxOpen:        k.Exists("database.max_open_conns"),
		DatabaseMaxIdle:        k.Exists("database.max_idle_conns"),
		CacheDir:               k.Exists("cache.dir"),
		AdminAddr:              k.Exists("admin.addr"),
		AdminTrustedProxies:    k.Exists("admin.trusted_proxies"),
		AdminAuthEnabled:       k.Exists("admin.auth.enabled"),
		AdminAuthUsername:      k.Exists("admin.auth.username"),
		AdminAuthPasswordHash:  k.Exists("admin.auth.password_hash"),
		AdminAuthSessionSecret: k.Exists("admin.auth.session_secret"),
		AdminAuthSessionTTL:    k.Exists("admin.auth.session_ttl"),
	}
}

// FieldValidationErrors returns validation errors tied to dotted config paths.
func (c *Config) FieldValidationErrors() []FieldError {
	var errs []FieldError

	add := func(field, message string) {
		errs = append(errs, FieldError{Field: field, Message: message})
	}

	// S3 listen address.
	if msg := validateListenAddress(c.Server.Port); msg != "" {
		add("server.port", msg)
	}

	// Server limits.
	if c.Server.MaxConnections < 1 {
		add("server.max_connections", fmt.Sprintf("must be >= 1, got %d", c.Server.MaxConnections))
	}
	if c.Server.MaxRequests < 1 {
		add("server.max_requests", fmt.Sprintf("must be >= 1, got %d", c.Server.MaxRequests))
	}
	if c.Server.MaxRequests > c.Server.MaxConnections {
		add("server.max_requests", fmt.Sprintf("(%d) must not exceed server.max_connections (%d)", c.Server.MaxRequests, c.Server.MaxConnections))
	}
	if c.Server.ReadStallTimeout <= 0 {
		add("server.read_stall_timeout", fmt.Sprintf("must be positive, got %s", c.Server.ReadStallTimeout))
	}
	if c.Server.WriteStallTimeout <= 0 {
		add("server.write_stall_timeout", fmt.Sprintf("must be positive, got %s", c.Server.WriteStallTimeout))
	}

	// TLS: cert and key required when enabled.
	if c.Server.TLS.Enabled {
		if strings.TrimSpace(c.Server.TLS.CertFile) == "" {
			add("server.tls.cert_file", "must be set when TLS is enabled")
		}
		if strings.TrimSpace(c.Server.TLS.KeyFile) == "" {
			add("server.tls.key_file", "must be set when TLS is enabled")
		}
	}

	// Cache.
	if strings.TrimSpace(c.Cache.Dir) == "" {
		add("cache.dir", "must be non-empty")
	}
	if c.Cache.MaxSizeGB < 1 {
		add("cache.max_size_gb", fmt.Sprintf("must be >= 1, got %d", c.Cache.MaxSizeGB))
	}

	// Eviction policy and capacity watermarks.
	if _, ok := cachepkg.ParseEvictionPolicy(c.Cache.EvictionPolicy); !ok {
		add("cache.eviction_policy", fmt.Sprintf("must be one of [lru, after_upload, none], got %q", c.Cache.EvictionPolicy))
	}
	if c.Cache.LRULowWatermarkPercent < 0 {
		add("cache.lru_low_watermark_percent", fmt.Sprintf("must be >= 0, got %d", c.Cache.LRULowWatermarkPercent))
	} else if c.Cache.LRULowWatermarkPercent > 100 {
		add("cache.lru_low_watermark_percent", fmt.Sprintf("must be <= 100, got %d", c.Cache.LRULowWatermarkPercent))
	}
	if c.Cache.LRUHighWatermarkPercent < 0 {
		add("cache.lru_high_watermark_percent", fmt.Sprintf("must be >= 0, got %d", c.Cache.LRUHighWatermarkPercent))
	} else if c.Cache.LRUHighWatermarkPercent > 100 {
		add("cache.lru_high_watermark_percent", fmt.Sprintf("must be <= 100, got %d", c.Cache.LRUHighWatermarkPercent))
	}
	if c.Cache.LRULowWatermarkPercent >= 0 &&
		c.Cache.LRULowWatermarkPercent <= 100 &&
		c.Cache.LRUHighWatermarkPercent >= 0 &&
		c.Cache.LRUHighWatermarkPercent <= 100 &&
		c.Cache.LRUHighWatermarkPercent <= c.Cache.LRULowWatermarkPercent {
		add(
			"cache.lru_high_watermark_percent",
			fmt.Sprintf(
				"(%d) must be greater than cache.lru_low_watermark_percent (%d)",
				c.Cache.LRUHighWatermarkPercent,
				c.Cache.LRULowWatermarkPercent,
			),
		)
	}

	// Database.
	if strings.TrimSpace(c.Database.DSN) == "" {
		add("database.dsn", "must be set to a PostgreSQL connection URL")
	}
	if c.Database.Driver != "postgres" {
		add("database.driver", fmt.Sprintf("must be postgres, got %q", c.Database.Driver))
	}
	if c.Database.MaxOpenConns < 1 {
		add("database.max_open_conns", fmt.Sprintf("must be >= 1, got %d", c.Database.MaxOpenConns))
	}
	if c.Database.MaxIdleConns < 0 {
		add("database.max_idle_conns", fmt.Sprintf("must be >= 0, got %d", c.Database.MaxIdleConns))
	}
	if c.Database.MaxIdleConns > c.Database.MaxOpenConns {
		add("database.max_idle_conns", fmt.Sprintf("(%d) must not exceed max_open_conns (%d)", c.Database.MaxIdleConns, c.Database.MaxOpenConns))
	}

	// Filecoin network.
	switch strings.ToLower(c.Filecoin.Network) {
	case "calibration", "mainnet":
	default:
		add("filecoin.network", fmt.Sprintf("must be calibration or mainnet, got %q", c.Filecoin.Network))
	}
	if msg := validateRPCURL(c.Filecoin.RPCURL); msg != "" {
		add("filecoin.rpc_url", msg)
	}
	if strings.TrimSpace(c.Filecoin.PrivateKey) == "" {
		add("filecoin.private_key", "must be non-empty")
	}
	if !providerselect.Tier(c.Filecoin.AnchorProviderTier).Valid() {
		add("filecoin.anchor_provider_tier", "must be approved, endorsed, or none")
	}
	if c.Filecoin.UploadSpeedTest.AutoScope != "trusted" && c.Filecoin.UploadSpeedTest.AutoScope != "all" {
		add("filecoin.upload_speed_test.auto_scope", "must be trusted or all")
	}
	if c.Filecoin.UploadSpeedTest.RetestInterval < 0 {
		add("filecoin.upload_speed_test.retest_interval", "must be >= 0")
	}
	if !model.ValidStorageCopies(c.Filecoin.DefaultCopies) {
		if c.Filecoin.DefaultCopies < model.StorageCopiesMin {
			add("filecoin.default_copies", fmt.Sprintf("must be >= %d, got %d", model.StorageCopiesMin, c.Filecoin.DefaultCopies))
		} else {
			add("filecoin.default_copies", fmt.Sprintf("must be <= %d, got %d", model.StorageCopiesMax, c.Filecoin.DefaultCopies))
		}
	}
	if c.Filecoin.Observability.Interval <= 0 {
		add("filecoin.observability.interval", fmt.Sprintf("must be > 0, got %s", c.Filecoin.Observability.Interval))
	}
	if c.Filecoin.Observability.Timeout <= 0 {
		add("filecoin.observability.timeout", fmt.Sprintf("must be > 0, got %s", c.Filecoin.Observability.Timeout))
	}
	if c.Filecoin.Observability.Concurrency < 1 {
		add("filecoin.observability.concurrency", fmt.Sprintf("must be >= 1, got %d", c.Filecoin.Observability.Concurrency))
	}

	// S3 region.
	if strings.TrimSpace(c.S3.Region) == "" {
		add("s3.region", "must be non-empty")
	}
	if c.S3.MaxBucketsPerUser < 1 {
		add("s3.max_buckets_per_user", fmt.Sprintf("must be >= 1, got %d", c.S3.MaxBucketsPerUser))
	}

	// Universal task engine.
	tasks := c.Worker.Tasks
	if tasks.Concurrency < 1 {
		add("worker.tasks.concurrency", fmt.Sprintf("must be >= 1, got %d", tasks.Concurrency))
	}
	if tasks.PollInterval <= 0 {
		add("worker.tasks.poll_interval", fmt.Sprintf("must be > 0, got %s", tasks.PollInterval))
	}
	if tasks.LeaseDuration <= 0 {
		add("worker.tasks.lease_duration", fmt.Sprintf("must be > 0, got %s", tasks.LeaseDuration))
	}
	if tasks.LeaseDuration <= tasks.PollInterval {
		add("worker.tasks.lease_duration", "must be greater than worker.tasks.poll_interval")
	}
	if tasks.UploadConcurrency < 1 {
		add("worker.tasks.upload_concurrency", fmt.Sprintf("must be >= 1, got %d", tasks.UploadConcurrency))
	}
	if tasks.CommitMaxPieces < 1 || tasks.CommitMaxPieces > MaxCommitMaxPieces {
		add("worker.tasks.commit_max_pieces", fmt.Sprintf("must be between 1 and %d, got %d", MaxCommitMaxPieces, tasks.CommitMaxPieces))
	}
	if tasks.CommitMaxWait < 0 || tasks.CommitMaxWait > MaxCommitMaxWait {
		add("worker.tasks.commit_max_wait", fmt.Sprintf("must be between 0s and %s, got %s", MaxCommitMaxWait, tasks.CommitMaxWait))
	}
	if tasks.RemovalMaxPieces < 1 || tasks.RemovalMaxPieces > MaxRemovalMaxPieces {
		add("worker.tasks.removal_max_pieces", fmt.Sprintf("must be between 1 and %d, got %d", MaxRemovalMaxPieces, tasks.RemovalMaxPieces))
	}
	if tasks.RemovalMaxWait < 0 || tasks.RemovalMaxWait > MaxRemovalMaxWait {
		add("worker.tasks.removal_max_wait", fmt.Sprintf("must be between 0s and %s, got %s", MaxRemovalMaxWait, tasks.RemovalMaxWait))
	}
	if tasks.CommitMaxBacklog < tasks.CommitMaxPieces {
		add("worker.tasks.commit_max_backlog", fmt.Sprintf("must be >= worker.tasks.commit_max_pieces (%d), got %d", tasks.CommitMaxPieces, tasks.CommitMaxBacklog))
	}

	// Logging.
	switch c.Logging.Level {
	case "debug", "info", "warn", "error":
	default:
		add("logging.level", fmt.Sprintf("must be one of [debug, info, warn, error], got %q", c.Logging.Level))
	}
	switch c.Logging.Format {
	case "json", "text":
	default:
		add("logging.format", fmt.Sprintf("must be json or text, got %q", c.Logging.Format))
	}
	switch c.Logging.S3Access.Level {
	case "debug", "info", "warn", "error":
	default:
		add("logging.s3_access.level", fmt.Sprintf("must be one of [debug, info, warn, error], got %q", c.Logging.S3Access.Level))
	}

	// Admin.
	if strings.TrimSpace(c.Admin.Addr) == "" {
		add("admin.addr", "must be non-empty")
	}
	for _, proxy := range c.Admin.TrustedProxies {
		if !validIPOrCIDR(proxy) {
			add("admin.trusted_proxies", fmt.Sprintf("must contain only IP or CIDR values, got %q", proxy))
		}
	}
	if c.Admin.Auth.Enabled {
		if strings.TrimSpace(c.Admin.Auth.Username) == "" {
			add("admin.auth.username", "must be non-empty when admin auth is enabled")
		}
		if strings.TrimSpace(c.Admin.Auth.PasswordHash) == "" {
			add("admin.auth.password_hash", "must be non-empty when admin auth is enabled")
		} else if _, err := bcrypt.Cost([]byte(c.Admin.Auth.PasswordHash)); err != nil {
			add("admin.auth.password_hash", "must be a valid bcrypt hash")
		}
		if strings.TrimSpace(c.Admin.Auth.SessionSecret) == "" {
			add("admin.auth.session_secret", "must be non-empty when admin auth is enabled")
		}
		if c.Admin.Auth.SessionTTL <= 0 {
			add("admin.auth.session_ttl", "must be positive when admin auth is enabled")
		}
	}

	return errs
}

func splitEnvList(value string) []string {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	parts := strings.Split(value, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		item := strings.TrimSpace(part)
		if item != "" {
			out = append(out, item)
		}
	}
	return out
}

func validIPOrCIDR(value string) bool {
	value = strings.TrimSpace(value)
	if value == "" {
		return false
	}
	if _, err := netip.ParsePrefix(value); err == nil {
		return true
	}
	_, err := netip.ParseAddr(value)
	return err == nil
}

func validateListenAddress(addr string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return "must be non-empty"
	}
	_, portText, err := net.SplitHostPort(addr)
	if err != nil {
		return "must be a host:port address such as :8080"
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return "port must be between 1 and 65535"
	}
	return ""
}

func validateRPCURL(rawURL string) string {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return "must be non-empty"
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "must be an absolute URL"
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https", "ws", "wss":
	default:
		return "scheme must be one of [http, https, ws, wss]"
	}
	return ""
}

// Validate checks the Config for invalid or missing values and returns all
// validation errors joined together so the operator can fix them in one pass.
func (c *Config) Validate() error {
	fieldErrs := c.FieldValidationErrors()
	errs := make([]error, 0, len(fieldErrs))
	for _, fieldErr := range fieldErrs {
		errs = append(errs, fieldErr)
	}
	return errors.Join(errs...)
}
