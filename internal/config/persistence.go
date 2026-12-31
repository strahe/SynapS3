package config

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/pelletier/go-toml/v2"
)

const generatedConfigFileName = "config.toml"

// Source describes the config file SynapS3 should read from and persist to.
type Source struct {
	Path             string
	Explicit         bool
	Exists           bool
	GeneratedDefault bool
}

// InitOptions controls app data directory initialization.
type InitOptions struct {
	Dir string
}

// InitResult describes the paths created by app data directory initialization.
type InitResult struct {
	Dir                  string
	ConfigPath           string
	CacheDir             string
	DefaultDir           bool
	AdminInitialPassword string
}

// FieldError is a validation error tied to a dotted config field path.
type FieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

func (e FieldError) Error() string {
	if e.Field == "" {
		return e.Message
	}
	return e.Field + " " + e.Message
}

// ResolveSource chooses the config source for startup and settings persistence.
func ResolveSource(path string, explicit bool) (Source, error) {
	if explicit {
		absPath, err := filepath.Abs(path)
		if err != nil {
			return Source{}, fmt.Errorf("resolving config path %s: %w", path, err)
		}
		exists, err := fileExists(absPath)
		if err != nil {
			return Source{}, err
		}
		return Source{Path: absPath, Explicit: true, Exists: exists}, nil
	}

	appDataDir, err := defaultAppDataDir()
	if err != nil {
		return Source{}, err
	}
	defaultPath := filepath.Join(appDataDir, generatedConfigFileName)
	exists, err := fileExists(defaultPath)
	if err != nil {
		return Source{}, err
	}
	return Source{Path: defaultPath, Exists: exists, GeneratedDefault: true}, nil
}

// InitAppDataDir creates a reference config file and runtime directories.
func InitAppDataDir(opts InitOptions) (InitResult, error) {
	appDir := strings.TrimSpace(opts.Dir)
	defaultDir := appDir == ""
	if defaultDir {
		var err error
		appDir, err = defaultAppDataDir()
		if err != nil {
			return InitResult{}, err
		}
	} else {
		absDir, err := filepath.Abs(appDir)
		if err != nil {
			return InitResult{}, fmt.Errorf("resolving app data directory %s: %w", appDir, err)
		}
		appDir = absDir
	}

	result := InitResult{
		Dir:        appDir,
		ConfigPath: filepath.Join(appDir, generatedConfigFileName),
		CacheDir:   filepath.Join(appDir, "cache"),
		DefaultDir: defaultDir,
	}

	exists, err := fileExists(result.ConfigPath)
	if err != nil {
		return InitResult{}, err
	}
	if exists {
		return InitResult{}, fmt.Errorf("config file %s already exists; back it up or delete it before running init again", result.ConfigPath)
	}
	auth, err := NewAdminAuthBootstrap()
	if err != nil {
		return InitResult{}, err
	}
	result.AdminInitialPassword = auth.Password

	for _, dir := range []string{result.Dir, result.CacheDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return InitResult{}, fmt.Errorf("creating directory %s: %w", dir, err)
		}
	}

	if err := writeInitConfig(result.ConfigPath, result.Dir, auth); err != nil {
		return InitResult{}, err
	}

	return result, nil
}

// LoadSource reads configuration from a resolved source.
func LoadSource(src Source) (*Config, error) {
	return Load(src.Path)
}

// PersistedFieldPresence records which of these fields an existing TOML file
// sets.
type PersistedFieldPresence struct {
	FilecoinPrivateKey     bool
	DatabaseDriver         bool
	DatabaseDSN            bool
	DatabaseMaxOpen        bool
	DatabaseMaxIdle        bool
	CacheDir               bool
	AdminAddr              bool
	AdminTrustedProxies    bool
	AdminAuthEnabled       bool
	AdminAuthUsername      bool
	AdminAuthPasswordHash  bool
	AdminAuthSessionSecret bool
	AdminAuthSessionTTL    bool
}

// Save writes a generated TOML config file. Existing custom comments and formatting are not preserved.
func Save(path string, cfg *Config) error {
	return save(path, cfg, saveOptions{})
}

// SaveForSettings writes settings TOML. Fields that presence marks absent stay
// commented out, except admin.auth.enabled and admin.auth.username.
func SaveForSettings(path string, cfg *Config, presence PersistedFieldPresence) error {
	return save(path, cfg, saveOptions{presence: &presence})
}

func writeInitConfig(path, appDir string, auth AdminAuthBootstrap) error {
	data, err := renderInitConfig(appDir, auth)
	if err != nil {
		return err
	}

	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if os.IsExist(err) {
			return fmt.Errorf("config file %s already exists; back it up or delete it before running init again", path)
		}
		return fmt.Errorf("creating config file %s: %w", path, err)
	}
	created := false
	defer func() {
		if !created {
			_ = f.Close()
			_ = os.Remove(path)
		}
	}()

	if _, err := f.Write([]byte(data)); err != nil {
		return fmt.Errorf("writing config file %s: %w", path, err)
	}
	if err := syncFile(f); err != nil {
		return fmt.Errorf("syncing config file %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("closing config file %s: %w", path, err)
	}
	dir := filepath.Dir(path)
	if err := syncDir(dir); err != nil {
		return fmt.Errorf("syncing config directory %s: %w", dir, err)
	}
	created = true
	return nil
}

type initSectionDescriptor struct {
	Name   string
	Fields []initFieldDescriptor
}

type initFieldDescriptor struct {
	Field   string
	Key     string
	Value   any
	Enabled bool
	Notes   []string
}

func renderInitConfig(appDir string, auth AdminAuthBootstrap) (string, error) {
	defaults := defaultConfig()
	defaults.Cache.Dir = filepath.Join(appDir, "cache")
	defaults.Admin.Auth.PasswordHash = auth.PasswordHash
	defaults.Admin.Auth.SessionSecret = auth.SessionSecret
	return renderTOMLConfig(defaults, PersistedFieldPresence{
		FilecoinPrivateKey:     true,
		DatabaseDSN:            true,
		CacheDir:               true,
		AdminAuthEnabled:       true,
		AdminAuthUsername:      true,
		AdminAuthPasswordHash:  true,
		AdminAuthSessionSecret: true,
	}, false)
}

func renderSavedConfig(cfg *Config, presence PersistedFieldPresence) (string, error) {
	return renderTOMLConfig(cfg, presence, true)
}

func renderTOMLConfig(cfg *Config, presence PersistedFieldPresence, saveMode bool) (string, error) {
	sections := []initSectionDescriptor{
		{
			Name: "server",
			Fields: []initFieldDescriptor{
				{Field: "server.port", Key: "port", Value: cfg.Server.Port, Enabled: saveMode},
				{Field: "server.max_connections", Key: "max_connections", Value: cfg.Server.MaxConnections, Enabled: saveMode},
				{Field: "server.max_requests", Key: "max_requests", Value: cfg.Server.MaxRequests, Enabled: saveMode},
				{Field: "server.read_stall_timeout", Key: "read_stall_timeout", Value: cfg.Server.ReadStallTimeout.String(), Enabled: saveMode},
				{Field: "server.write_stall_timeout", Key: "write_stall_timeout", Value: cfg.Server.WriteStallTimeout.String(), Enabled: saveMode},
			},
		},
		{
			Name: "server.tls",
			Fields: []initFieldDescriptor{
				{Field: "server.tls.enabled", Key: "enabled", Value: cfg.Server.TLS.Enabled, Enabled: saveMode},
				{Field: "server.tls.cert_file", Key: "cert_file", Value: cfg.Server.TLS.CertFile, Enabled: saveMode, Notes: []string{"Required when server.tls.enabled is true."}},
				{Field: "server.tls.key_file", Key: "key_file", Value: cfg.Server.TLS.KeyFile, Enabled: saveMode, Notes: []string{"Required when server.tls.enabled is true."}},
			},
		},
		{
			Name: "s3",
			Fields: []initFieldDescriptor{
				{Field: "s3.region", Key: "region", Value: cfg.S3.Region, Enabled: saveMode},
				{Field: "s3.max_buckets_per_user", Key: "max_buckets_per_user", Value: cfg.S3.MaxBucketsPerUser, Enabled: saveMode},
				{Field: "s3.encrypt_new_buckets", Key: "encrypt_new_buckets", Value: cfg.S3.EncryptNewBuckets, Enabled: saveMode},
			},
		},
		{
			Name: "filecoin",
			Fields: []initFieldDescriptor{
				{Field: "filecoin.network", Key: "network", Value: cfg.Filecoin.Network, Enabled: saveMode, Notes: []string{"Allowed: calibration, mainnet."}},
				{Field: "filecoin.rpc_url", Key: "rpc_url", Value: cfg.Filecoin.RPCURL, Enabled: saveMode},
				{Field: "filecoin.private_key", Key: "private_key", Value: cfg.Filecoin.PrivateKey, Enabled: !saveMode || presence.FilecoinPrivateKey, Notes: []string{"Required before serving unless SYNAPS3_FILECOIN_PRIVATE_KEY is set."}},
				{Field: "filecoin.with_cdn", Key: "with_cdn", Value: cfg.Filecoin.WithCDN, Enabled: saveMode},
				{Field: "filecoin.allow_private_networks", Key: "allow_private_networks", Value: cfg.Filecoin.AllowPrivateNetworks, Enabled: saveMode, Notes: []string{"Enable only for trusted private deployments."}},
				{Field: "filecoin.anchor_provider_tier", Key: "anchor_provider_tier", Value: cfg.Filecoin.AnchorProviderTier, Enabled: saveMode, Notes: []string{"approved | endorsed | none. Restart required."}},
				{Field: "filecoin.default_copies", Key: "default_copies", Value: cfg.Filecoin.DefaultCopies, Enabled: saveMode, Notes: []string{fmt.Sprintf("Allowed range: 1-%d.", MaxFilecoinDefaultCopies)}},
			},
		},
		{
			Name: "filecoin.upload_speed_test",
			Fields: []initFieldDescriptor{
				{Field: "filecoin.upload_speed_test.auto_scope", Key: "auto_scope", Value: cfg.Filecoin.UploadSpeedTest.AutoScope, Enabled: saveMode, Notes: []string{"trusted | all. Restart required."}},
				{Field: "filecoin.upload_speed_test.retest_interval", Key: "retest_interval", Value: cfg.Filecoin.UploadSpeedTest.RetestInterval.String(), Enabled: saveMode},
			},
		},
		{
			Name: "filecoin.observability",
			Fields: []initFieldDescriptor{
				{Field: "filecoin.observability.interval", Key: "interval", Value: cfg.Filecoin.Observability.Interval.String(), Enabled: saveMode},
				{Field: "filecoin.observability.timeout", Key: "timeout", Value: cfg.Filecoin.Observability.Timeout.String(), Enabled: saveMode},
				{Field: "filecoin.observability.concurrency", Key: "concurrency", Value: cfg.Filecoin.Observability.Concurrency, Enabled: saveMode},
			},
		},
		{
			Name: "database",
			Fields: []initFieldDescriptor{
				{Field: "database.driver", Key: "driver", Value: cfg.Database.Driver, Enabled: presence.DatabaseDriver, Notes: []string{"Allowed: postgres."}},
				{Field: "database.dsn", Key: "dsn", Value: cfg.Database.DSN, Enabled: !saveMode || presence.DatabaseDSN, Notes: []string{"Example: postgres://synaps3:PASSWORD@127.0.0.1:5432/synaps3?sslmode=disable", "Required before serving unless SYNAPS3_DATABASE_DSN is set."}},
				{Field: "database.max_open_conns", Key: "max_open_conns", Value: cfg.Database.MaxOpenConns, Enabled: saveMode && presence.DatabaseMaxOpen},
				{Field: "database.max_idle_conns", Key: "max_idle_conns", Value: cfg.Database.MaxIdleConns, Enabled: saveMode && presence.DatabaseMaxIdle},
			},
		},
		{
			Name: "cache",
			Fields: []initFieldDescriptor{
				{Field: "cache.dir", Key: "dir", Value: cfg.Cache.Dir, Enabled: !saveMode || presence.CacheDir, Notes: []string{"Enabled so this installation uses the initialized cache directory."}},
				{Field: "cache.max_size_gb", Key: "max_size_gb", Value: cfg.Cache.MaxSizeGB, Enabled: saveMode},
				{Field: "cache.eviction_policy", Key: "eviction_policy", Value: cfg.Cache.EvictionPolicy, Enabled: saveMode, Notes: []string{"Allowed: lru, after_upload, none."}},
				{Field: "cache.lru_high_watermark_percent", Key: "lru_high_watermark_percent", Value: cfg.Cache.LRUHighWatermarkPercent, Enabled: saveMode},
				{Field: "cache.lru_low_watermark_percent", Key: "lru_low_watermark_percent", Value: cfg.Cache.LRULowWatermarkPercent, Enabled: saveMode},
			},
		},
		{
			Name: "worker.tasks",
			Fields: []initFieldDescriptor{
				{Field: "worker.tasks.concurrency", Key: "concurrency", Value: cfg.Worker.Tasks.Concurrency, Enabled: saveMode},
				{Field: "worker.tasks.poll_interval", Key: "poll_interval", Value: cfg.Worker.Tasks.PollInterval.String(), Enabled: saveMode},
				{Field: "worker.tasks.lease_duration", Key: "lease_duration", Value: cfg.Worker.Tasks.LeaseDuration.String(), Enabled: saveMode},
				{Field: "worker.tasks.upload_concurrency", Key: "upload_concurrency", Value: cfg.Worker.Tasks.UploadConcurrency, Enabled: saveMode},
				{Field: "worker.tasks.commit_max_pieces", Key: "commit_max_pieces", Value: cfg.Worker.Tasks.CommitMaxPieces, Enabled: saveMode},
				{Field: "worker.tasks.commit_max_wait", Key: "commit_max_wait", Value: cfg.Worker.Tasks.CommitMaxWait.String(), Enabled: saveMode},
				{Field: "worker.tasks.removal_max_pieces", Key: "removal_max_pieces", Value: cfg.Worker.Tasks.RemovalMaxPieces, Enabled: saveMode},
				{Field: "worker.tasks.removal_max_wait", Key: "removal_max_wait", Value: cfg.Worker.Tasks.RemovalMaxWait.String(), Enabled: saveMode},
				{Field: "worker.tasks.commit_max_backlog", Key: "commit_max_backlog", Value: cfg.Worker.Tasks.CommitMaxBacklog, Enabled: saveMode},
				{Field: "worker.tasks.commit_seal_on_cache_pressure", Key: "commit_seal_on_cache_pressure", Value: cfg.Worker.Tasks.CommitSealOnCachePressure, Enabled: saveMode},
			},
		},
		{
			Name: "logging",
			Fields: []initFieldDescriptor{
				{Field: "logging.level", Key: "level", Value: cfg.Logging.Level, Enabled: saveMode, Notes: []string{"Allowed: debug, info, warn, error."}},
				{Field: "logging.format", Key: "format", Value: cfg.Logging.Format, Enabled: saveMode, Notes: []string{"Allowed: json, text."}},
			},
		},
		{
			Name: "logging.s3_access",
			Fields: []initFieldDescriptor{
				{Field: "logging.s3_access.enabled", Key: "enabled", Value: cfg.Logging.S3Access.Enabled, Enabled: saveMode},
				{Field: "logging.s3_access.level", Key: "level", Value: cfg.Logging.S3Access.Level, Enabled: saveMode, Notes: []string{"Allowed: debug, info, warn, error."}},
			},
		},
		{
			Name: "admin",
			Fields: []initFieldDescriptor{
				{Field: "admin.addr", Key: "addr", Value: cfg.Admin.Addr, Enabled: saveMode && presence.AdminAddr},
				{Field: "admin.trusted_proxies", Key: "trusted_proxies", Value: cfg.Admin.TrustedProxies, Enabled: presence.AdminTrustedProxies, Notes: []string{"Use only for proxies that strip untrusted forwarded headers."}},
			},
		},
		{
			Name: "admin.auth",
			Fields: []initFieldDescriptor{
				{Field: "admin.auth.enabled", Key: "enabled", Value: cfg.Admin.Auth.Enabled, Enabled: saveMode || presence.AdminAuthEnabled},
				{Field: "admin.auth.username", Key: "username", Value: cfg.Admin.Auth.Username, Enabled: saveMode || presence.AdminAuthUsername},
				{Field: "admin.auth.password_hash", Key: "password_hash", Value: cfg.Admin.Auth.PasswordHash, Enabled: presence.AdminAuthPasswordHash, Notes: []string{"Generated by synaps3 init or synaps3 admin-auth reset-password."}},
				{Field: "admin.auth.session_secret", Key: "session_secret", Value: cfg.Admin.Auth.SessionSecret, Enabled: presence.AdminAuthSessionSecret, Notes: []string{"Secret used to sign Admin UI session cookies."}},
				{Field: "admin.auth.session_ttl", Key: "session_ttl", Value: cfg.Admin.Auth.SessionTTL.String(), Enabled: saveMode && presence.AdminAuthSessionTTL},
			},
		},
	}

	var b bytes.Buffer
	b.WriteString("# SynapS3 configuration\n")
	if saveMode {
		b.WriteString("# Generated by SynapS3 settings persistence.\n")
	} else {
		b.WriteString("# Generated by synaps3 init.\n")
		b.WriteString("# Commented values show built-in defaults. Uncomment a value to override it.\n")
	}
	b.WriteString("# Environment variables listed below override config values and built-in defaults.\n\n")
	for i, section := range sections {
		if i > 0 {
			b.WriteByte('\n')
		}
		if err := renderTOMLSection(&b, section); err != nil {
			return "", err
		}
	}
	var parsed map[string]any
	if err := toml.Unmarshal(b.Bytes(), &parsed); err != nil {
		return "", fmt.Errorf("validating generated config: %w", err)
	}
	return b.String(), nil
}

func renderTOMLSection(b *bytes.Buffer, section initSectionDescriptor) error {
	writeTOMLValueLine(b, false, "["+section.Name+"]")
	for i, field := range section.Fields {
		if i > 0 {
			b.WriteByte('\n')
		}
		if err := renderTOMLField(b, field); err != nil {
			return err
		}
	}
	return nil
}

func renderTOMLField(b *bytes.Buffer, field initFieldDescriptor) error {
	meta := fieldMetadataByPath[field.Field]
	writeTOMLComment(b, meta.Description)
	if meta.Env != "" {
		writeTOMLComment(b, "Env: "+meta.Env)
	}
	for _, note := range field.Notes {
		writeTOMLComment(b, note)
	}
	value := field.Value
	if !field.Enabled && meta.Secret {
		value = ""
	}
	values, _ := value.([]string)
	if s, ok := value.(string); ok {
		values = []string{s}
	}
	for _, s := range values {
		if !utf8.ValidString(s) {
			return fmt.Errorf("encoding config field %s: invalid UTF-8", field.Field)
		}
	}
	encoded, err := toml.Marshal(map[string]any{field.Key: value})
	if err != nil {
		return fmt.Errorf("encoding config field %s: %w", field.Field, err)
	}
	writeTOMLValueLine(b, !field.Enabled, strings.TrimSuffix(string(encoded), "\n"))
	return nil
}

func writeTOMLComment(b *bytes.Buffer, text string) {
	if strings.TrimSpace(text) == "" {
		return
	}
	b.WriteString("# ")
	b.WriteString(text)
	b.WriteByte('\n')
}

func writeTOMLValueLine(b *bytes.Buffer, commented bool, text string) {
	if commented {
		b.WriteString("# ")
	}
	b.WriteString(text)
	b.WriteByte('\n')
}

func save(path string, cfg *Config, opts saveOptions) error {
	presence := fullPersistedFieldPresence()
	if opts.presence != nil {
		presence = *opts.presence
	}
	normalized := *cfg
	normalized.Normalize()
	data, err := renderSavedConfig(&normalized, presence)
	if err != nil {
		return err
	}

	dir := filepath.Dir(path)
	if dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("creating config directory %s: %w", dir, err)
		}
	}

	if err := replaceFile(path, ".synaps3-config-*.tmp", []byte(data), 0o600); err != nil {
		return fmt.Errorf("replacing config file %s: %w", path, err)
	}
	return nil
}

var (
	syncFile = (*os.File).Sync
	syncDir  = fsyncDir
)

// DirSyncError reports a file that was renamed into place while syncing its
// directory failed, so the new file may not survive a power loss.
type DirSyncError struct{ Err error }

func (e *DirSyncError) Error() string { return e.Err.Error() }

func (e *DirSyncError) Unwrap() error { return e.Err }

// replaceFile atomically replaces path with data, syncing the file before the
// rename and its directory after. tempPattern names the temporary file as in
// os.CreateTemp. A failed directory sync returns a *DirSyncError.
func replaceFile(path, tempPattern string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, tempPattern)
	if err != nil {
		return fmt.Errorf("creating temporary file: %w", err)
	}
	tmpName := tmp.Name()
	renamed := false
	defer func() {
		if !renamed {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()

	if err := tmp.Chmod(mode); err != nil {
		return fmt.Errorf("setting temporary file permissions: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		return fmt.Errorf("writing temporary file: %w", err)
	}
	if err := syncFile(tmp); err != nil {
		return fmt.Errorf("syncing temporary file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("closing temporary file: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("renaming temporary file: %w", err)
	}
	renamed = true
	if err := syncDir(dir); err != nil {
		return &DirSyncError{Err: fmt.Errorf("syncing directory %s: %w", dir, err)}
	}
	return nil
}

func fsyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

type saveOptions struct {
	presence *PersistedFieldPresence
}

// LoadFileForSettings reads TOML for settings persistence without environment
// overlays. Runtime defaults are applied for validation and UI display, while
// field presence lets settings writes preserve omitted TOML fields.
func LoadFileForSettings(path string) (*Config, PersistedFieldPresence, error) {
	exists, err := fileExists(path)
	if err != nil {
		return nil, PersistedFieldPresence{}, err
	}
	cfg, presence, err := loadWithOptions(path, false, true)
	if err != nil {
		return nil, PersistedFieldPresence{}, err
	}
	if !exists {
		presence = fullPersistedFieldPresence()
	}
	return cfg, presence, nil
}

func fileExists(path string) (bool, error) {
	if path == "" {
		return false, nil
	}
	info, err := os.Stat(path)
	if err == nil {
		if info.IsDir() {
			return false, fmt.Errorf("config path %s is a directory", path)
		}
		return true, nil
	}
	if os.IsNotExist(err) {
		return false, nil
	}
	return false, fmt.Errorf("checking config path %s: %w", path, err)
}

func fullPersistedFieldPresence() PersistedFieldPresence {
	return PersistedFieldPresence{
		FilecoinPrivateKey:     true,
		DatabaseDriver:         true,
		DatabaseDSN:            true,
		DatabaseMaxOpen:        true,
		DatabaseMaxIdle:        true,
		CacheDir:               true,
		AdminAddr:              true,
		AdminTrustedProxies:    true,
		AdminAuthEnabled:       true,
		AdminAuthUsername:      true,
		AdminAuthPasswordHash:  true,
		AdminAuthSessionSecret: true,
		AdminAuthSessionTTL:    true,
	}
}
