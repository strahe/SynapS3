package config

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"
)

func TestResolveSource_ExplicitPathWinsEvenWhenMissing(t *testing.T) {
	home := t.TempDir()
	withUserHomeDir(t, home)
	dir := t.TempDir()
	t.Chdir(dir)

	cfgPath := "custom.toml"
	src, err := ResolveSource(cfgPath, true)
	if err != nil {
		t.Fatalf("ResolveSource() error = %v", err)
	}

	wantPath := filepath.Join(dir, cfgPath)
	if src.Path != wantPath {
		t.Fatalf("Path = %q, want %q", src.Path, wantPath)
	}
	if !src.Explicit {
		t.Fatal("Explicit = false, want true")
	}
	if src.Exists {
		t.Fatal("Exists = true, want false")
	}
	if src.GeneratedDefault {
		t.Fatal("GeneratedDefault = true, want false")
	}
}

func TestResolveSource_DefaultIgnoresExistingConfigTOMLInWorkingDirectory(t *testing.T) {
	home := t.TempDir()
	withUserHomeDir(t, home)
	dir := t.TempDir()
	t.Chdir(dir)

	if err := os.WriteFile("config.toml", []byte("[server]\nport = \":9999\"\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	src, err := ResolveSource("config.toml", false)
	if err != nil {
		t.Fatalf("ResolveSource() error = %v", err)
	}

	want := filepath.Join(home, ".synaps3", "config.toml")
	if src.Path != want {
		t.Fatalf("Path = %q, want %q", src.Path, want)
	}
	if src.Explicit {
		t.Fatal("Explicit = true, want false")
	}
	if src.Exists {
		t.Fatal("Exists = true, want false")
	}
	if !src.GeneratedDefault {
		t.Fatal("GeneratedDefault = false, want true")
	}
}

func TestResolveSource_DefaultFallsBackToAppDataConfig(t *testing.T) {
	home := t.TempDir()
	withUserHomeDir(t, home)
	t.Chdir(t.TempDir())

	src, err := ResolveSource("config.toml", false)
	if err != nil {
		t.Fatalf("ResolveSource() error = %v", err)
	}

	want := filepath.Join(home, ".synaps3", "config.toml")
	if src.Path != want {
		t.Fatalf("Path = %q, want %q", src.Path, want)
	}
	if src.Explicit {
		t.Fatal("Explicit = true, want false")
	}
	if src.Exists {
		t.Fatal("Exists = true, want false")
	}
	if !src.GeneratedDefault {
		t.Fatal("GeneratedDefault = false, want true")
	}
}

func TestInitAppDataDir_DefaultCreatesReferenceConfigAndRuntimeDirs(t *testing.T) {
	home := t.TempDir()
	withUserHomeDir(t, home)

	result, err := InitAppDataDir(InitOptions{})
	if err != nil {
		t.Fatalf("InitAppDataDir() error = %v", err)
	}

	wantDir := filepath.Join(home, ".synaps3")
	if result.Dir != wantDir {
		t.Fatalf("Dir = %q, want %q", result.Dir, wantDir)
	}
	if result.ConfigPath != filepath.Join(wantDir, "config.toml") {
		t.Fatalf("ConfigPath = %q, want config.toml under app data dir", result.ConfigPath)
	}
	if !result.DefaultDir {
		t.Fatal("DefaultDir = false, want true")
	}
	for _, path := range []string{result.Dir, result.CacheDir} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("Stat(%q): %v", path, err)
		}
		if !info.IsDir() {
			t.Fatalf("%q is not a directory", path)
		}
		if got := info.Mode().Perm(); got != 0o700 {
			t.Fatalf("%q mode = %o, want 700", path, got)
		}
	}
	info, err := os.Stat(result.ConfigPath)
	if err != nil {
		t.Fatalf("Stat(%q): %v", result.ConfigPath, err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("config mode = %o, want 600", got)
	}

	loaded, err := Load(result.ConfigPath)
	if err != nil {
		t.Fatalf("Load(%q): %v", result.ConfigPath, err)
	}
	if _, err := os.Stat(filepath.Join(wantDir, "db")); !os.IsNotExist(err) {
		t.Fatalf("init created a database directory: %v", err)
	}
	if loaded.Database.Driver != "postgres" || loaded.Database.DSN != "" {
		t.Fatalf("Database = %q %q, want postgres with the DSN left to the operator", loaded.Database.Driver, loaded.Database.DSN)
	}
	if loaded.Cache.Dir != filepath.Join(wantDir, "cache") {
		t.Fatalf("Cache.Dir = %q, want %q", loaded.Cache.Dir, filepath.Join(wantDir, "cache"))
	}
	if loaded.Admin.Auth.Username != "admin" {
		t.Fatalf("Admin.Auth.Username = %q, want admin", loaded.Admin.Auth.Username)
	}
	if loaded.Admin.Auth.PasswordHash == "" {
		t.Fatal("Admin.Auth.PasswordHash is empty")
	}
	if _, err := bcrypt.Cost([]byte(loaded.Admin.Auth.PasswordHash)); err != nil {
		t.Fatalf("Admin.Auth.PasswordHash is not a bcrypt hash: %v", err)
	}
	if loaded.Admin.Auth.SessionSecret == "" {
		t.Fatal("Admin.Auth.SessionSecret is empty")
	}
	if len(result.AdminInitialPassword) != 20 {
		t.Fatalf("admin password length = %d, want 20", len(result.AdminInitialPassword))
	}
	configData, err := os.ReadFile(result.ConfigPath)
	if err != nil {
		t.Fatalf("ReadFile(%q): %v", result.ConfigPath, err)
	}
	if strings.Contains(string(configData), result.AdminInitialPassword) {
		t.Fatal("config must not contain the plaintext admin password")
	}
	defaults := defaultConfig()
	if loaded.Server.Port != defaults.Server.Port {
		t.Fatalf("Server.Port = %q, want default %q", loaded.Server.Port, defaults.Server.Port)
	}
	if loaded.Worker.Tasks.Concurrency != defaults.Worker.Tasks.Concurrency {
		t.Fatalf("Worker.Tasks.Concurrency = %d, want default %d", loaded.Worker.Tasks.Concurrency, defaults.Worker.Tasks.Concurrency)
	}
	if loaded.Worker.Tasks.UploadConcurrency != defaults.Worker.Tasks.UploadConcurrency {
		t.Fatalf("Worker.Tasks.UploadConcurrency = %d, want default %d", loaded.Worker.Tasks.UploadConcurrency, defaults.Worker.Tasks.UploadConcurrency)
	}
	if loaded.Logging.Level != defaults.Logging.Level {
		t.Fatalf("Logging.Level = %q, want default %q", loaded.Logging.Level, defaults.Logging.Level)
	}
	if loaded.Cache.MaxSizeGB != defaults.Cache.MaxSizeGB {
		t.Fatalf("Cache.MaxSizeGB = %d, want default %d", loaded.Cache.MaxSizeGB, defaults.Cache.MaxSizeGB)
	}
}

func TestInitAppDataDir_CustomDirCreatesReferenceConfigForThatDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "synaps3-data")

	result, err := InitAppDataDir(InitOptions{Dir: dir})
	if err != nil {
		t.Fatalf("InitAppDataDir() error = %v", err)
	}

	if result.Dir != dir {
		t.Fatalf("Dir = %q, want %q", result.Dir, dir)
	}
	if result.DefaultDir {
		t.Fatal("DefaultDir = true, want false")
	}
	loaded, err := Load(result.ConfigPath)
	if err != nil {
		t.Fatalf("Load(%q): %v", result.ConfigPath, err)
	}
	if loaded.Cache.Dir != filepath.Join(dir, "cache") {
		t.Fatalf("Cache.Dir = %q, want %q", loaded.Cache.Dir, filepath.Join(dir, "cache"))
	}
}

func TestInitAppDataDir_ExistingConfigFailsWithoutChangingContent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	original := []byte("[server]\nport = \":9999\"\n")
	if err := os.WriteFile(path, original, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	_, err := InitAppDataDir(InitOptions{Dir: dir})
	if err == nil {
		t.Fatal("expected existing config error")
	}
	data, readErr := os.ReadFile(path)
	if readErr != nil {
		t.Fatalf("ReadFile: %v", readErr)
	}
	if string(data) != string(original) {
		t.Fatalf("config changed to %q, want %q", data, original)
	}
}

func TestInitAppDataDir_WritesCommentedReferenceConfig(t *testing.T) {
	result, err := InitAppDataDir(InitOptions{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("InitAppDataDir() error = %v", err)
	}

	data, err := os.ReadFile(result.ConfigPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	text := string(data)
	for _, want := range []string{
		"# SynapS3 configuration",
		"[server]",
		"# port = ':8080'",
		"[server.tls]",
		"[worker.tasks]",
		"[logging]",
		"[logging.s3_access]",
		"[admin.auth]",
		"enabled = true",
		"username = 'admin'",
		"password_hash = ",
		"session_secret = ",
		"# session_ttl = '12h0m0s'",
		"[filecoin]",
		"private_key = ''",
		"# network = 'calibration'",
		"[database]",
		"# driver = 'postgres'",
		"dsn = ''",
		"# max_open_conns = 32",
		"[cache]",
		"dir = ",
		"# max_size_gb = 100",
		"Host and port where the S3-compatible API listens.",
		"Env: SYNAPS3_SERVER_PORT",
		"Default Filecoin replica target for buckets without their own replica policy, from 1 to 8.",
		"\n\n# Maximum concurrent TCP connections accepted by the S3 server.",
	} {
		assertConfigContains(t, text, want)
	}
	assertGeneratedTOMLOnlyEnablesInitFields(t, text)

	for _, disabled := range []string{
		"port = ':8080'",
		"network = 'calibration'",
		"level = 'info'",
		"format = 'text'",
		"max_open_conns = 4",
		"max_size_gb = 100",
		"eviction_policy = 'lru'",
		"lru_high_watermark_percent = 80",
		"lru_low_watermark_percent = 50",
	} {
		assertConfigLacksEnabledLine(t, text, disabled)
	}
}

func TestInitAppDataDir_CommentedFieldsCanBeUncommentedInPlace(t *testing.T) {
	result, err := InitAppDataDir(InitOptions{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("InitAppDataDir() error = %v", err)
	}

	data, err := os.ReadFile(result.ConfigPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	text := strings.ReplaceAll(string(data), "# port = ':8080'", "port = ':9191'")
	text = strings.ReplaceAll(text, "# level = 'info'", "level = 'debug'")
	text = strings.ReplaceAll(text, "# concurrency = 12", "concurrency = 6")
	if err := os.WriteFile(result.ConfigPath, []byte(text), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	loaded, err := Load(result.ConfigPath)
	if err != nil {
		t.Fatalf("Load(%q): %v", result.ConfigPath, err)
	}
	if loaded.Server.Port != ":9191" {
		t.Fatalf("Server.Port = %q, want :9191", loaded.Server.Port)
	}
	if loaded.Logging.Level != "debug" {
		t.Fatalf("Logging.Level = %q, want debug", loaded.Logging.Level)
	}
	if loaded.Worker.Tasks.Concurrency != 6 {
		t.Fatalf("Worker.Tasks.Concurrency = %d, want 6", loaded.Worker.Tasks.Concurrency)
	}
}

func TestSaveGeneratedTOML_RoundTripsWithCommentsAndUsesPrivatePermissions(t *testing.T) {
	cfg := validConfig()
	cfg.Server.Port = ":9091"
	cfg.Filecoin.Network = "mainnet"
	cfg.Filecoin.RPCURL = "https://example.invalid/rpc"
	cfg.Filecoin.WithCDN = true
	cfg.Filecoin.AllowPrivateNetworks = true
	cfg.Filecoin.UploadSpeedTest.AutoScope = "all"
	cfg.Filecoin.UploadSpeedTest.RetestInterval = 2 * time.Hour
	cfg.Cache.MaxSizeGB = 42
	cfg.Cache.EvictionPolicy = "NONE"
	cfg.Cache.LRUHighWatermarkPercent = 87
	cfg.Cache.LRULowWatermarkPercent = 72
	cfg.Worker.Tasks.PollInterval = 7 * time.Second
	cfg.Worker.Tasks.UploadConcurrency = 6
	cfg.Worker.Tasks.LeaseDuration = 2 * time.Minute
	cfg.Worker.Tasks.CommitSealOnCachePressure = true
	cfg.Logging.S3Access.Enabled = false
	cfg.Logging.S3Access.Level = "debug"

	path := filepath.Join(t.TempDir(), "nested", "config.toml")
	if err := Save(path, cfg); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("config mode = %o, want 600", got)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	text := string(data)
	for _, want := range []string{
		"# Host and port where the S3-compatible API listens.",
		"[server]",
		"port = ':9091'",
		"[filecoin]",
		"network = 'mainnet'",
		"with_cdn = true",
		"allow_private_networks = true",
		"[filecoin.upload_speed_test]",
		"auto_scope = 'all'",
		"retest_interval = '2h0m0s'",
		"[filecoin.observability]",
		"interval = '5m0s'",
		"timeout = '5s'",
		"concurrency = 8",
		"[worker.tasks]",
		"poll_interval = '7s'",
		"upload_concurrency = 6",
		"commit_max_wait = '30m0s'",
		"commit_seal_on_cache_pressure = true",
		"[cache]",
		"eviction_policy = 'none'",
		"lru_high_watermark_percent = 87",
		"lru_low_watermark_percent = 72",
		"lease_duration = '2m0s'",
		"[logging.s3_access]",
		"enabled = false",
		"level = 'debug'",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("generated TOML missing %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "source =") {
		t.Fatalf("generated TOML exposes removed filecoin source setting:\n%s", text)
	}

	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("Load(saved) error = %v", err)
	}
	if loaded.Server.Port != cfg.Server.Port {
		t.Fatalf("Server.Port = %q, want %q", loaded.Server.Port, cfg.Server.Port)
	}
	if loaded.Filecoin.UploadSpeedTest != cfg.Filecoin.UploadSpeedTest {
		t.Fatalf("speed test config = %#v, want %#v", loaded.Filecoin.UploadSpeedTest, cfg.Filecoin.UploadSpeedTest)
	}
	if loaded.Worker.Tasks.PollInterval != cfg.Worker.Tasks.PollInterval {
		t.Fatalf("Task poll interval = %s, want %s", loaded.Worker.Tasks.PollInterval, cfg.Worker.Tasks.PollInterval)
	}
	if loaded.Worker.Tasks.UploadConcurrency != cfg.Worker.Tasks.UploadConcurrency {
		t.Fatalf("Task upload concurrency = %d, want %d", loaded.Worker.Tasks.UploadConcurrency, cfg.Worker.Tasks.UploadConcurrency)
	}
	if loaded.Worker.Tasks.LeaseDuration != cfg.Worker.Tasks.LeaseDuration {
		t.Fatalf("Task lease duration = %s, want %s", loaded.Worker.Tasks.LeaseDuration, cfg.Worker.Tasks.LeaseDuration)
	}
	if loaded.Worker.Tasks.CommitMaxWait != 30*time.Minute {
		t.Fatalf("CommitMaxWait = %s, want 30m", loaded.Worker.Tasks.CommitMaxWait)
	}
	if !loaded.Worker.Tasks.CommitSealOnCachePressure {
		t.Fatal("cache pressure setting wasn't saved")
	}
	if loaded.Cache.EvictionPolicy != "none" ||
		loaded.Cache.LRUHighWatermarkPercent != 87 ||
		loaded.Cache.LRULowWatermarkPercent != 72 {
		t.Fatalf("loaded cache config = %#v, want canonical none with 87/72 watermarks", loaded.Cache)
	}

	for _, tt := range []struct {
		name  string
		value string
	}{
		{name: "quotes_and_backslash", value: `region "double" 'single' \path`},
		{name: "controls", value: "region\a\v\b\f\n\r\t\x00\x1f\x7fend"},
		{name: "unicode", value: "region 世界 🌍"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg.S3.Region = tt.value
			cfg.Admin.TrustedProxies = []string{"127.0.0.1", tt.value}
			if err := Save(path, cfg); err != nil {
				t.Fatalf("Save: %v", err)
			}
			loaded, err := LoadFile(path)
			if err != nil {
				t.Fatalf("LoadFile: %v", err)
			}
			if loaded.S3.Region != tt.value {
				t.Errorf("region = %q, want %q", loaded.S3.Region, tt.value)
			}
			if !slices.Equal(loaded.Admin.TrustedProxies, cfg.Admin.TrustedProxies) {
				t.Errorf("trusted proxies = %q, want %q", loaded.Admin.TrustedProxies, cfg.Admin.TrustedProxies)
			}
		})
	}
}

func TestSaveForSettingsGeneratedTOMLCommentsAndPreservesAbsentManualFields(t *testing.T) {
	t.Setenv("SYNAPS3_WORKER_TASKS_CONCURRENCY", "not-a-number")
	cfg := validConfig()
	cfg.Filecoin.AnchorProviderTier = "endorsed"
	cfg.Database.DSN = "postgres://synaps3:password@example.invalid:5432/synaps3"
	cfg.Cache.Dir = "/var/lib/synaps3/cache"
	path := filepath.Join(t.TempDir(), "config.toml")
	presence := PersistedFieldPresence{
		FilecoinPrivateKey: true,
		DatabaseDriver:     true,
		CacheDir:           true,
	}

	if err := SaveForSettings(path, cfg, presence); err != nil {
		t.Fatalf("SaveForSettings() error = %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	text := string(data)
	for _, want := range []string{
		"# PostgreSQL connection URL for the metadata database.",
		"# dsn = ''",
		"# max_open_conns = 32",
		"driver = 'postgres'",
		"anchor_provider_tier = 'endorsed'",
		"dir = '/var/lib/synaps3/cache'",
	} {
		assertConfigContains(t, text, want)
	}
	if strings.Contains(text, "password@example.invalid") {
		t.Fatalf("disabled secret value leaked into TOML comment:\n%s", text)
	}
	for _, disabled := range []string{
		"dsn = 'postgres://synaps3:password@example.invalid:5432/synaps3'",
		"max_open_conns = 4",
		"max_idle_conns = 2",
	} {
		assertConfigLacksEnabledLine(t, text, disabled)
	}
	for _, disabledPrefix := range []string{
		"password_hash = ",
		"session_secret = ",
	} {
		assertConfigLacksEnabledPrefix(t, text, disabledPrefix)
	}
}

func TestSaveRejectsInvalidUTF8InTrustedProxies(t *testing.T) {
	cfg := validConfig()
	cfg.Admin.TrustedProxies = []string{"127.0.0.1", "\xff"}
	err := Save(filepath.Join(t.TempDir(), "config.toml"), cfg)
	if err == nil || !strings.Contains(err.Error(), "admin.trusted_proxies") {
		t.Fatalf("Save() error = %v, want invalid trusted proxy encoding", err)
	}
}

func TestGeneratedConfigRejectsInvalidUTF8BeforePublication(t *testing.T) {
	for _, tt := range []struct {
		name     string
		existing bool
		write    func(string, *Config) error
	}{
		{name: "save", existing: true, write: Save},
		{name: "save_for_settings", existing: true, write: func(path string, cfg *Config) error {
			return SaveForSettings(path, cfg, fullPersistedFieldPresence())
		}},
		{name: "init", write: func(path string, _ *Config) error {
			return writeInitConfig(path, string([]byte{0xff}), AdminAuthBootstrap{})
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "config.toml")
			cfg := validConfig()
			if tt.existing {
				if err := Save(path, cfg); err != nil {
					t.Fatalf("Save original: %v", err)
				}
			}
			var original []byte
			if tt.existing {
				var err error
				original, err = os.ReadFile(path)
				if err != nil {
					t.Fatalf("ReadFile original: %v", err)
				}
			}
			cfg.S3.Region = string([]byte{0xff})
			if err := tt.write(path, cfg); err == nil {
				t.Fatal("expected invalid generated TOML to fail")
			}
			if !tt.existing {
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Fatalf("invalid init created config: %v", err)
				}
			} else {
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatalf("ReadFile after failure: %v", err)
				}
				if string(data) != string(original) {
					t.Fatal("failed save changed the original config")
				}
			}
			pending, err := filepath.Glob(filepath.Join(dir, ".synaps3-config-*.tmp"))
			if err != nil || len(pending) != 0 {
				t.Fatalf("temporary files after failure = %v, error = %v", pending, err)
			}
		})
	}
}

type syncStep struct {
	target   string
	contents string
}

// recordSyncSteps replaces the file and directory sync hooks with recorders
// that note what path holds at each sync, then fail with fileErr or dirErr or
// sync for real.
func recordSyncSteps(t *testing.T, path string, fileErr, dirErr error) *[]syncStep {
	t.Helper()
	var steps []syncStep
	contents := func() string {
		data, _ := os.ReadFile(path)
		return string(data)
	}
	origFile, origDir := syncFile, syncDir
	syncFile = func(f *os.File) error {
		steps = append(steps, syncStep{target: "file", contents: contents()})
		if fileErr != nil {
			return fileErr
		}
		return origFile(f)
	}
	syncDir = func(dir string) error {
		steps = append(steps, syncStep{target: "directory " + dir, contents: contents()})
		if dirErr != nil {
			return dirErr
		}
		return origDir(dir)
	}
	t.Cleanup(func() { syncFile, syncDir = origFile, origDir })
	return &steps
}

// testReplaceSyncOrder checks that a write prepared by setup syncs the new
// file before renaming it over path and syncs the directory after, and that
// each sync failure is returned.
func testReplaceSyncOrder(t *testing.T, setup func(*testing.T) (path, tempGlob string, write func() error)) {
	syncErr := errors.New("sync failed")
	for _, tt := range []struct {
		name    string
		fileErr error
		dirErr  error
	}{
		{name: "synced"},
		{name: "file_sync_fails", fileErr: syncErr},
		{name: "directory_sync_fails", dirErr: syncErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path, tempGlob, write := setup(t)
			previous := string(mustReadFile(t, path))
			steps := recordSyncSteps(t, path, tt.fileErr, tt.dirErr)

			wantErr := tt.fileErr
			if wantErr == nil {
				wantErr = tt.dirErr
			}
			err := write()
			if !errors.Is(err, wantErr) {
				t.Fatalf("write error = %v, want %v", err, wantErr)
			}
			if _, replaced := errors.AsType[*DirSyncError](err); replaced != (tt.dirErr != nil) {
				t.Fatalf("write error %v reports the file replaced = %t", err, replaced)
			}
			current := string(mustReadFile(t, path))
			want := []syncStep{{target: "file", contents: previous}}
			if tt.fileErr == nil {
				if current == previous {
					t.Fatal("write did not replace the file")
				}
				want = append(want, syncStep{target: "directory " + filepath.Dir(path), contents: current})
			} else if current != previous {
				t.Fatalf("file changed after a failed file sync:\n%s", current)
			}
			if !slices.Equal(*steps, want) {
				t.Fatalf("sync steps = %q, want %q", *steps, want)
			}
			pending, err := filepath.Glob(filepath.Join(filepath.Dir(path), tempGlob))
			if err != nil || len(pending) != 0 {
				t.Fatalf("temporary files after write = %v, error = %v", pending, err)
			}
		})
	}
}

func TestSaveSyncsFileBeforeRenameAndDirectoryAfter(t *testing.T) {
	testReplaceSyncOrder(t, func(t *testing.T) (string, string, func() error) {
		path := filepath.Join(t.TempDir(), "config.toml")
		cfg := validConfig()
		if err := Save(path, cfg); err != nil {
			t.Fatalf("Save original: %v", err)
		}
		cfg.S3.Region = "eu-central-1"
		return path, ".synaps3-config-*.tmp", func() error { return Save(path, cfg) }
	})
}

func TestWriteInitConfigSyncsFileAndDirectory(t *testing.T) {
	syncErr := errors.New("sync failed")
	for _, tt := range []struct {
		name    string
		fileErr error
		dirErr  error
	}{
		{name: "synced"},
		{name: "file_sync_fails", fileErr: syncErr},
		{name: "directory_sync_fails", dirErr: syncErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "config.toml")
			rendered, err := renderInitConfig(dir, AdminAuthBootstrap{})
			if err != nil {
				t.Fatalf("renderInitConfig: %v", err)
			}
			steps := recordSyncSteps(t, path, tt.fileErr, tt.dirErr)

			wantErr := tt.fileErr
			if wantErr == nil {
				wantErr = tt.dirErr
			}
			if err := writeInitConfig(path, dir, AdminAuthBootstrap{}); !errors.Is(err, wantErr) {
				t.Fatalf("writeInitConfig error = %v, want %v", err, wantErr)
			}
			want := []syncStep{{target: "file", contents: rendered}}
			if tt.fileErr == nil {
				want = append(want, syncStep{target: "directory " + dir, contents: rendered})
			}
			if !slices.Equal(*steps, want) {
				t.Fatalf("sync steps = %q, want %q", *steps, want)
			}
			_, statErr := os.Stat(path)
			if exists := statErr == nil; exists != (wantErr == nil) {
				t.Fatalf("config exists = %t after write error %v", exists, wantErr)
			}
		})
	}
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%q): %v", path, err)
	}
	return data
}

func assertConfigContains(t *testing.T, text, want string) {
	t.Helper()
	if !strings.Contains(text, want) {
		t.Fatalf("generated config missing %q:\n%s", want, text)
	}
}

func assertConfigLacksEnabledLine(t *testing.T, text, want string) {
	t.Helper()
	for line := range strings.SplitSeq(text, "\n") {
		if line == want {
			t.Fatalf("generated config contains enabled line %q:\n%s", want, text)
		}
	}
}

func assertConfigLacksEnabledPrefix(t *testing.T, text, prefix string) {
	t.Helper()
	for line := range strings.SplitSeq(text, "\n") {
		if strings.HasPrefix(line, prefix) {
			t.Fatalf("generated config contains enabled line with prefix %q:\n%s", prefix, text)
		}
	}
}

func assertGeneratedTOMLOnlyEnablesInitFields(t *testing.T, text string) {
	t.Helper()
	for _, want := range []string{
		"[filecoin]\n# Filecoin network used by synapse-go.",
		"private_key = ''",
		"[database]\n# Database backend used for metadata persistence.",
		"dsn = ''",
		"[cache]\n# Filesystem directory used for cached object data.",
		"dir = ",
		"[admin.auth]\n# Requires login for the Admin UI and Admin API.",
		"enabled = true",
		"username = 'admin'",
		"password_hash = ",
		"session_secret = ",
	} {
		assertConfigContains(t, text, want)
	}
}

func TestEnvManagedFieldPaths_ReturnsRecognizedOverrides(t *testing.T) {
	t.Setenv("SYNAPS3_SERVER_PORT", ":9999")
	t.Setenv("SYNAPS3_CACHE_DIR", "/tmp/synaps3-cache")
	t.Setenv("SYNAPS3_FILECOIN_NETWORK", "mainnet")
	t.Setenv("SYNAPS3_FILECOIN_RPC_URL", "https://rpc.example.invalid")
	t.Setenv("SYNAPS3_LOGGING_S3_ACCESS_ENABLED", "false")
	t.Setenv("SYNAPS3_ADMIN_AUTH_PASSWORD_HASH", "$2a$10$7EqJtq98hPqEX7fNZaFWoOhi6r4aIvJrDWHtqK4V0GaQYe7TzTx6W")

	managed := EnvManagedFieldPaths()
	for _, want := range []string{"server.port", "cache.dir", "filecoin.network", "filecoin.rpc_url", "logging.s3_access.enabled"} {
		if managed[want] == "" {
			t.Fatalf("EnvManagedFieldPaths() missing %q in %#v", want, managed)
		}
	}
	if managed["admin.auth.password_hash"] != "" {
		t.Fatalf("EnvManagedFieldPaths() exposes admin password hash in %#v", managed)
	}
}

func TestFieldMetadataDefinesEnvMappings(t *testing.T) {
	metadata := FieldMetadataByPath()
	tests := []struct {
		env   string
		field string
	}{
		{env: "SYNAPS3_SERVER_PORT", field: "server.port"},
		{env: "SYNAPS3_S3_REGION", field: "s3.region"},
		{env: "SYNAPS3_S3_MAX_BUCKETS_PER_USER", field: "s3.max_buckets_per_user"},
		{env: "SYNAPS3_S3_ENCRYPT_NEW_BUCKETS", field: "s3.encrypt_new_buckets"},
		{env: "SYNAPS3_FILECOIN_PRIVATE_KEY", field: "filecoin.private_key"},
		{env: "SYNAPS3_FILECOIN_UPLOAD_SPEED_TEST_AUTO_SCOPE", field: "filecoin.upload_speed_test.auto_scope"},
		{env: "SYNAPS3_FILECOIN_UPLOAD_SPEED_TEST_RETEST_INTERVAL", field: "filecoin.upload_speed_test.retest_interval"},
		{env: "SYNAPS3_FILECOIN_OBSERVABILITY_INTERVAL", field: "filecoin.observability.interval"},
		{env: "SYNAPS3_FILECOIN_OBSERVABILITY_TIMEOUT", field: "filecoin.observability.timeout"},
		{env: "SYNAPS3_FILECOIN_OBSERVABILITY_CONCURRENCY", field: "filecoin.observability.concurrency"},
		{env: "SYNAPS3_CACHE_MAX_SIZE_GB", field: "cache.max_size_gb"},
		{env: "SYNAPS3_WORKER_TASKS_UPLOAD_CONCURRENCY", field: "worker.tasks.upload_concurrency"},
		{env: "SYNAPS3_CACHE_LRU_HIGH_WATERMARK_PERCENT", field: "cache.lru_high_watermark_percent"},
		{env: "SYNAPS3_CACHE_LRU_LOW_WATERMARK_PERCENT", field: "cache.lru_low_watermark_percent"},
		{env: "SYNAPS3_LOGGING_S3_ACCESS_ENABLED", field: "logging.s3_access.enabled"},
		{env: "SYNAPS3_LOGGING_S3_ACCESS_LEVEL", field: "logging.s3_access.level"},
		{env: "SYNAPS3_ADMIN_ADDR", field: "admin.addr"},
		{env: "SYNAPS3_ADMIN_AUTH_ENABLED", field: "admin.auth.enabled"},
		{env: "SYNAPS3_ADMIN_AUTH_USERNAME", field: "admin.auth.username"},
		{env: "SYNAPS3_ADMIN_AUTH_SESSION_SECRET", field: "admin.auth.session_secret"},
		{env: "SYNAPS3_ADMIN_AUTH_SESSION_TTL", field: "admin.auth.session_ttl"},
	}

	for _, tt := range tests {
		field, ok := EnvFieldForName(tt.env)
		if !ok {
			t.Fatalf("EnvFieldForName(%q) missing", tt.env)
		}
		if field != tt.field {
			t.Fatalf("EnvFieldForName(%q) = %q, want %q", tt.env, field, tt.field)
		}
		meta, ok := metadata[tt.field]
		if !ok {
			t.Fatalf("FieldMetadataByPath() missing %q", tt.field)
		}
		if meta.Env != tt.env {
			t.Fatalf("metadata[%q].Env = %q, want %q", tt.field, meta.Env, tt.env)
		}
		if strings.TrimSpace(meta.Label) == "" || strings.TrimSpace(meta.Description) == "" {
			t.Fatalf("metadata[%q] must include label and description: %#v", tt.field, meta)
		}
	}
	if field, ok := EnvFieldForName("SYNAPS3_ADMIN_AUTH_PASSWORD_HASH"); !ok || field != "admin.auth.password_hash" {
		t.Fatalf("EnvFieldForName(SYNAPS3_ADMIN_AUTH_PASSWORD_HASH) = %q/%v, want admin.auth.password_hash/true", field, ok)
	}
	if _, ok := metadata["admin.auth.password_hash"]; ok {
		t.Fatal("FieldMetadataByPath() exposes admin.auth.password_hash, want hidden")
	}

	if metadata["filecoin.private_key"].Editable {
		t.Fatal("filecoin.private_key Editable = true, want false")
	}
	if !metadata["admin.auth.session_secret"].Secret {
		t.Fatal("admin.auth.session_secret Secret = false, want true")
	}
}

func TestFieldValidationErrors_ReportsFieldNames(t *testing.T) {
	cfg, err := DefaultConfig()
	if err != nil {
		t.Fatalf("DefaultConfig() error = %v", err)
	}
	cfg.Server.MaxConnections = 0

	errs := cfg.FieldValidationErrors()
	var fields []string
	for _, err := range errs {
		fields = append(fields, err.Field)
	}

	for _, want := range []string{"server.max_connections", "filecoin.private_key"} {
		if !slices.Contains(fields, want) {
			t.Fatalf("fields = %#v, want %q", fields, want)
		}
	}
}
