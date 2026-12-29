package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/config"
)

func TestAdminURLResolution(t *testing.T) {
	t.Run("admin url flag wins and wildcard host is normalized", func(t *testing.T) {
		got, err := resolveAdminBaseURL(context.Background(), adminCommandOptions{
			AdminURL: "http://0.0.0.0:19090/",
			Timeout:  time.Second,
		})
		if err != nil {
			t.Fatalf("resolveAdminBaseURL: %v", err)
		}
		if got != "http://127.0.0.1:19090" {
			t.Fatalf("url = %q, want http://127.0.0.1:19090", got)
		}
	})

	t.Run("config admin addr is used without full validation", func(t *testing.T) {
		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "config.toml")
		if err := os.WriteFile(cfgPath, []byte("[admin]\naddr = \":19091\"\n"), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		got, err := resolveAdminBaseURL(context.Background(), adminCommandOptions{
			ConfigPath: cfgPath,
			ConfigSet:  true,
			Timeout:    time.Second,
		})
		if err != nil {
			t.Fatalf("resolveAdminBaseURL: %v", err)
		}
		if got != "http://127.0.0.1:19091" {
			t.Fatalf("url = %q, want http://127.0.0.1:19091", got)
		}
	})

	t.Run("scheme is optional", func(t *testing.T) {
		got, err := normalizeAdminBaseURL("127.0.0.1:19092")
		if err != nil {
			t.Fatalf("normalizeAdminBaseURL: %v", err)
		}
		if got != "http://127.0.0.1:19092" {
			t.Fatalf("url = %q, want http://127.0.0.1:19092", got)
		}
	})

	t.Run("ipv6 literal without port keeps brackets", func(t *testing.T) {
		got, err := normalizeAdminBaseURL("http://[::1]")
		if err != nil {
			t.Fatalf("normalizeAdminBaseURL: %v", err)
		}
		if got != "http://[::1]" {
			t.Fatalf("url = %q, want http://[::1]", got)
		}
	})
}

func TestAdminStatusHandlesReadySetupAndUnhealthy(t *testing.T) {
	t.Setenv(configEnvVar, "")

	t.Run("sends basic auth when admin password env is set", func(t *testing.T) {
		t.Setenv("SYNAPS3_ADMIN_PASSWORD", "admin-password")
		var gotUser, gotPassword string
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/healthz" {
				gotUser, gotPassword, _ = r.BasicAuth()
			}
			switch r.URL.Path {
			case "/healthz":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"status": "ok"})
			case "/api/v1/system/info":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"version": "test-version", "commit": "abc", "build_date": "today", "uptime_seconds": 12})
			case "/api/v1/workers":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"workers": map[string]bool{"upload": true}})
			case "/api/v1/cache/stats":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"used_bytes": 1, "max_bytes": 2})
			default:
				t.Fatalf("unexpected path %s", r.URL.Path)
			}
		}))
		defer ts.Close()

		if _, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "--json", "status"}); err != nil {
			t.Fatalf("admin status: %v", err)
		}
		if gotUser != "admin" || gotPassword != "admin-password" {
			t.Fatalf("basic auth = %q/%q, want admin/admin-password", gotUser, gotPassword)
		}
	})

	t.Run("uses configured admin username for basic auth", func(t *testing.T) {
		t.Setenv("SYNAPS3_ADMIN_PASSWORD", "admin-password")
		var gotUser, gotPassword string
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/healthz" {
				gotUser, gotPassword, _ = r.BasicAuth()
			}
			switch r.URL.Path {
			case "/healthz":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"status": "ok"})
			case "/api/v1/system/info":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"version": "test-version", "commit": "abc", "build_date": "today", "uptime_seconds": 12})
			case "/api/v1/workers":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"workers": map[string]bool{"upload": true}})
			case "/api/v1/cache/stats":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"used_bytes": 1, "max_bytes": 2})
			default:
				t.Fatalf("unexpected path %s", r.URL.Path)
			}
		}))
		defer ts.Close()

		cfgPath := filepath.Join(t.TempDir(), "config.toml")
		cfg := fmt.Sprintf("[admin]\naddr = %q\n\n[admin.auth]\nusername = \"root\"\n", ts.URL)
		if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		if _, err := runAdminCommand(t, []string{"synaps3", "--config", cfgPath, "admin", "--json", "status"}); err != nil {
			t.Fatalf("admin status: %v", err)
		}
		if gotUser != "root" || gotPassword != "admin-password" {
			t.Fatalf("basic auth = %q/%q, want root/admin-password", gotUser, gotPassword)
		}
	})

	t.Run("reads admin password from initial password file when env is unset", func(t *testing.T) {
		var gotUser, gotPassword string
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/healthz" {
				gotUser, gotPassword, _ = r.BasicAuth()
			}
			switch r.URL.Path {
			case "/healthz":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"status": "ok"})
			case "/api/v1/system/info":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"version": "test-version", "commit": "abc", "build_date": "today", "uptime_seconds": 12})
			case "/api/v1/workers":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"workers": map[string]bool{"upload": true}})
			case "/api/v1/cache/stats":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"used_bytes": 1, "max_bytes": 2})
			default:
				t.Fatalf("unexpected path %s", r.URL.Path)
			}
		}))
		defer ts.Close()

		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "config.toml")
		cfg := fmt.Sprintf("[admin]\naddr = %q\n\n[admin.auth]\nusername = \"root\"\n", ts.URL)
		if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
			t.Fatalf("WriteFile config: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dir, "admin-initial-password"), []byte("file-password\n"), 0o600); err != nil {
			t.Fatalf("WriteFile password: %v", err)
		}

		if _, err := runAdminCommand(t, []string{"synaps3", "--config", cfgPath, "admin", "--json", "status"}); err != nil {
			t.Fatalf("admin status: %v", err)
		}
		if gotUser != "root" || gotPassword != "file-password" {
			t.Fatalf("basic auth = %q/%q, want root/file-password", gotUser, gotPassword)
		}
	})

	t.Run("reads config and initial password from SYNAPS3_CONFIG", func(t *testing.T) {
		var gotUser, gotPassword string
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/healthz" {
				gotUser, gotPassword, _ = r.BasicAuth()
			}
			switch r.URL.Path {
			case "/healthz":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"status": "ok"})
			case "/api/v1/system/info":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"version": "test-version", "commit": "abc", "build_date": "today", "uptime_seconds": 12})
			case "/api/v1/workers":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"workers": map[string]bool{"upload": true}})
			case "/api/v1/cache/stats":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"used_bytes": 1, "max_bytes": 2})
			default:
				t.Fatalf("unexpected path %s", r.URL.Path)
			}
		}))
		defer ts.Close()

		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "config.toml")
		cfg := fmt.Sprintf("[admin]\naddr = %q\n\n[admin.auth]\nusername = \"root\"\n", ts.URL)
		if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
			t.Fatalf("WriteFile config: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dir, "admin-initial-password"), []byte("file-password\n"), 0o600); err != nil {
			t.Fatalf("WriteFile password: %v", err)
		}
		t.Setenv(configEnvVar, cfgPath)

		if _, err := runAdminCommand(t, []string{"synaps3", "admin", "--json", "status"}); err != nil {
			t.Fatalf("admin status: %v", err)
		}
		if gotUser != "root" || gotPassword != "file-password" {
			t.Fatalf("basic auth = %q/%q, want root/file-password", gotUser, gotPassword)
		}
	})

	t.Run("env admin password overrides initial password file", func(t *testing.T) {
		t.Setenv("SYNAPS3_ADMIN_PASSWORD", "env-password")
		var gotPassword string
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/healthz" {
				_, gotPassword, _ = r.BasicAuth()
			}
			switch r.URL.Path {
			case "/healthz":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"status": "ok"})
			case "/api/v1/system/info":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"version": "test-version", "commit": "abc", "build_date": "today", "uptime_seconds": 12})
			case "/api/v1/workers":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"workers": map[string]bool{"upload": true}})
			case "/api/v1/cache/stats":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"used_bytes": 1, "max_bytes": 2})
			default:
				t.Fatalf("unexpected path %s", r.URL.Path)
			}
		}))
		defer ts.Close()

		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "config.toml")
		cfg := fmt.Sprintf("[admin]\naddr = %q\n", ts.URL)
		if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
			t.Fatalf("WriteFile config: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dir, "admin-initial-password"), []byte("file-password\n"), 0o600); err != nil {
			t.Fatalf("WriteFile password: %v", err)
		}

		if _, err := runAdminCommand(t, []string{"synaps3", "--config", cfgPath, "admin", "--json", "status"}); err != nil {
			t.Fatalf("admin status: %v", err)
		}
		if gotPassword != "env-password" {
			t.Fatalf("basic auth password = %q, want env-password", gotPassword)
		}
	})

	t.Run("empty initial password file returns an error", func(t *testing.T) {
		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "config.toml")
		if err := os.WriteFile(cfgPath, []byte("[admin]\naddr = \"127.0.0.1:1\"\n"), 0o600); err != nil {
			t.Fatalf("WriteFile config: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dir, "admin-initial-password"), []byte("\n"), 0o600); err != nil {
			t.Fatalf("WriteFile password: %v", err)
		}

		out, err := runAdminCommand(t, []string{"synaps3", "--config", cfgPath, "admin", "status"})
		if err == nil {
			t.Fatalf("expected error, output:\n%s", out)
		}
		if !strings.Contains(err.Error(), "admin initial password file") || !strings.Contains(err.Error(), "empty") {
			t.Fatalf("error = %v, want empty initial password file", err)
		}
	})

	t.Run("noninteractive terminal without password source returns an error", func(t *testing.T) {
		requests := 0
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			requests++
			writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"status": "ok"})
		}))
		defer ts.Close()

		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "config.toml")
		cfg := fmt.Sprintf("[admin]\naddr = %q\n", ts.URL)
		if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
			t.Fatalf("WriteFile config: %v", err)
		}

		out, err := runAdminCommand(t, []string{"synaps3", "--config", cfgPath, "admin", "status"})
		if err == nil {
			t.Fatalf("expected error, output:\n%s", out)
		}
		if !strings.Contains(err.Error(), "admin password is required") ||
			!strings.Contains(err.Error(), "SYNAPS3_ADMIN_PASSWORD") ||
			!strings.Contains(err.Error(), "admin-initial-password") {
			t.Fatalf("error = %v, want password source guidance", err)
		}
		if requests != 0 {
			t.Fatalf("requests = %d, want 0", requests)
		}
	})

	t.Run("admin url without explicit config ignores ambient password requirement", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("HOME", home)
		cfgDir := filepath.Join(home, ".synaps3")
		if err := os.MkdirAll(cfgDir, 0o700); err != nil {
			t.Fatalf("MkdirAll config dir: %v", err)
		}
		ambientConfig := "[admin]\naddr = \"127.0.0.1:1\"\n\n[admin.auth]\nusername = \"root\"\n"
		if err := os.WriteFile(filepath.Join(cfgDir, "config.toml"), []byte(ambientConfig), 0o600); err != nil {
			t.Fatalf("WriteFile ambient config: %v", err)
		}

		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/healthz":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"status": "ok"})
			case "/api/v1/system/info":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"version": "test-version", "commit": "abc", "build_date": "today", "uptime_seconds": 12})
			case "/api/v1/workers":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"workers": map[string]bool{"upload": true}})
			case "/api/v1/cache/stats":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"used_bytes": 1, "max_bytes": 2})
			default:
				t.Fatalf("unexpected path %s", r.URL.Path)
			}
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "--json", "status"})
		if err != nil {
			t.Fatalf("admin status: %v\n%s", err, out)
		}
	})

	t.Run("ready status aggregates runtime endpoints as json", func(t *testing.T) {
		var paths []string
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			paths = append(paths, r.URL.Path)
			switch r.URL.Path {
			case "/healthz":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"status": "ok"})
			case "/api/v1/system/info":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"version": "test-version", "commit": "abc", "build_date": "today", "uptime_seconds": 12})
			case "/api/v1/workers":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"workers": map[string]bool{"upload": true}})
			case "/api/v1/cache/stats":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"used_bytes": 1, "max_bytes": 2})
			default:
				t.Fatalf("unexpected path %s", r.URL.Path)
			}
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "--json", "status"})
		if err != nil {
			t.Fatalf("admin status: %v\n%s", err, out)
		}
		for _, want := range []string{"/healthz", "/api/v1/system/info", "/api/v1/workers", "/api/v1/cache/stats"} {
			if !containsString(paths, want) {
				t.Fatalf("paths = %#v, missing %s", paths, want)
			}
		}
		var body map[string]any
		if err := json.Unmarshal([]byte(out), &body); err != nil {
			t.Fatalf("json output: %v\n%s", err, out)
		}
		if body["system"] == nil || body["workers"] == nil || body["cache"] == nil {
			t.Fatalf("status json missing runtime sections: %#v", body)
		}
	})

	t.Run("ready status text is readable for operators", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/healthz":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"status": "ok"})
			case "/api/v1/system/info":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{
					"version":        "test-version",
					"commit":         "abc1234",
					"build_date":     "today",
					"uptime_seconds": 2086,
				})
			case "/api/v1/workers":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"workers": map[string]bool{"uploader": true, "evictor": false}})
			case "/api/v1/cache/stats":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"used_bytes": 3690803749, "max_bytes": 107374182400})
			default:
				t.Fatalf("unexpected path %s", r.URL.Path)
			}
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "status"})
		if err != nil {
			t.Fatalf("admin status: %v\n%s", err, out)
		}
		for _, want := range []string{"SynapS3 Admin", "Status: ok", "Uptime: 34m46s", "Cache", "3.44 GiB", "100.00 GiB", "3.4%", "uploader", "healthy", "evictor", "unhealthy"} {
			if !strings.Contains(out, want) {
				t.Fatalf("status output missing %q:\n%s", want, out)
			}
		}
		for _, unwanted := range []string{"3690803749/107374182400 bytes", "\ttrue", "\tfalse"} {
			if strings.Contains(out, unwanted) {
				t.Fatalf("status output contains raw value %q:\n%s", unwanted, out)
			}
		}
	})

	t.Run("setup status avoids runtime endpoints", func(t *testing.T) {
		var paths []string
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			paths = append(paths, r.URL.Path)
			switch r.URL.Path {
			case "/healthz":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"status": "setup"})
			case "/api/v1/settings":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{
					"mode":              "setup",
					"config_path":       "/tmp/config.toml",
					"writable":          true,
					"restart_required":  false,
					"validation_errors": []map[string]string{{"field": "filecoin.private_key", "message": "must be non-empty"}},
				})
			default:
				t.Fatalf("unexpected path %s", r.URL.Path)
			}
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "status"})
		if err != nil {
			t.Fatalf("admin status setup: %v\n%s", err, out)
		}
		if got := strings.Join(paths, ","); got != "/healthz,/api/v1/settings" {
			t.Fatalf("paths = %s, want healthz and settings only", got)
		}
		if !strings.Contains(out, "setup") || !strings.Contains(out, "filecoin.private_key") {
			t.Fatalf("setup output missing expected content:\n%s", out)
		}
	})

	t.Run("warning status shows the node and its warnings", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/healthz":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{
					"status":   "warning",
					"warnings": []string{"funds: payment runway is under 30 days"},
				})
			case "/api/v1/system/info":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"version": "test-version", "commit": "abc", "build_date": "today", "uptime_seconds": 12})
			case "/api/v1/workers":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"workers": map[string]bool{"upload": true}})
			case "/api/v1/cache/stats":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"used_bytes": 1, "max_bytes": 2})
			default:
				t.Fatalf("unexpected path %s", r.URL.Path)
			}
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "status"})
		if err != nil {
			t.Fatalf("admin status: %v\n%s", err, out)
		}
		for _, want := range []string{"warning", "test-version", "funds: payment runway is under 30 days"} {
			if !strings.Contains(out, want) {
				t.Fatalf("warning status output missing %q:\n%s", want, out)
			}
		}
	})

	t.Run("unhealthy status returns an error", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/healthz" {
				t.Fatalf("unexpected path %s", r.URL.Path)
			}
			writeAdminTestJSON(t, w, http.StatusServiceUnavailable, map[string]any{
				"status": "unhealthy",
				"errors": []string{"db: unreachable"},
			})
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "status"})
		if err == nil {
			t.Fatalf("expected error, output:\n%s", out)
		}
		if !strings.Contains(out, "db: unreachable") {
			t.Fatalf("unhealthy output missing error:\n%s", out)
		}
	})
}

func TestAdminS3UserCommands(t *testing.T) {
	t.Setenv(configEnvVar, "")

	t.Run("create admin requires yes before sending request", func(t *testing.T) {
		var called bool
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			called = true
			t.Fatalf("request should not be sent")
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "s3-user", "create", "--role", "admin"})
		if err == nil {
			t.Fatalf("expected error, output:\n%s", out)
		}
		if called {
			t.Fatal("request was sent")
		}
	})

	t.Run("create sends role and prints secret", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/api/v1/s3-users" {
				t.Fatalf("request = %s %s", r.Method, r.URL.Path)
			}
			var body map[string]string
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatalf("Decode body: %v", err)
			}
			if body["role"] != "admin" || body["name"] != "Backup client" {
				t.Fatalf("create body = %#v", body)
			}
			writeAdminTestJSON(t, w, http.StatusCreated, map[string]string{
				"access_key": "ak",
				"name":       "Backup client",
				"secret_key": "sk",
				"role":       "admin",
			})
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "s3-user", "create", "--name", "Backup client", "--role", "admin", "--yes"})
		if err != nil {
			t.Fatalf("admin s3-user create: %v\n%s", err, out)
		}
		if !strings.Contains(out, "ak") || !strings.Contains(out, "sk") {
			t.Fatalf("create output missing credentials:\n%s", out)
		}
		for _, want := range []string{"S3 User Credentials", "Name: Backup client", "Access key: ak", "Secret key: sk", "Role: admin"} {
			if !strings.Contains(out, want) {
				t.Fatalf("create output missing %q:\n%s", want, out)
			}
		}
	})

	t.Run("update name without role and clear it", func(t *testing.T) {
		var names []string
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPut || r.URL.Path != "/api/v1/s3-users/ak" {
				t.Fatalf("request = %s %s", r.Method, r.URL.Path)
			}
			var body map[string]string
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if _, hasRole := body["role"]; hasRole {
				t.Fatalf("name-only update sent role: %#v", body)
			}
			names = append(names, body["name"])
			writeAdminTestJSON(t, w, http.StatusOK, map[string]any{
				"access_key": "ak", "name": body["name"], "role": "user", "bucket_count": 0,
			})
		}))
		defer ts.Close()
		for _, name := range []string{"Archive client", ""} {
			out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "s3-user", "update", "ak", "--name", name})
			if err != nil {
				t.Fatalf("update name %q: %v\n%s", name, err, out)
			}
		}
		if !slices.Equal(names, []string{"Archive client", ""}) {
			t.Fatalf("names = %#v", names)
		}
	})

	t.Run("list shows name and full access key", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeAdminTestJSON(t, w, http.StatusOK, []map[string]any{{
				"access_key": "full-access-key", "name": "Backup client", "role": "user", "bucket_count": 1,
			}})
		}))
		defer ts.Close()
		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "s3-user", "list"})
		if err != nil {
			t.Fatalf("list users: %v\n%s", err, out)
		}
		for _, want := range []string{"NAME", "ACCESS_KEY", "Backup client", "full-access-key"} {
			if !strings.Contains(out, want) {
				t.Fatalf("list missing %q:\n%s", want, out)
			}
		}
	})

	t.Run("update admin requires yes", func(t *testing.T) {
		var called bool
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			called = true
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "s3-user", "update", "ak", "--role", "admin"})
		if err == nil {
			t.Fatalf("expected error, output:\n%s", out)
		}
		if called {
			t.Fatal("request was sent")
		}
	})

	t.Run("delete requires yes", func(t *testing.T) {
		var called bool
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			called = true
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "s3-user", "delete", "ak"})
		if err == nil {
			t.Fatalf("expected error, output:\n%s", out)
		}
		if called {
			t.Fatal("request was sent")
		}
	})
}

func TestAdminSettingsSetValidationAndPayload(t *testing.T) {
	t.Setenv(configEnvVar, "")

	t.Run("summary output groups editable settings", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != "/api/v1/settings" {
				t.Fatalf("request = %s %s", r.Method, r.URL.Path)
			}
			writeAdminTestJSON(t, w, http.StatusOK, adminTestSettings("calibration", false))
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "settings", "get"})
		if err != nil {
			t.Fatalf("settings get: %v\n%s", err, out)
		}
		for _, want := range []string{
			"Settings",
			"Mode: ready",
			"Restart required: no",
			"Server",
			"Filecoin",
			"filecoin.observability.interval",
			"filecoin.observability.timeout",
			"filecoin.observability.concurrency",
			"Cache",
			"100.00 GiB",
			"cache.lru_high_watermark_percent",
			"cache.lru_low_watermark_percent",
			"worker.tasks.concurrency",
			"worker.tasks.removal_max_pieces",
			"worker.tasks.removal_max_wait",
			"Logging",
		} {
			if !strings.Contains(out, want) {
				t.Fatalf("settings summary missing %q:\n%s", want, out)
			}
		}
	})

	t.Run("every editable setting can be set", func(t *testing.T) {
		for field, metadata := range config.FieldMetadataByPath() {
			if _, known := adminEditableSettings[field]; known != metadata.Editable {
				t.Errorf("setting %s: accepted by settings set = %t, editable = %t", field, known, metadata.Editable)
			}
		}
	})

	t.Run("field getter supports every editable setting", func(t *testing.T) {
		var settings adminSettingsResponse
		data, err := json.Marshal(adminTestSettings("calibration", false))
		if err != nil {
			t.Fatalf("Marshal settings: %v", err)
		}
		if err := json.Unmarshal(data, &settings); err != nil {
			t.Fatalf("Unmarshal settings: %v", err)
		}

		for field := range adminEditableSettings {
			value, err := adminSettingsFieldValue(settings, field)
			if err != nil {
				t.Fatalf("adminSettingsFieldValue(%q): %v", field, err)
			}
			if value == nil {
				t.Fatalf("adminSettingsFieldValue(%q) returned nil", field)
			}
		}
		for field, want := range map[string]any{
			"worker.tasks.removal_max_pieces":    100,
			"worker.tasks.removal_max_wait":      "30m0s",
			"filecoin.observability.interval":    "5m0s",
			"filecoin.observability.timeout":     "5s",
			"filecoin.observability.concurrency": 8,
		} {
			value, err := adminSettingsFieldValue(settings, field)
			if err != nil || value != want {
				t.Fatalf("adminSettingsFieldValue(%q) = %#v, %v; want %#v", field, value, err, want)
			}
		}
	})

	t.Run("high risk changes require yes before put", func(t *testing.T) {
		var putCalled bool
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/settings":
				writeAdminTestJSON(t, w, http.StatusOK, adminTestSettings("calibration", false))
			case r.Method == http.MethodPut:
				putCalled = true
				t.Fatalf("PUT should not be sent")
			default:
				t.Fatalf("request = %s %s", r.Method, r.URL.Path)
			}
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "settings", "set", "filecoin.network=mainnet"})
		if err == nil {
			t.Fatalf("expected error, output:\n%s", out)
		}
		if putCalled {
			t.Fatal("PUT was sent")
		}
	})

	t.Run("network casing does not require yes", func(t *testing.T) {
		var putCalled bool
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/settings":
				writeAdminTestJSON(t, w, http.StatusOK, adminTestSettings("calibration", false))
			case r.Method == http.MethodPut && r.URL.Path == "/api/v1/settings":
				putCalled = true
				writeAdminTestJSON(t, w, http.StatusOK, adminTestSettings("CALIBRATION", false))
			default:
				t.Fatalf("request = %s %s", r.Method, r.URL.Path)
			}
		}))
		defer ts.Close()

		if out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "settings", "set", "filecoin.network=CALIBRATION"}); err != nil {
			t.Fatalf("settings set failed: %v\n%s", err, out)
		}
		if !putCalled {
			t.Fatal("PUT was not sent")
		}
	})

	t.Run("increased server limits require yes before put", func(t *testing.T) {
		var putCalled bool
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/settings":
				writeAdminTestJSON(t, w, http.StatusOK, adminTestSettings("calibration", false))
			case r.Method == http.MethodPut:
				putCalled = true
				t.Fatalf("PUT should not be sent")
			default:
				t.Fatalf("request = %s %s", r.Method, r.URL.Path)
			}
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "settings", "set", "server.max_connections=8192"})
		if err == nil {
			t.Fatalf("expected error, output:\n%s", out)
		}
		if putCalled {
			t.Fatal("PUT was sent")
		}
	})

	t.Run("lowered server limits do not require yes", func(t *testing.T) {
		var putCalled bool
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/settings":
				writeAdminTestJSON(t, w, http.StatusOK, adminTestSettings("calibration", false))
			case r.Method == http.MethodPut && r.URL.Path == "/api/v1/settings":
				putCalled = true
				writeAdminTestJSON(t, w, http.StatusOK, adminTestSettings("calibration", false))
			default:
				t.Fatalf("request = %s %s", r.Method, r.URL.Path)
			}
		}))
		defer ts.Close()

		if out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "settings", "set", "server.max_requests=256"}); err != nil {
			t.Fatalf("settings set failed: %v\n%s", err, out)
		}
		if !putCalled {
			t.Fatal("PUT was not sent")
		}
	})

	t.Run("only turning off encryption of new buckets requires yes", func(t *testing.T) {
		for _, encrypting := range []bool{true, false} {
			var putCalled bool
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				settings := adminTestSettings("calibration", false)
				settings["config"].(map[string]any)["s3"].(map[string]any)["encrypt_new_buckets"] = encrypting
				putCalled = putCalled || r.Method == http.MethodPut
				writeAdminTestJSON(t, w, http.StatusOK, settings)
			}))
			_, err := runAdminCommand(t, []string{
				"synaps3", "admin", "--admin-url", ts.URL, "settings", "set", fmt.Sprintf("s3.encrypt_new_buckets=%t", !encrypting),
			})
			ts.Close()
			if refused := err != nil; refused != encrypting || putCalled == encrypting {
				t.Fatalf("encrypting=%t: error = %v, PUT sent = %t; want only turning it off refused", encrypting, err, putCalled)
			}
		}
	})

	t.Run("payload is nested and typed", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/settings":
				writeAdminTestJSON(t, w, http.StatusOK, adminTestSettings("calibration", false))
			case r.Method == http.MethodPut && r.URL.Path == "/api/v1/settings":
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Fatalf("Decode body: %v", err)
				}
				cache := body["cache"].(map[string]any)
				if cache["max_size_gb"] != float64(8) {
					t.Fatalf("cache.max_size_gb = %#v, want 8", cache["max_size_gb"])
				}
				if cache["lru_high_watermark_percent"] != float64(85) {
					t.Fatalf("cache.lru_high_watermark_percent = %#v, want 85", cache["lru_high_watermark_percent"])
				}
				if cache["lru_low_watermark_percent"] != float64(70) {
					t.Fatalf("cache.lru_low_watermark_percent = %#v, want 70", cache["lru_low_watermark_percent"])
				}
				worker := body["worker"].(map[string]any)
				tasks := worker["tasks"].(map[string]any)
				if tasks["poll_interval"] != "9s" {
					t.Fatalf("worker.tasks.poll_interval = %#v, want 9s", tasks["poll_interval"])
				}
				if tasks["upload_concurrency"] != float64(6) {
					t.Fatalf("worker.tasks.upload_concurrency = %#v, want 6", tasks["upload_concurrency"])
				}
				if tasks["removal_max_pieces"] != float64(150) {
					t.Fatalf("worker.tasks.removal_max_pieces = %#v, want 150", tasks["removal_max_pieces"])
				}
				if tasks["removal_max_wait"] != "10m" {
					t.Fatalf("worker.tasks.removal_max_wait = %#v, want 10m", tasks["removal_max_wait"])
				}
				filecoin := body["filecoin"].(map[string]any)
				if filecoin["with_cdn"] != true {
					t.Fatalf("filecoin.with_cdn = %#v, want true", filecoin["with_cdn"])
				}
				observability := filecoin["observability"].(map[string]any)
				if observability["interval"] != "10m" {
					t.Fatalf("filecoin.observability.interval = %#v, want 10m", observability["interval"])
				}
				if observability["timeout"] != "10s" {
					t.Fatalf("filecoin.observability.timeout = %#v, want 10s", observability["timeout"])
				}
				if observability["concurrency"] != float64(4) {
					t.Fatalf("filecoin.observability.concurrency = %#v, want 4", observability["concurrency"])
				}
				logging := body["logging"].(map[string]any)
				if logging["level"] != "debug" {
					t.Fatalf("logging.level = %#v, want debug", logging["level"])
				}
				s3Access := logging["s3_access"].(map[string]any)
				if s3Access["enabled"] != false {
					t.Fatalf("logging.s3_access.enabled = %#v, want false", s3Access["enabled"])
				}
				if s3Access["level"] != "debug" {
					t.Fatalf("logging.s3_access.level = %#v, want debug", s3Access["level"])
				}
				writeAdminTestJSON(t, w, http.StatusOK, adminTestSettings("calibration", false))
			default:
				t.Fatalf("request = %s %s", r.Method, r.URL.Path)
			}
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{
			"synaps3", "admin", "--admin-url", ts.URL,
			"settings", "set", "cache.max_size_gb=8", "cache.lru_high_watermark_percent=85",
			"cache.lru_low_watermark_percent=70", "worker.tasks.poll_interval=9s",
			"worker.tasks.upload_concurrency=6",
			"worker.tasks.removal_max_pieces=150", "worker.tasks.removal_max_wait=10m",
			"filecoin.with_cdn=true", "filecoin.observability.interval=10m",
			"filecoin.observability.timeout=10s", "filecoin.observability.concurrency=4",
			"logging.level=debug",
			"logging.s3_access.enabled=false", "logging.s3_access.level=debug",
		})
		if err != nil {
			t.Fatalf("settings set: %v\n%s", err, out)
		}
	})

	t.Run("unsupported fields are rejected before request", func(t *testing.T) {
		for _, setting := range []string{"filecoin.private_key=secret", "filecoin.source=legacy"} {
			t.Run(setting, func(t *testing.T) {
				var called bool
				ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					called = true
				}))
				defer ts.Close()

				out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "settings", "set", setting})
				if err == nil {
					t.Fatalf("expected error, output:\n%s", out)
				}
				if called {
					t.Fatal("request was sent")
				}
			})
		}
	})
}

func TestAdminTaskRetryWarnsBeforePosting(t *testing.T) {
	t.Setenv(configEnvVar, "")
	const fallback = "Could not check retry costs. Retrying may incur a wallet transaction fee."
	for _, tc := range []struct {
		name    string
		detail  string
		warning string
	}{
		{"wallet", `{"id":42,"type":"storage_dataset_retire","retryable":true,"retry_warning":"Your wallet may pay a fee."}`, "Your wallet may pay a fee."},
		{"pending request", `{"id":42,"type":"storage_dataset_retire","retryable":true,"retry_warning":"Your wallet may pay a fee. The previous request may still succeed."}`, "Your wallet may pay a fee. The previous request may still succeed."},
		{"observation only", `{"id":42,"type":"storage_dataset_retire","status":"failed","retryable":true,"retry_warning":""}`, ""},
		{"already retried", `{"id":42,"type":"storage_dataset_retire","status":"failed","retryable":false}`, ""},
		{"running before failure", `{"id":42,"type":"storage_dataset_retire","status":"running","retryable":false}`, fallback},
		{"pending before failure", `{"id":42,"type":"storage_dataset_retire","status":"pending","retryable":false}`, fallback},
		{"completed", `{"id":42,"type":"storage_dataset_retire","status":"completed","retryable":false}`, ""},
		{"cancelled", `{"id":42,"type":"storage_dataset_retire","status":"cancelled","retryable":false}`, ""},
		{"missing status", `{"id":42,"type":"storage_dataset_retire","retryable":false}`, fallback},
		{"unknown status", `{"id":42,"type":"storage_dataset_retire","status":"unknown","retryable":false,"retry_warning":""}`, fallback},
		{"ordinary task", `{"id":42,"type":"storage_store","status":"running","retryable":false}`, ""},
		{"old server", `{"id":42,"type":"storage_dataset_retire","status":"failed","retryable":true}`, fallback},
		{"missing retry flag", `{"id":42,"type":"storage_dataset_retire","status":"failed"}`, fallback},
		{"unavailable", "", fallback},
		{"incomplete", `{}`, fallback},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stderr, err := os.CreateTemp(t.TempDir(), "stderr")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = stderr.Close() }()
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/tasks/42":
					if tc.detail == "" {
						http.Error(w, "private diagnostics", http.StatusServiceUnavailable)
						return
					}
					writeAdminTestJSON(t, w, http.StatusOK, map[string]json.RawMessage{"task": json.RawMessage(tc.detail)})
				case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/42/retry":
					if got, err := os.ReadFile(stderr.Name()); err != nil || strings.TrimSpace(string(got)) != tc.warning {
						t.Errorf("stderr before POST = %q, %v, want %q", got, err, tc.warning)
					}
					if r.ContentLength != 0 || r.Header.Get("Content-Type") != "" {
						t.Error("retry request must be empty")
					}
					writeAdminTestJSON(t, w, http.StatusAccepted, map[string]int64{"task_id": 43})
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				}
			}))
			defer ts.Close()
			cmd := newRootCommand()
			var stdout bytes.Buffer
			cmd.Writer, cmd.ErrWriter = &stdout, stderr
			err = cmd.Run(t.Context(), []string{"synaps3", "admin", "--admin-url", ts.URL, "--json", "task", "retry", "42"})
			if err != nil || stdout.String() != "{\n  \"task_id\": 43\n}\n" {
				t.Fatalf("retry = %q, %v", stdout.String(), err)
			}
		})
	}
}

func TestAdminTaskCommandsAndAPIErrorFields(t *testing.T) {
	t.Setenv(configEnvVar, "")

	t.Run("task list help documents execution statuses", func(t *testing.T) {
		out, err := runAdminCommand(t, []string{"synaps3", "admin", "task", "list", "--help"})
		if err != nil {
			t.Fatalf("task list help: %v\n%s", err, out)
		}
		if !strings.Contains(out, "pending, running, completed, failed, or cancelled") {
			t.Fatalf("task list help missing status filters:\n%s", out)
		}
	})

	t.Run("task list query and retry path", func(t *testing.T) {
		var sawList, sawRetry bool
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/tasks":
				sawList = true
				if got := r.URL.Query().Get("status"); got != "failed" {
					t.Fatalf("status query = %q, want failed", got)
				}
				if got := r.URL.Query().Get("limit"); got != "50" {
					t.Fatalf("limit query = %q, want 50", got)
				}
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"tasks": []any{}})
			case r.Method == http.MethodGet && r.URL.Path == "/api/v1/tasks/42":
				writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"task": adminTaskItem{ID: 42, Type: "storage_store", Retryable: true}})
			case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks/42/retry":
				sawRetry = true
				if got := r.Header.Get("X-SynapS3-Settings-Write"); got != "" {
					t.Fatalf("task retry write header = %q, want empty", got)
				}
				writeAdminTestJSON(t, w, http.StatusAccepted, map[string]int64{"task_id": 43})
			default:
				t.Fatalf("request = %s %s", r.Method, r.URL.Path)
			}
		}))
		defer ts.Close()

		if out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "task", "list", "--status", "failed", "--limit", "50"}); err != nil {
			t.Fatalf("task list: %v\n%s", err, out)
		}
		for range 2 {
			out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "task", "retry", "42"})
			if err != nil || out != "Retry task 43\n" {
				t.Fatalf("task retry: %v\n%s", err, out)
			}
		}
		if !sawList || !sawRetry {
			t.Fatalf("sawList=%v sawRetry=%v", sawList, sawRetry)
		}
	})

	t.Run("api errors include fields", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeAdminTestJSON(t, w, http.StatusBadRequest, map[string]any{
				"error":  "invalid settings",
				"fields": []map[string]string{{"field": "cache.max_size_gb", "message": "must be >= 1"}},
			})
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "settings", "get"})
		if err == nil {
			t.Fatalf("expected error, output:\n%s", out)
		}
		if !strings.Contains(err.Error(), "invalid settings") || !strings.Contains(err.Error(), "cache.max_size_gb: must be >= 1") {
			t.Fatalf("error = %v", err)
		}
	})

	t.Run("plain text api errors include fallback body", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusTeapot)
			_, _ = w.Write([]byte("plain failure"))
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "settings", "get"})
		if err == nil {
			t.Fatalf("expected error, output:\n%s", out)
		}
		if !strings.Contains(err.Error(), "admin API error 418: plain failure") {
			t.Fatalf("error = %v", err)
		}
	})

	t.Run("task list includes subject key", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != "/api/v1/tasks" {
				t.Fatalf("request = %s %s", r.Method, r.URL.Path)
			}
			writeAdminTestJSON(t, w, http.StatusOK, map[string]any{
				"tasks": []map[string]any{{
					"id":                  7,
					"type":                "upload_plan",
					"operation":           "Prepare storage",
					"status":              "failed",
					"presentation_status": "Failed",
					"subject_type":        "object_version",
					"subject_key":         "version-1",
					"retry_count":         5,
					"max_attempts":        nil,
					"available_at":        "2026-05-05T10:00:00Z",
				}},
			})
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "task", "list"})
		if err != nil {
			t.Fatalf("task list: %v\n%s", err, out)
		}
		if !strings.Contains(out, "object_version:version-1") {
			t.Fatalf("task output missing subject key:\n%s", out)
		}
		if !strings.Contains(out, "RETRIES/CURRENT LIMIT") || strings.Contains(out, "5/5") {
			t.Fatalf("terminal task output invents a retry limit:\n%s", out)
		}
	})

	t.Run("task list json preserves diagnostic and lifecycle fields", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"tasks": []map[string]any{{
				"id": 9, "type": "storage_store", "operation": "Store content",
				"status": "failed", "presentation_status": "failed",
				"retry_count": 5, "max_attempts": nil, "retryable": false, "acknowledgeable": false,
				"failure_reason": "provider_error", "last_error": "provider unavailable",
				"available_at": "2026-05-05T10:00:00Z", "started_at": "2026-05-05T10:00:01Z",
				"finished_at": "2026-05-05T10:00:02Z", "acknowledged_at": "2026-05-05T10:00:03Z",
				"created_at": "2026-05-05T09:59:00Z", "updated_at": "2026-05-05T10:00:03Z",
			}}})
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "--json", "task", "list"})
		if err != nil {
			t.Fatalf("task list json: %v\n%s", err, out)
		}
		for _, field := range []string{"failure_reason", "started_at", "finished_at", "acknowledged_at", "created_at", "updated_at"} {
			if !strings.Contains(out, `"`+field+`"`) {
				t.Fatalf("task list json dropped %s: %s", field, out)
			}
		}
		if !strings.Contains(out, `"max_attempts": null`) {
			t.Fatalf("task list json dropped the nullable current limit: %s", out)
		}
	})

	t.Run("task list preserves retry warnings alongside details", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"tasks": []map[string]any{
				{"id": 3, "last_error": "The transaction reverted.", "retry_warning": "Your wallet may pay a fee."},
				{"id": 2, "status_message": "Checking the transaction.", "retry_warning": ""},
				{"id": 1},
			}})
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "--json", "task", "list"})
		if err != nil || strings.Count(out, `"retry_warning"`) != 2 ||
			!strings.Contains(out, `"retry_warning": "Your wallet may pay a fee."`) || !strings.Contains(out, `"retry_warning": ""`) {
			t.Fatalf("task list JSON retry warnings: %v\n%s", err, out)
		}
		out, err = runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "task", "list"})
		if err != nil || !strings.Contains(out, "The transaction reverted. Your wallet may pay a fee.\n") ||
			!strings.Contains(out, "Checking the transaction.\n") {
			t.Fatalf("task list retry warnings: %v\n%s", err, out)
		}
	})

	t.Run("task list shows presentation status and message", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != "/api/v1/tasks" {
				t.Fatalf("request = %s %s", r.Method, r.URL.Path)
			}
			writeAdminTestJSON(t, w, http.StatusOK, map[string]any{
				"tasks": []map[string]any{{
					"id":                  8,
					"type":                "cache_evict",
					"operation":           "Free local cache space",
					"subject_type":        "object_version",
					"subject_key":         "version-2",
					"status":              "pending",
					"presentation_status": "Waiting",
					"retry_count":         5,
					"max_attempts":        3,
					"wait_reason":         "durability_pending",
					"status_message":      "Waiting for durable storage",
					"available_at":        "2026-05-05T10:00:00Z",
				}},
			})
		}))
		defer ts.Close()

		out, err := runAdminCommand(t, []string{"synaps3", "admin", "--admin-url", ts.URL, "task", "list"})
		if err != nil {
			t.Fatalf("task list: %v\n%s", err, out)
		}
		if !strings.Contains(out, "DETAILS") || strings.Contains(out, "LAST_ERROR") {
			t.Fatalf("task output did not use details column:\n%s", out)
		}
		if !strings.Contains(out, "Waiting for durable storage") || strings.Contains(out, "durability_pending") {
			t.Fatalf("task output missing waiting details:\n%s", out)
		}
		if !strings.Contains(out, "RETRIES/CURRENT LIMIT") || !strings.Contains(out, "5/2") {
			t.Fatalf("task output changed previously scheduled retries:\n%s", out)
		}
	})
}

func TestAdminStorageConfirmationCommands(t *testing.T) {
	t.Setenv(configEnvVar, "")

	for _, format := range []string{"table", "json"} {
		t.Run("list "+format, func(t *testing.T) {
			var sawList bool
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/api/v1/storage-confirmations":
					sawList = true
					if got := r.URL.Query().Get("status"); got != "needs_attention" {
						t.Fatalf("status = %q, want needs_attention", got)
					}
					if got := r.URL.Query().Get("limit"); got != "25" {
						t.Fatalf("limit = %q, want 25", got)
					}
					writeAdminTestJSON(t, w, http.StatusOK, []map[string]any{{
						"request_id": "request-1", "task_id": 12345,
						"submit_error":    "provider returned HTTP 500:\n piece not found",
						"data_set_row_id": 9, "provider_id": "provider-1", "data_set_id": "dataset-1",
						"piece_count": 3, "piece_cids": []string{"bafy-piece-1", "bafy-piece-2", "bafy-piece-3"},
						"tx_hash": "0xcommit", "confirmed_tx_hash": "0xreplacement", "reason_code": "confirmation_timeout",
						"submitted_at": "2026-08-30T01:00:00Z", "attention_at": "2026-08-30T01:15:00Z",
					}, {
						"request_id": "request-2", "data_set_row_id": 10, "provider_id": "provider-2",
						"piece_count": 1, "piece_cids": []string{"bafy-piece-4"},
						"tx_hash": nil, "confirmed_tx_hash": nil, "reason_code": "provider_rejected",
						"submitted_at": "2026-08-30T02:00:00Z", "attention_at": "2026-08-30T02:00:00Z",
					}})
				default:
					t.Fatalf("request = %s %s", r.Method, r.URL.Path)
				}
			}))
			defer ts.Close()

			args := []string{"synaps3", "admin", "--admin-url", ts.URL, "storage-confirmation", "list", "--limit", "25"}
			if format == "json" {
				args = append(args, "--json")
			}
			out, err := runAdminCommand(t, args)
			if err != nil {
				t.Fatalf("storage-confirmation list: %v\n%s", err, out)
			}
			if format == "json" {
				var rows []map[string]json.RawMessage
				if err := json.Unmarshal([]byte(out), &rows); err != nil {
					t.Fatalf("decode list output: %v\n%s", err, out)
				}
				if len(rows) != 2 {
					t.Fatalf("list returned %d rows, want 2", len(rows))
				}
				if string(rows[0]["tx_hash"]) != `"0xcommit"` || string(rows[0]["confirmed_tx_hash"]) != `"0xreplacement"` {
					t.Fatalf("list lost transaction hashes: %s", out)
				}
				if string(rows[1]["tx_hash"]) != "null" || string(rows[1]["confirmed_tx_hash"]) != "null" {
					t.Fatalf("unknown hashes must be explicit null: %s", out)
				}
				for _, row := range rows {
					if _, ok := row["transaction_id"]; ok {
						t.Fatalf("list returned transaction_id alias: %s", out)
					}
				}
			} else {
				for _, want := range []string{
					"REQUEST", "PIECES", "SUBMITTED AT", "TASK ID", "PROVIDER RESPONSE",
					"SUBMITTED TRANSACTION", "CONFIRMED TRANSACTION",
					"request-1", "12345", "provider-1", "dataset-1", "0xcommit", "0xreplacement", "confirmation_timeout",
					"2026-08-30T01:00:00Z", "2026-08-30T01:15:00Z", "provider returned HTTP 500: piece not found",
				} {
					if !strings.Contains(out, want) {
						t.Fatalf("list output missing %q:\n%s", want, out)
					}
				}
			}
			if !sawList {
				t.Fatal("list request was not sent")
			}
		})
	}
}

func runAdminCommand(t *testing.T, args []string) (string, error) {
	t.Helper()
	cmd := newRootCommand()
	var out bytes.Buffer
	cmd.Writer = &out
	cmd.ErrWriter = &out
	err := cmd.Run(context.Background(), args)
	return out.String(), err
}

func writeAdminTestJSON(t *testing.T, w http.ResponseWriter, status int, value any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		t.Fatalf("Encode: %v", err)
	}
}

func adminTestSettings(network string, allowPrivate bool) map[string]any {
	return map[string]any{
		"mode":             "ready",
		"config_path":      "/tmp/config.toml",
		"writable":         true,
		"restart_required": false,
		"env_managed":      map[string]string{},
		"config": map[string]any{
			"server": map[string]any{
				"port":                ":8080",
				"max_connections":     4096,
				"max_requests":        512,
				"read_stall_timeout":  "1m0s",
				"write_stall_timeout": "1m0s",
				"tls": map[string]any{
					"enabled":   false,
					"cert_file": "",
					"key_file":  "",
				},
			},
			"s3": map[string]any{"region": "us-east-1"},
			"filecoin": map[string]any{
				"network":                network,
				"rpc_url":                "https://rpc.example.test",
				"with_cdn":               false,
				"allow_private_networks": allowPrivate,
				"default_copies":         3,
				"observability": map[string]any{
					"interval":    "5m0s",
					"timeout":     "5s",
					"concurrency": 8,
				},
			},
			"cache": map[string]any{
				"dir":                        "/tmp/cache",
				"max_size_gb":                100,
				"eviction_policy":            "lru",
				"lru_high_watermark_percent": 90,
				"lru_low_watermark_percent":  80,
			},
			"worker": map[string]any{
				"tasks": map[string]any{
					"concurrency":        12,
					"poll_interval":      "5s",
					"lease_duration":     "5m0s",
					"max_retries":        5,
					"retention":          "168h0m0s",
					"upload_concurrency": 4,
					"commit_max_pieces":  32,
					"commit_max_wait":    "30s",
					"commit_max_backlog": 256,
					"removal_max_pieces": 100,
					"removal_max_wait":   "30m0s",
				},
			},
			"logging": map[string]any{
				"level":     "info",
				"format":    "text",
				"s3_access": map[string]any{"enabled": true, "level": "info"},
			},
		},
	}
}

func containsString(values []string, want string) bool {
	return slices.Contains(values, want)
}

func TestAdminTaskCommandsSelectScope(t *testing.T) {
	t.Setenv(configEnvVar, "")
	for _, command := range []string{"list", "stats"} {
		for _, scope := range []string{"work", "history"} {
			t.Run(command+"/"+scope, func(t *testing.T) {
				ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Query().Get("scope") != scope {
						t.Fatalf("scope = %q, want %s", r.URL.Query().Get("scope"), scope)
					}
					if command == "list" {
						writeAdminTestJSON(t, w, http.StatusOK, map[string]any{"tasks": []any{}})
					} else {
						writeAdminTestJSON(t, w, http.StatusOK, []any{})
					}
				}))
				defer ts.Close()
				args := []string{"synaps3", "admin", "--admin-url", ts.URL, "task", command}
				if scope != "work" {
					args = append(args, "--scope", scope)
				}
				if out, err := runAdminCommand(t, args); err != nil {
					t.Fatalf("task %s: %v %s", command, err, out)
				}
			})
		}
	}
}
