// Package config loads, validates, and persists SynapS3 configuration. A new
// option needs its struct field, default, validation, metadata, and
// persistence here; the Admin settings API; the CLI settings tables and the
// setup-mode allowlist in cmd/synaps3; the dashboard settings client, payload,
// and page; and docs/en and docs/zh. A removed option goes in the removed-key
// lists that loading checks.
package config
