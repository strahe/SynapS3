// Package config loads, validates, and persists SynapS3 configuration. A new
// option needs its struct field, default, validation, metadata, and
// persistence here, and docs/en and docs/zh. An option the dashboard can edit
// also needs the Admin settings API, the CLI settings tables in cmd/synaps3,
// the setup-mode allowlist there if validation can reject it, and the
// dashboard settings client, payload, and page. A removed option goes in the
// removed-key lists that loading checks.
package config
