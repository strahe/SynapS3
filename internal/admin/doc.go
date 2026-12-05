// Package admin serves the Admin API and dashboard. Responses carry product
// fields only, never task input, checkpoints, resume mode, or claim
// generations. Action availability comes from server flags such as retryable
// and acknowledgeable. Tasks offer only Retry and Acknowledge, and every
// recovery action reuses task Retry. User-facing text uses product terms and
// carries the underlying error details, redacted with internal/errtext.
package admin
