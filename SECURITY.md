# Security Policy

## Reporting a Vulnerability

[Report privately on GitHub](https://github.com/strahe/SynapS3/security/advisories/new). Include the version, required permissions, reproduction steps, and impact. Redact secrets.

## System and Scope

This policy covers SynapS3, its deployment, and its release workflows. The [threat model](THREAT_MODEL.md) maps trust boundaries and deployment assumptions to the code.

## Security Invariants

### Access and credentials

- Enforce [S3 permissions](docs/en/reference/s3-compatibility.md#access-control) on both sides of a copy and each batch item. Reject public write grants. Writers may add delete markers. Deleting specific versions requires bucket ownership or the S3 `admin` role, even with `FULL_CONTROL`.
- No S3 role grants Admin API access. Apply [Admin authentication](docs/en/reference/admin-api.md#authentication) to management data, event streams, and `/metrics`. Revoked sessions cannot authorize access or refresh. Setup sessions end on restart.
- Require CSRF tokens for cookie-authenticated changes. Reject Basic authentication when browser headers indicate another origin. Trust forwarding headers only from `admin.trusted_proxies`.
- Render object names and provider messages as text. Serve dashboard downloads as attachments.
- Return S3 secret keys only at creation or rotation. Never expose wallet private keys or raw signed transactions via the API. Redact secrets and signed transactions from logs and errors.

### Storage integrity

- Bind versions and multipart uploads to their bucket and key. Enforce size and capacity limits during streaming and multipart assembly.
- Keep cache paths under the configured root. Verify the database's [cache binding](docs/en/configuration/runtime-data.md#cache-identity) before serving objects.
- Block private provider destinations, including after DNS resolution or redirects, unless `filecoin.allow_private_networks` is enabled.
- Verify the entire piece against its recorded PieceCID before completing remote reads, including ranges. Never cache partial or invalid downloads.
- Sign the ordered list of PieceCIDs. Confirm replica commits only when the payer's on-chain nonce record maps the full signed batch to consecutive piece IDs in the target data set.
- Evict live content only when it meets the [durability threshold](docs/en/concepts/filecoin-storage-flow.md#target-and-minimum-replicas) and no pending work needs the bytes. Preserve shared content when deleting versions.

### Spending and recovery

- Authorized S3 uploads and bucket creation may incur storage charges without granting wallet management privileges.
- Require explicit operator requests for deposits, withdrawals, and unlimited FWSS approval. New provider replacements require confirmation of current prices.
- Bind signatures to the intended payer, chain, contracts, and operation. Deduplicate Admin wallet operations by type and `client_request_id`. Reject conflicting amounts.
- For background tasks, only a worker in execute mode with a valid lease may initiate provider writes or chain transactions. Record each attempt durably before submission.
- If a wallet broadcast is uncertain and its hash is unknown, stop the task. Rebroadcast only the verified original signed transaction. A submitted transaction requires a matching successful receipt for confirmation.

## Reportable Findings and Severity Context

Report reachable paths to unauthorized access, corruption, data loss, service disruption, unintended spending, or artifact tampering. Identify the actor, required privileges, and deployment conditions. For build or test code, trace the impact to credentials, services, or published artifacts.

Assess severity by exposure, scope, funds at risk, and reversibility. Distinguish reversible delete markers from permanent version loss.
