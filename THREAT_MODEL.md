# SynapS3 Threat Model

SynapS3 is a self-hosted S3 gateway for Filecoin. Its [APIs and workers](internal/app/runtime.go) share one process.

## Assets and Data Flow

- **Objects.** SynapS3 acknowledges writes after storing the bytes locally and committing the version to PostgreSQL. Objects under 127 bytes live only in PostgreSQL. Larger objects may exist only in cache until upload. Versions within a bucket can share content.
- **Secrets and funds.** Configuration and environment variables supply Admin secrets and the wallet key for FIL and USDFC. Database backups include plaintext S3 secret keys and may contain signed transactions.
- **Releases.** The gateway image includes the dashboard and runs with deployment credentials.

## Trust Boundaries

- **S3.** VersityGW checks roles, ownership, and bucket ACLs. Public reads are configurable. Clients control object keys, metadata, and payloads. Authorized uploads and bucket creation can incur charges.
- **Admin.** The dashboard uses sessions and `synaps3 admin` uses HTTP Basic authentication. The API controls data, credentials, tasks, and funds. Setup mode limits management to settings and Filecoin preflight.
- **Configuration.** Environment variables override TOML and block Admin edits to those fields. Preflight can contact a proposed RPC endpoint before saving.
- **Providers.** URLs, status reports, and bytes are untrusted even from approved providers. Replication can pass one provider's retrieval URL to another.
- **Filecoin.** SynapS3 signs locally and relies on RPC for chain state and receipts. Admin queues wallet operations. Standalone `wallet deposit` and `wallet approve` submit directly.
- **Publication.** PR image jobs request package write access. CI can publish PR tags for same-repository PRs except those from Dependabot. A separate workflow publishes release manifests.

## Threat Scenarios

These hypotheses guide review against the [security policy](SECURITY.md).

| Starting condition | Potential impact | Controls to verify |
| --- | --- | --- |
| Cross-site request from a signed-in operator's browser | Unauthorized spending or credential changes | [CSRF and origin checks](internal/admin/auth.go) |
| Client-selected version, upload ID, or batch entry | Reads or deletions beyond the caller's grant | [Bucket and key binding](internal/backend/) and per-item authorization |
| Provider-controlled URL, download, or status | Internal network access, corrupt reads, or premature eviction | [Address filtering](internal/synapse/pdp_status.go), [read verification](internal/objectreader/), [commit proofs](internal/storagecommit/) |
| Worker lease loss after payment submission | Duplicate payment | [Wallet recovery](internal/task/wallet/) and replay checks |
| Contributor-controlled PR build | Release image substitution | [Tag and publish rules](.github/actions/docker-image/action.yml) |

## Assumptions and Limitations

- The model assumes a trusted host, protected backups, and one instance per database and wallet. Database locks cannot prevent wallet reuse across databases.
- S3 defaults to HTTP on `:8080`. Production assumes TLS. The [Compose HTTPS overlay](compose.admin-https.yaml) proxies only Admin and trusts forwarded headers from `127.0.0.1`.
- Admin defaults to loopback with authentication enabled. Dashboard assets and `/healthz` require no login.
- Bucket names are public on chain. SynapS3 provides no server-side encryption. Providers see uploaded bytes and may retain them after deletion.
- Replica counts reflect distinct slots recorded locally as readable. Live availability can differ.
