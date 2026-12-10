# AGENTS.md

SynapS3 is a self-hosted S3-compatible gateway for Filecoin storage. An S3 write is stored in the local cache and committed to PostgreSQL before SynapS3 responds; background tasks then upload, replicate, and clean up data with Filecoin storage providers, and run wallet operations. An object smaller than 127 bytes is stored only in PostgreSQL, in its version row.

`internal/app` assembles the runtime. S3 requests go through VersityGW into `internal/backend`; `internal/admin` serves the Admin API and the dashboard built from `ui/`.

`internal/worker` runs background tasks; their handlers live in `internal/task/<module>`. A module imports only `internal/task/binding` from `internal/task` and shares code with other modules through a domain package such as `internal/storagepipeline`. A package's invariants are in its package comment.

## Project rules

- One SynapS3 instance runs per database, so code may rely on in-process locks.
- PostgreSQL 18 is the only supported database. Use its features directly.
- Background work that changes domain records, stores or removes data on a storage provider, or sends a chain transaction must be a task type registered in `internal/task/register.go` and run by `internal/worker`. Only read-only provider and chain calls, such as health checks, and the local startup recovery and cache-access bookkeeping started in `internal/app/runtime.go` run outside it.
- Run `make test-integration` only when asked.

Before building, testing, or committing, read @CONTRIBUTING.md.
