# Contributing to SynapS3

## Setup

Prerequisites and the build are in [Build from Source](docs/en/getting-started/source.md). `make check`, `make lint`, and `make fmt` also need golangci-lint v2; CI pins its version in `.github/workflows/ci.yml`.

Go tests start a PostgreSQL 18 container through testcontainers, so Docker must be running. To use an existing server instead, set `SYNAPS3_POSTGRES_TEST_DSN` to a DSN whose role can create databases and schemas.

## Development

- `make check`: Go and UI lint, UI unit tests, and Go tests. Run it before opening a pull request.
- `make lint`: Go and UI lint only, without tests.
- `make fmt`: format Go and UI code.
- Run one Go test with `go test -tags dev -count=1 -run '^TestName$' ./internal/<pkg>`.
- `make check` does not run the system, S3 compatibility, race, or integration tests; each has its own `Makefile` target. When you change concurrent code, run `make test-race`; it covers the packages listed in `RACE_PACKAGES`.
- Dashboard Playwright tests in `ui/e2e` are not in CI. Run `make ui-e2e-install` once, then `make verify-e2e` with `SYNAPS3_POSTGRES_TEST_DSN` set.
- `make test-s3-compatibility` needs `aws`, `rclone`, and `mc` on `PATH`; CI uses the versions in `.github/actions/setup-s3-clients/action.yml`.
- `make ui-dev` serves the dashboard with Vite and proxies `/api` to the Admin API on `localhost:9090`.
- For a persisted value that may grow, put `//exhaustive:enforce` on the switch in its `Valid()` method and on every switch that decides behavior from it.
- Cover a migration's constraints in the schema tests in `internal/db/migrations`. Give a migration its own test only when it rewrites existing rows or adds a constraint they must meet: apply the earlier migrations, insert rows, then run it.

Without the `dev` build tag, Go builds, tests, and lint of packages that depend on `internal/admin` (including `internal/backend`) embed `ui/dist/.embed` and fail if it is missing. Run `make ui-build` first, or use the `dev` build tag.

### Integration tests

`make test-integration` runs against the Filecoin Calibration testnet and is not part of CI. Put `SYNAPS3_CALIBRATION_PRIVATE_KEY=0x...` for a funded test wallet in `.env.test` at the repository root and `chmod 600` it. The tests spend the wallet's testnet funds, including at most one spending approval and one capped deposit. When they finish, they terminate the wallet's data sets for `calibration-e2e-` buckets, one transaction each, so run them one at a time per wallet.

## Writing tests

Wait for the event, never for an amount of time, and bound the wait with `testwait.Timeout`. Task engine tests use the helpers in `internal/task/engine_wait_test.go`; system tests call `e2e.WaitForNoLiveTasks` before reading what tasks produced. Lint rejects `time.Sleep` in tests.

## UI

Dashboard conventions are in [`ui/AGENTS.md`](ui/AGENTS.md).

## Documentation

`README.md` and `docs/` are for people who deploy and operate SynapS3. `docs/en` is the source; update `docs/zh` with the same facts in the same change. Check the site with `make docs-build`.

## Commits and pull requests

Commit messages and pull request titles follow [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/).

## Security

Report vulnerabilities privately with **Report a vulnerability** on the repository's [Security advisories](https://github.com/strahe/SynapS3/security/advisories) page, not in a public issue.
