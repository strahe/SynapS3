# Contributing to SynapS3

## Setup

Prerequisites and the build are in [Build from Source](docs/en/getting-started/source.md). `make check` and `make fmt` also need golangci-lint v2; CI pins its version in `.github/workflows/ci.yml`.

Go tests start a PostgreSQL 18 container through testcontainers, so Docker must be running. To use an existing server instead, set `SYNAPS3_POSTGRES_TEST_DSN` to a role that can create databases and schemas.

## Development

- `make check`: Go and UI lint, UI unit tests, and Go tests. Run it before opening a pull request.
- `make fmt`: format Go and UI code.
- `make check` does not run the system, S3 compatibility, race, or integration tests; each has its own `Makefile` target. When you change concurrent code, run `make test-race`; it covers the packages listed in `RACE_PACKAGES`.
- `make test-s3-compatibility` needs `aws`, `rclone`, and `mc` on `PATH`; CI uses the versions in `.github/actions/setup-s3-clients/action.yml`.
- `make ui-dev` serves the dashboard with Vite and proxies `/api` to the Admin API on `localhost:9090`.
- For a persisted value that may grow, put `//exhaustive:enforce` on the switch in its `Valid()` method and on every switch that decides behavior from it.
- A migration gets no test of its own; cover its constraints in the schema tests in `internal/db/migrations`.

Without the `dev` build tag, Go builds, tests, and lint of packages that depend on `internal/admin` (including `internal/backend`) embed `ui/dist` and fail if it is missing. Run `make ui-build` first, or use the `dev` build tag.

### Integration tests

`make test-integration` runs against the Filecoin Calibration testnet and is not part of CI. Put `SYNAPS3_CALIBRATION_PRIVATE_KEY=0x...` for a funded test wallet in `.env.test` at the repository root and `chmod 600` it. The tests spend the wallet's testnet funds, including at most one spending approval and one capped deposit transaction.

## UI

- `ui/src/components/ui/` holds components added with the shadcn CLI. Update them through the CLI; edit one by hand only as a deliberate fork.
- Do not add or extend Playwright end-to-end tests (`ui/e2e/`). Add UI unit tests (`ui/test/`) only when a behavior needs one.
- UI unit tests run under Node's type stripping: the tests and every module they load can import values only from `.ts` files (not TSX), by relative path with the extension. `import type` is erased, so it may use `@/` aliases.

## Documentation

`README.md` and `docs/` are for people who deploy and operate SynapS3. `docs/en` is the source; update `docs/zh` with the same facts in the same change. Check the site with `make docs-build`.

## Commits and pull requests

Commit messages and pull request titles follow [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/).

## Security

Report vulnerabilities privately with **Report a vulnerability** on the repository's [Security advisories](https://github.com/strahe/SynapS3/security/advisories) page, not in a public issue.
