# ui/AGENTS.md

Dashboard conventions.

- Keep pages dense and operational, not marketing-style.
- `src/components/ui/` holds components added with the shadcn CLI. Update them through the CLI; edit one by hand only as a deliberate fork. Composed components go in `src/components/app` or a feature folder.
- Use the types in `src/api/client.ts`. Enable actions from server flags such as `retryable` and `acknowledgeable`, never from local status checks.
- Show copyable IDs, hashes, URLs, and errors with `CopyableValue`.
- Page subtitles state facts about the current data, never fixed help text.
- A tab's filters or summary sit on the TabsList row; actions for one tab sit inside that tab, not in the page header.
- Row details open in a right-side Sheet built with `DetailHeader` and `DetailBody`; use a large dialog only for a view built around a wide table.
- Page tables use `px-4` cells; tables in dialogs and sheets use `px-3`. Warning and success notices use `Banner`.
- Failure text reads "Could not <operation>" and shows the error details. Without an underlying error, state what was observed and for how long, such as "provider still reports the piece missing after 30m". Never show internal names such as checkpoint, evidence, or claim.
- Copy: load failures use `PageError` with Retry; failures of row or page-header actions use `toast.error`, while forms, dialogs, sheets, and cards report next to the control. Danger confirmation titles are imperative with no question mark. Success toasts read "<thing> <past participle>". "Refresh" reloads what is shown; "Check now" starts a new check.
- Unit tests in `test/` run under Node's type stripping: the tests and every module they load can import project values only from `.ts` files (not TSX), by relative path with the extension. `import type` is erased, so it may use `@/` aliases. Run one with `node --experimental-strip-types --test test/<name>.test.ts`.
- `pnpm run check` runs Biome only; type-check with `pnpm run build`.
