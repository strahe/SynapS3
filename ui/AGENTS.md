# ui/AGENTS.md

Dashboard conventions.

- Keep pages dense and operational, not marketing-style.
- `src/lib/components/ui/` holds components added with the shadcn-svelte CLI. Update them through the CLI. Edit one by hand only as a deliberate fork. Composed components go in `src/lib/components/app` or a feature folder.
- Use the types in `src/api/client.ts`. Enable actions from server flags such as `retryable` and `acknowledgeable`, never from local status checks.
- Show copyable IDs, hashes, URLs, and errors with `CopyableValue`.
- Page subtitles state facts about the current data, never fixed help text.
- A tab's filters or summary sit on the TabsList row; actions for one tab sit inside that tab, not in the page header.
- Row details open in a right-side Sheet built with `DetailHeader` and `DetailBody`; use a large dialog only for a view built around a wide table.
- Page tables use `px-4` cells; tables in dialogs and sheets use `px-3`. Warning and success notices use `Banner`.
- Failure text reads "Could not <operation>" and shows the error details. Without an underlying error, state what was observed and for how long, such as "provider still reports the piece missing after 30m". Never show internal names such as checkpoint, evidence, or claim.
- Copy: load failures use `PageError` with Retry; failures of row or page-header actions use `toast.error`, while forms, dialogs, sheets, and cards report next to the control. Danger confirmation titles are imperative with no question mark. Success toasts read "<thing> <past participle>". "Refresh" reloads what is shown; "Check now" starts a new check.
- Unit tests in `test/` run with Vitest. Run one with `pnpm exec vitest run test/<name>.test.ts`.
- `pnpm run check` runs svelte-check and Biome. Use `pnpm run format` to apply safe fixes and organize imports.
