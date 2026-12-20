# Changelog

## 0.1.1

- Fixed: the CLI entry point now only runs when executed directly (resolved with `realpathSync`, so `npx` and global symlinks work), and stdout is drained before `--limit` exits so piped NDJSON is never truncated.
- Fixed: unknown channels and unknown options now exit with code 2 and a clear message instead of being silently ignored.
- Added `--version` / `-v`, top-level `main` and `types` fields, and a `prepublishOnly` check.
- Added a live mainnet smoke test (`npm run smoke`), expanded README with jq recipes and troubleshooting, plus `SECURITY.md`, `CONTRIBUTING.md`, and this changelog.

## 0.1.0

- Initial release: CLI and library streaming Hyperliquid `bbo`, `l2Book`, `trades`, and `activeAssetCtx` feeds via `@siebly/hyperliquid-api`, with pretty and NDJSON output.
