# Changelog

## Unreleased

- Added historical and live technical indicators (`--indicators`, `--indicator-period`) for SMA, EMA, RSI, MACD, Bollinger Bands, ATR and rolling VWAP, with crossing detection, Server-Sent Events and CSV export. Library functions: `fetchHyperliquidIndicators`, `startHyperliquidIndicators`, `calculateHyperliquidIndicators` and `indicatorsToCsv`.

- Added historical exchange candle downloads with a transition to live WebSocket updates (`--backfill`, `--history-only`), recovery after reconnection, completed-candle output (`--closed-candles`) and CSV export (`--csv`). Library functions: `fetchHyperliquidCandles`, `startHyperliquidCandles` and `candlesToCsv`.

- Added live and offline order book summaries (`--book-summary`, `--depth-bps`, `--quote-amounts`, library function `createBookSummariser`) with spreads, microprice, depth bands, imbalance and estimated buy and sell fills.

- Added live and offline trade aggregation into OHLCV, VWAP and buy/sell order-flow windows (`--aggregate-trades`, library function `createTradeAggregator`).

- Added a local HTTP and Server-Sent Events relay with a browser dashboard (`--serve`, `--allow-origin`, library function `createStreamRelay`), including filtering, snapshots and client reconnection.

- Added recording with file rotation and gzip compression (`--record`, `--rotate-mb`), offline replay with speed and market filters (`--replay`, `--speed`), and public trade filters (`--min-trade-notional`, `--trade-side`, `--dedupe-trades`). These features are also available as library functions.

- Added read-only account streams by public address (`--user` or the library `user` option): `userFills`, `orderUpdates`, `openOrders`, `clearinghouseState`, `allDexsClearinghouseState`, `spotState` and `userFundings`, with optional HIP-3 DEX selection via `--dex`. Account channels can be combined with market channels.
- Fixed: terminal output no longer drops events that arrive before the start-up promise resolves. Added the `onCoinsResolved` callback. The CLI now handles SIGINT and SIGTERM during start-up as well.
- Fixed: aborting during start-up no longer opens or leaves open a WebSocket connection, and a failed start-up closes the client.


## 0.2.0

- Added `candle` (with configurable `--interval`, default `1m`) and market-wide `allMids` WebSocket channels.
- Added `streamHyperliquidEvents(options)` async generator export so TypeScript callers can consume live Hyperliquid events with `for await ... of`, plus `AbortSignal` cancellation support on `startHyperliquidStream`.
- Added `--duration <seconds>` for timed CLI captures and `--flag=value` syntax support across CLI flags, plus coin and channel deduplication.
- Added a `node:test` unit test suite (`npm test`) wired into `prepublishOnly` and GitHub Actions CI.

## 0.1.1

- Fixed: the CLI entry point now only runs when executed directly (resolved with `realpathSync`, so `npx` and global symlinks work), and stdout is drained before `--limit` exits so piped NDJSON is never truncated.
- Fixed: unknown channels and unknown options now exit with code 2 and a clear message instead of being silently ignored.
- Added `--version` / `-v`, top-level `main` and `types` fields, and a `prepublishOnly` check.
- Added a live mainnet smoke test (`npm run smoke`), expanded README with jq recipes and troubleshooting, plus `SECURITY.md`, `CONTRIBUTING.md`, and this changelog.

## 0.1.0

- Initial release: CLI and library streaming Hyperliquid `bbo`, `l2Book`, `trades`, and `activeAssetCtx` feeds via `@siebly/hyperliquid-api`, with pretty and NDJSON output.
