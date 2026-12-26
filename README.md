# hyperliquid-ws-stream

[![CI](https://github.com/harbourlark/hyperliquid-ws-stream/actions/workflows/ci.yml/badge.svg)](https://github.com/harbourlark/hyperliquid-ws-stream/actions/workflows/ci.yml)
[![npm](https://img.shields.io/npm/v/hyperliquid-ws-stream.svg)](https://www.npmjs.com/package/hyperliquid-ws-stream)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.8-3178C6?logo=typescript&logoColor=white)](https://www.typescriptlang.org/)
[![Node.js](https://img.shields.io/badge/Node.js-%3E%3D20-339933?logo=node.js&logoColor=white)](https://nodejs.org/)
[![Licence: MIT](https://img.shields.io/badge/Licence-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

Stream live Hyperliquid WebSocket market data from your terminal or your own TypeScript code: BBO spreads, fast L2 order books, trades, OHLCV candles, market-wide `allMids`, and active asset contexts (mark price, funding, open interest). Output is readable terminal lines, NDJSON for `jq` and log shippers, or an `AsyncIterable` stream in Node.js.

No API keys, no wallet, no config. Transport, reconnection, and heartbeats are handled by the [`@siebly/hyperliquid-api`](https://github.com/sieblyio/hyperliquid-api) SDK, and every event is typed with its exported `WebsocketMessageEvent` union.

## Architecture

```
Hyperliquid WebSocket API (mainnet or --testnet)
        |
        v
@siebly/hyperliquid-api WebsocketClient
  (connection, heartbeats, reconnect, typed events)
        |
        v
buildSubscriptions(coins, channels, { fastL2, interval })
  -> bbo | l2Book | trades | activeAssetCtx | candle | allMids
        |
        v
startHyperliquidStream({ onEvent, signal }) / streamHyperliquidEvents({ signal })
   |                         |
   v                         v
hl-stream CLI            your own code (callback or for-await)
   |-- pretty lines (default)
   '-- NDJSON (--json)  ->  jq / files / log collectors
```

## Quick start

Run it with no install:

```bash
npx hyperliquid-ws-stream --coins BTC,ETH --channels bbo,trades
```

Install globally to get the `hl-stream` command:

```bash
npm install -g hyperliquid-ws-stream
hl-stream --coins HYPE,BTC --channels l2Book,candle,allMids --interval 1m
```

Build from source:

```bash
git clone https://github.com/harbourlark/hyperliquid-ws-stream.git
cd hyperliquid-ws-stream
npm install
npm run build
node dist/cli.js --coins BTC,ETH,SOL --channels bbo,trades
```

## CLI options

Flags accept either `--flag value` or `--flag=value`.

| Flag | Default | Description |
| --- | --- | --- |
| `--coins <list>` | `BTC,ETH,SOL` | Comma-separated coin symbols (upper-cased and deduplicated automatically) |
| `--channels <list>` | `bbo,trades` | Any of `bbo`, `l2Book`, `trades`, `activeAssetCtx`, `candle`, `allMids`. Unknown names exit with code 2 |
| `--interval <iv>` | `1m` | Candle interval for `candle` (`1m`, `3m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `8h`, `12h`, `1d`, `3d`, `1w`, `1M`) |
| `--json` | off | Emit one JSON object per event (NDJSON) |
| `--testnet` | off | Connect to Hyperliquid testnet instead of mainnet |
| `--no-fast` | off | Disable `fast: true` on `l2Book` subscriptions |
| `--limit <n>` | `0` (unlimited) | Exit with code 0 after `n` WebSocket events |
| `--duration <sec>` | `0` (unlimited) | Exit with code 0 after `sec` seconds (flushes stdout cleanly) |
| `-v, --version` | | Print the package version |
| `-h, --help` | | Show usage |

Unknown or incomplete options exit with code 2. `Ctrl+C` (SIGINT) and SIGTERM close the socket and exit cleanly.

## Channels

| Channel | Subscription sent | Pretty output |
| --- | --- | --- |
| `bbo` | `{ type: 'bbo', coin }` | best bid and ask with sizes, spread in basis points |
| `l2Book` | `{ type: 'l2Book', coin, fast }` | bid/ask level counts, top bid, top ask |
| `trades` | `{ type: 'trades', coin }` | one line per trade: side, price, size |
| `activeAssetCtx` | `{ type: 'activeAssetCtx', coin }` | mark price, funding rate, open interest |
| `candle` | `{ type: 'candle', coin, interval }` | live OHLCV bar for the selected interval |
| `allMids` | `{ type: 'allMids' }` | market-wide mid prices (sent once, previews your `--coins`) |

One subscription is sent per coin per per-coin channel, and once globally for `allMids`. A single `trades` event can contain several trades; `--limit` counts events, not trades.

## Output modes

Pretty (default):

```
[22:05:04.455] BBO  BTC    bid=46434.0 (2.96753)  ask=46435.0 (17.24082)  spread=0.22 bps
```

NDJSON (`--json`), one line per event:

```json
{"ts":1766268304455,"channel":"bbo","data":{"coin":"BTC","time":1766268304401,"bbo":[{"px":"46434.0","sz":"2.96753","n":4},{"px":"46435.0","sz":"17.24082","n":9}]}}
```

`ts` is the local receive time in milliseconds; `data` is the payload exactly as typed by `@siebly/hyperliquid-api`.

## jq recipes

```bash
# Mid price for BTC and ETH
hl-stream --coins BTC,ETH --channels bbo --json \
  | jq -r 'select(.channel=="bbo") | "\(.data.coin) \(((.data.bbo[0].px|tonumber)+(.data.bbo[1].px|tonumber))/2)"'

# Funding and open interest snapshot, then exit
hl-stream --coins BTC,ETH,SOL,HYPE --channels activeAssetCtx --json --limit 4 \
  | jq -c '{coin: .data.coin, funding: .data.ctx.funding, oi: .data.ctx.openInterest}'

# Capture 30 seconds of 1m BTC candles to NDJSON
hl-stream --coins BTC --channels candle --interval 1m --duration 30 --json > btc-candles.ndjson

# Only large trades (size above 1)
hl-stream --coins BTC --channels trades --json \
  | jq -c '.data[] | select((.sz|tonumber) > 1) | {side, px, sz}'
```

## Programmatic usage

```bash
npm install hyperliquid-ws-stream
```

Async iterator (`for await ... of`) with `AbortSignal`:

```ts
import { streamHyperliquidEvents } from 'hyperliquid-ws-stream';

const controller = new AbortController();
setTimeout(() => controller.abort(), 10_000);

for await (const event of streamHyperliquidEvents({
  coins: ['BTC', 'ETH'],
  channels: ['bbo', 'candle'],
  interval: '1m',
  signal: controller.signal,
})) {
  if (event.channel === 'bbo') {
    console.log(event.data.coin, event.data.bbo[0]?.px, event.data.bbo[1]?.px);
  }
}
```

Callback style:

```ts
import { startHyperliquidStream } from 'hyperliquid-ws-stream';

const stream = await startHyperliquidStream({
  coins: ['BTC', 'ETH'],
  channels: ['bbo', 'l2Book', 'allMids'],
  onEvent: (event) => {
    if (event.channel === 'bbo') {
      console.log(event.data.coin, event.data.bbo[0]?.px, event.data.bbo[1]?.px);
    }
  },
  onError: (err) => console.error(err),
});

setTimeout(() => stream.close(), 10_000);
```

Exports:

- `streamHyperliquidEvents(options)`: returns an `AsyncGenerator<WebsocketMessageEvent>` with `AbortSignal` support and automatic cleanup on `break` or abort.
- `startHyperliquidStream(options)`: connects, subscribes, and returns `{ client, close }`. `client` is the underlying `WebsocketClient` if you need to add more subscriptions.
- `buildSubscriptions(coins, channels, options?)`: returns deduplicated, typed `WebsocketSubscription[]` without connecting.
- `VALID_CHANNELS`, `VALID_CANDLE_INTERVALS`, `isStreamChannel`, `isCandleInterval`.
- Types `StreamChannel`, `StreamOptions`, `BuildSubscriptionsOptions`, `CandleInterval`, `WebsocketMessageEvent`, and `WebsocketSubscription`.

Importing the package never starts the CLI.

## Tests and live smoke check

```bash
npm run typecheck
npm run build
npm test
npm run smoke
```

`npm test` runs the offline `node:test` unit suite (subscription building, CLI parsing, formatting, type guards, and `AbortSignal` handling). `npm run smoke` connects to Hyperliquid mainnet with no keys and checks live NDJSON and pretty streams across `bbo`, `l2Book`, `activeAssetCtx`, and `allMids`.

## Security

- Public market data needs zero API keys, and this tool never asks for or reads a private key.
- If you extend it with authenticated requests or order placement, use a dedicated Hyperliquid API wallet (agent wallet) rather than your main wallet key, keep keys out of source control, and grant only the minimum permissions needed for the capabilities you require.
- When the same bot also uses centralised exchange API keys, enforce strict IP whitelists on those keys and give them only the minimum permissions needed.

See [SECURITY.md](./SECURITY.md) for reporting issues.

## Troubleshooting

| Symptom | Fix |
| --- | --- |
| `Unknown channel(s)` | Channel names are case-sensitive: `bbo`, `l2Book`, `trades`, `activeAssetCtx`, `candle`, `allMids` |
| `Unknown candle interval` | Valid intervals are `1m`, `3m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `8h`, `12h`, `1d`, `3d`, `1w`, `1M` |
| No output for a coin | Check the symbol is listed on Hyperliquid (perps use names like `BTC`, `HYPE`). Unknown coins receive no events |
| Quiet `trades` stream | Trades only arrive when fills happen; add `bbo` to confirm the connection is live |
| Connection errors behind a proxy or firewall | Outbound secure WebSocket traffic must be allowed. The SDK reconnects automatically once the network recovers |
| `ERR_REQUIRE_ESM` | The package is ESM only. Use `import`, or `await import('hyperliquid-ws-stream')` from CommonJS |
| Node version errors | Node.js 20 or newer is required |

Need SDK-level logs? Pass `verbose: true` to `startHyperliquidStream` or `streamHyperliquidEvents`.

## Related tools

- [hyperliquid-api-mcp](https://github.com/harbourlark/hyperliquid-api-mcp): MCP server giving AI agents Hyperliquid market data and trading tools
- [hyperliquid-live-chart](https://github.com/harbourlark/hyperliquid-live-chart): live candlestick chart fed by Hyperliquid WebSockets
- [tradingview-hyperliquid-webhook](https://github.com/harbourlark/tradingview-hyperliquid-webhook): route TradingView alerts to Hyperliquid orders
- Video walkthrough: [Hyperliquid API in TypeScript: SDK Tutorial (REST & WebSocket)](https://youtu.be/2FKS7G1r1Js)

## Siebly SDK ecosystem

This project is built on Siebly's open-source exchange SDKs: typed REST and WebSocket clients for Node.js and TypeScript, maintained by a global, remote team. Browse them at [siebly.io](https://siebly.io) and [siebly.com](https://siebly.com), with full docs at [docs.siebly.com](https://docs.siebly.com/) and the Hyperliquid guide at [Hyperliquid TypeScript SDK docs](https://docs.siebly.com/hyperliquid/).

| # | Package | Exchange | Repository |
| --- | --- | --- | --- |
| 1 | `@siebly/hyperliquid-api` | Hyperliquid | [sieblyio/hyperliquid-api](https://github.com/sieblyio/hyperliquid-api) |
| 2 | `binance` | Binance | [sieblyio/binance](https://github.com/sieblyio/binance) |
| 3 | `bybit-api` | Bybit | [sieblyio/bybit-api](https://github.com/sieblyio/bybit-api) |
| 4 | `okx-api` | OKX | [sieblyio/okx-api](https://github.com/sieblyio/okx-api) |
| 5 | `bitget-api` | Bitget | [sieblyio/bitget-api](https://github.com/sieblyio/bitget-api) |
| 6 | `kucoin-api` | KuCoin | [sieblyio/kucoin-api](https://github.com/sieblyio/kucoin-api) |
| 7 | `gateio-api` | Gate | [sieblyio/gateio-api](https://github.com/sieblyio/gateio-api) |
| 8 | `coinbase-api` | Coinbase | [sieblyio/coinbase-api](https://github.com/sieblyio/coinbase-api) |
| 9 | `@siebly/kraken-api` | Kraken | [sieblyio/kraken-api](https://github.com/sieblyio/kraken-api) |
| 10 | `@siebly/htx-api` | HTX | [sieblyio/htx-api](https://github.com/sieblyio/htx-api) |

## Contributing

See [CONTRIBUTING.md](./CONTRIBUTING.md) and [CHANGELOG.md](./CHANGELOG.md).

## Licence

MIT
