# hyperliquid-ws-stream

[![CI](https://github.com/harbourlark/hyperliquid-ws-stream/actions/workflows/ci.yml/badge.svg)](https://github.com/harbourlark/hyperliquid-ws-stream/actions/workflows/ci.yml)
[![npm](https://img.shields.io/npm/v/hyperliquid-ws-stream.svg)](https://www.npmjs.com/package/hyperliquid-ws-stream)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.8-3178C6?logo=typescript&logoColor=white)](https://www.typescriptlang.org/)
[![Node.js](https://img.shields.io/badge/Node.js-%3E%3D20-339933?logo=node.js&logoColor=white)](https://nodejs.org/)
[![Licence: MIT](https://img.shields.io/badge/Licence-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

Stream live Hyperliquid WebSocket market data from your terminal or your own TypeScript code: BBO spreads, fast L2 order books, trades, and active asset contexts (mark price, funding, open interest). Output is either readable terminal lines or NDJSON for `jq`, log shippers, and scripts.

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
buildSubscriptions(coins x channels)  ->  bbo | l2Book | trades | activeAssetCtx
        |
        v
startHyperliquidStream({ onEvent })
   |                         |
   v                         v
hl-stream CLI            your own code (library import)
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
hl-stream --coins HYPE --channels l2Book,activeAssetCtx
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

| Flag | Default | Description |
| --- | --- | --- |
| `--coins <list>` | `BTC,ETH,SOL` | Comma-separated coin symbols (upper-cased automatically) |
| `--channels <list>` | `bbo,trades` | Any of `bbo`, `l2Book`, `trades`, `activeAssetCtx`. Unknown names exit with code 2 |
| `--json` | off | Emit one JSON object per event (NDJSON) |
| `--testnet` | off | Connect to Hyperliquid testnet instead of mainnet |
| `--no-fast` | off | Disable `fast: true` on `l2Book` subscriptions |
| `--limit <n>` | `0` (unlimited) | Exit with code 0 after `n` WebSocket events |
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

One subscription is sent per coin per channel. A single `trades` event can contain several trades; `--limit` counts events, not trades.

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

# Only large trades (size above 1)
hl-stream --coins BTC --channels trades --json \
  | jq -c '.data[] | select((.sz|tonumber) > 1) | {side, px, sz}'

# Record a session to disk
hl-stream --coins BTC --channels l2Book,trades --json > btc-session.ndjson
```

## Programmatic usage

```bash
npm install hyperliquid-ws-stream
```

```ts
import { startHyperliquidStream } from 'hyperliquid-ws-stream';

const stream = await startHyperliquidStream({
  coins: ['BTC', 'ETH'],
  channels: ['bbo', 'l2Book'],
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

- `startHyperliquidStream(options)`: connects, subscribes, and returns `{ client, close }`. `client` is the underlying `WebsocketClient` if you need to add more subscriptions.
- `buildSubscriptions(coins, channels, fastL2?)`: returns typed `WebsocketSubscription[]` without connecting.
- Types `StreamChannel` and `StreamOptions`. Options: `coins`, `channels`, `testnet`, `fastL2`, `verbose` (SDK logging), `onEvent`, `onError`.

Importing the package never starts the CLI.

## Live smoke test

```bash
npm run build
npm run smoke
```

Connects to Hyperliquid mainnet with no keys, checks `--version`, `--help`, invalid input handling, NDJSON events on `bbo`, `l2Book`, and `activeAssetCtx`, and pretty output, then exits 0 on pass (usually within 10 seconds).

## Security

- Public market data needs zero API keys, and this tool never asks for or reads a private key.
- If you extend it with authenticated requests or order placement, use a dedicated Hyperliquid API wallet (agent wallet) rather than your main wallet key, keep keys out of source control, and grant only the minimum permissions needed for the capabilities you require.
- When the same bot also uses centralised exchange API keys, enforce strict IP whitelists on those keys and give them only the minimum permissions needed.

See [SECURITY.md](./SECURITY.md) for reporting issues.

## Troubleshooting

| Symptom | Fix |
| --- | --- |
| `Unknown channel(s)` | Channel names are case-sensitive: `bbo`, `l2Book`, `trades`, `activeAssetCtx` |
| No output for a coin | Check the symbol is listed on Hyperliquid (perps use names like `BTC`, `HYPE`). Unknown coins receive no events |
| Quiet `trades` stream | Trades only arrive when fills happen; add `bbo` to confirm the connection is live |
| Connection errors behind a proxy or firewall | Outbound secure WebSocket traffic must be allowed. The SDK reconnects automatically once the network recovers |
| `ERR_REQUIRE_ESM` | The package is ESM only. Use `import`, or `await import('hyperliquid-ws-stream')` from CommonJS |
| Node version errors | Node.js 20 or newer is required |

Need SDK-level logs? Pass `verbose: true` to `startHyperliquidStream`.

## Related tools

- [hyperliquid-api-mcp](https://github.com/harbourlark/hyperliquid-api-mcp): MCP server giving AI agents Hyperliquid market data and trading tools
- [hyperliquid-live-chart](https://github.com/harbourlark/hyperliquid-live-chart): live candlestick chart fed by Hyperliquid WebSockets
- [tradingview-hyperliquid-webhook](https://github.com/harbourlark/tradingview-hyperliquid-webhook): route TradingView alerts to Hyperliquid orders

## Siebly SDK ecosystem

This project is built on Siebly's open-source exchange SDKs: typed REST and WebSocket clients for Node.js and TypeScript, maintained by a global, remote team. Browse them at [siebly.io](https://siebly.io) and [siebly.com](https://siebly.com), with full docs at [docs.siebly.com](https://docs.siebly.com/) and the Hyperliquid guide at [docs.siebly.com/hyperliquid](https://docs.siebly.com/hyperliquid/).

| # | Package | Exchange | Repository |
| --- | --- | --- | --- |
| 1 | `@siebly/hyperliquid-api` | Hyperliquid | [sieblyio/hyperliquid-api](https://github.com/sieblyio/hyperliquid-api) |
| 2 | `binance` | Binance | [tiagosiebler/binance](https://github.com/tiagosiebler/binance) |
| 3 | `bybit-api` | Bybit | [tiagosiebler/bybit-api](https://github.com/tiagosiebler/bybit-api) |
| 4 | `okx-api` | OKX | [tiagosiebler/okx-api](https://github.com/tiagosiebler/okx-api) |
| 5 | `bitget-api` | Bitget | [tiagosiebler/bitget-api](https://github.com/tiagosiebler/bitget-api) |
| 6 | `kucoin-api` | KuCoin | [tiagosiebler/kucoin-api](https://github.com/tiagosiebler/kucoin-api) |
| 7 | `gateio-api` | Gate | [tiagosiebler/gateio-api](https://github.com/tiagosiebler/gateio-api) |
| 8 | `coinbase-api` | Coinbase | [tiagosiebler/coinbase-api](https://github.com/tiagosiebler/coinbase-api) |
| 9 | `@siebly/kraken-api` | Kraken | [sieblyio/kraken-api](https://github.com/sieblyio/kraken-api) |
| 10 | `@siebly/htx-api` | HTX | [sieblyio/htx-api](https://github.com/sieblyio/htx-api) |

## Contributing

See [CONTRIBUTING.md](./CONTRIBUTING.md) and [CHANGELOG.md](./CHANGELOG.md).

## Licence

MIT
