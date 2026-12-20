# hyperliquid-ws-stream

Zero-config TypeScript CLI and library for streaming live Hyperliquid WebSocket market data (BBO spreads, fast L2 order books, trades, and active asset funding contexts) as readable terminal output or NDJSON.

No API keys or wallet private keys are required for public market data feeds.

## Features

- Streams `bbo`, `l2Book` (with `fast: true` enabled by default), `trades`, and `activeAssetCtx` feeds over Hyperliquid WebSockets
- Outputs either human-readable live terminal lines with spread in basis points, or `--json` NDJSON for piping into `jq`, log collectors, or downstream scripts
- Supports both mainnet and `--testnet`
- Strict TypeScript types directly from `@siebly/hyperliquid-api` with automatic reconnection and heartbeat management

## Install from npm

Run it straight away with `npx`:

```bash
npx hyperliquid-ws-stream --help
```

Or install it globally to get the `hl-stream` command:

```bash
npm install -g hyperliquid-ws-stream
hl-stream --help
```

Use it as a library in your own project:

```bash
npm install hyperliquid-ws-stream
```

## Quick start

```bash
npm install
npm run build
node dist/cli.js --coins BTC,ETH,SOL --channels bbo,trades
```

### NDJSON output for scripting

```bash
node dist/cli.js --coins BTC,HYPE --channels bbo,l2Book,activeAssetCtx --json --limit 10
```

### CLI options

| Flag | Default | Description |
| --- | --- | --- |
| `--coins <list>` | `BTC,ETH,SOL` | Comma-separated coin symbols |
| `--channels <list>` | `bbo,trades` | Any of `bbo`, `l2Book`, `trades`, `activeAssetCtx` |
| `--json` | `false` | Emit one JSON object per event (NDJSON) |
| `--testnet` | `false` | Connect to Hyperliquid testnet |
| `--no-fast` | `false` | Disable `fast: true` on `l2Book` subscriptions |
| `--limit <n>` | `0` (unlimited) | Exit cleanly after receiving `n` events |

## Library usage

```ts
import { startHyperliquidStream } from 'hyperliquid-ws-stream';

const stream = await startHyperliquidStream({
  coins: ['BTC', 'ETH'],
  channels: ['bbo', 'l2Book'],
  onEvent: (event) => {
    if (event.channel === 'bbo') {
      console.log(event.data.coin, event.data.bbo);
    }
  },
});

setTimeout(() => stream.close(), 10_000);
```

## Security note

This tool reads public market data only and never touches private keys. If you extend it to authenticate private requests or place orders, use a dedicated Hyperliquid API wallet with minimum required permissions and restrict access tightly.

## Underlying SDK

Built with [`@siebly/hyperliquid-api`](https://github.com/sieblyio/hyperliquid-api) ([docs](https://docs.siebly.com/hyperliquid/) | [siebly.com](https://siebly.com)).

## Licence

MIT
