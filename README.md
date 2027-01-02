# hyperliquid-ws-stream

[![CI](https://github.com/harbourlark/hyperliquid-ws-stream/actions/workflows/ci.yml/badge.svg)](https://github.com/harbourlark/hyperliquid-ws-stream/actions/workflows/ci.yml)
[![npm](https://img.shields.io/npm/v/hyperliquid-ws-stream.svg)](https://www.npmjs.com/package/hyperliquid-ws-stream)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.8-3178C6?logo=typescript&logoColor=white)](https://www.typescriptlang.org/)
[![Node.js](https://img.shields.io/badge/Node.js-%3E%3D20-339933?logo=node.js&logoColor=white)](https://nodejs.org/)
[![Licence: MIT](https://img.shields.io/badge/Licence-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

Stream live Hyperliquid WebSocket market data from your terminal or your own TypeScript code: BBO spreads, fast L2 order books, trades, OHLCV candles, market-wide `allMids`, and active asset contexts (mark price, funding, open interest). Output is readable terminal lines, NDJSON for `jq` and log shippers, or an `AsyncIterable` stream in Node.js. You can also [download historical Hyperliquid candles](#download-historical-hyperliquid-candles-and-continue-with-live-data) and continue from those candles with live updates.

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
| `--coins <list>` | `BTC,ETH,SOL` | Comma-separated coin symbols, deduplicated automatically. Plain lower-case input is upper-cased (`btc` becomes `BTC`); names are then resolved to canonical Hyperliquid names (see [Coin names](#coin-names)) |
| `--channels <list>` | `bbo,trades` | Any of `bbo`, `l2Book`, `trades`, `activeAssetCtx`, `candle`, `allMids`, or the [account channels](#stream-hyperliquid-account-fills-orders-and-positions). Unknown names exit with code 2 |
| `--user <address>` | none | Public address of a Hyperliquid account, sub-account or vault. Without `--channels`, streams `userFills`, `orderUpdates`, `openOrders`, `clearinghouseState` and `spotState` |
| `--dex <name>` | main perp DEX | HIP-3 builder DEX for `openOrders` and `clearinghouseState`, for example `xyz` |
| `--interval <iv>` | `1m` | Candle interval for `candle` (`1m`, `3m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `8h`, `12h`, `1d`, `3d`, `1w`, `1M`) |
| `--backfill <n>` | off | Load 1 to 5000 recent exchange candles per market, then stream live candles and recover data after reconnections. See [historical and live candles](#download-historical-hyperliquid-candles-and-continue-with-live-data) |
| `--history-only` | off | Exit after downloading historical candles; requires `--backfill` |
| `--closed-candles` | off | Emit each completed candle once; requires `--backfill` |
| `--csv <file>` | off | Save the latest value of each emitted candle to a new CSV file on exit; requires `--backfill` |
| `--json` | off | Emit one JSON object per event (NDJSON) |
| `--testnet` | off | Connect to Hyperliquid testnet instead of mainnet |
| `--no-fast` | off | Disable `fast: true` on `l2Book` subscriptions |
| `--record <file>` | off | Record emitted events to a new NDJSON file. Use a `.gz` suffix for gzip compression |
| `--rotate-mb <n>` | off | Rotate the recording into numbered files when it would exceed this size in MiB |
| `--replay <files>` | off | Replay one or more comma-separated recordings offline |
| `--speed <n>` | `0` | Replay speed: `0` immediate, `1` original timing, `2` twice as fast |
| `--skip-invalid` | off | Warn about and skip malformed lines during replay |
| `--min-trade-notional <n>` | off | Keep public trades whose price multiplied by size is at least this value |
| `--trade-side <side>` | both | Keep public trades where the taker was `buy` or `sell` |
| `--dedupe-trades` | off | Drop repeated public trades, remembering the latest 20,000 trades |
| `--book-summary` | off | Summarise `l2Book` snapshots as spread, depth bands, imbalance and estimated fills. See [order book summaries](#stream-hyperliquid-order-book-depth-and-estimated-fills) |
| `--depth-bps <list>` | `1,2,5,10` | Depth bands in basis points from the mid price; requires `--book-summary` |
| `--quote-amounts <list>` | `1000,10000` | Quote amounts for buy and sell fill estimates; requires `--book-summary` |
| `--indicators <list>` | off | Calculate technical indicators from Hyperliquid candles: `sma`, `ema`, `rsi`, `macd`, `bollinger`, `atr`, `vwap` or `all`. See [technical indicators](#stream-hyperliquid-technical-indicators) |
| `--indicator-period <n>` | `20` | Period from 2 to 1000 for SMA, EMA, Bollinger Bands and rolling VWAP; requires `--indicators` |
| `--limit <n>` | `0` (unlimited) | Exit with code 0 after `n` WebSocket events |
| `--duration <sec>` | `0` (unlimited) | Exit with code 0 after `sec` seconds (flushes stdout cleanly) |
| `-v, --version` | | Print the package version |
| `-h, --help` | | Show usage |

Unknown or incomplete options exit with code 2. `Ctrl+C` (SIGINT) and SIGTERM close the socket and exit cleanly.

## Coin names

Hyperliquid coin names are case-sensitive on the wire. Before subscribing, the CLI and both library entry points resolve each requested name through the SDK's `nameToCoin()`, so common aliases work:

| You pass | Subscribed as | Market |
| --- | --- | --- |
| `BTC`, `btc` | `BTC` | native perp |
| `kPEPE`, `KPEPE`, `kpepe` | `kPEPE` | native perp with a lower-case `k` prefix (also `kSHIB`, `kBONK`, `kFLOKI`, `kLUNC`, `kNEIRO`, `kDOGS`) |
| `HYPE/USDC` | `@107` | spot pair, by base/quote name |
| `@107` | `@107` | spot pair, by spot index |
| `PURR/USDC` | `PURR/USDC` | spot pair whose canonical name is the pair |
| `xyz:TSLA`, `XYZ:TSLA` | `xyz:TSLA` | HIP-3 perp, `dex:coin` with a lower-case dex prefix |

Names that cannot be resolved are still sent as given, and a warning is printed to stderr, for example `[hl-stream] Unknown Hyperliquid coin(s): NOPE`. If the metadata lookup itself fails (for example no network), the requested names are used unchanged.

Spot markets subscribed with `activeAssetCtx` publish their updates on the `activeSpotAssetCtx` channel. Pretty output prints them as `CTX` lines with mark price, mid price, and 24 hour notional volume. The default `allMids` feed includes native perps and spot markets, but not HIP-3 markets.

## Channels

| Channel | Subscription sent | Pretty output |
| --- | --- | --- |
| `bbo` | `{ type: 'bbo', coin }` | best bid and ask with sizes, spread in basis points |
| `l2Book` | `{ type: 'l2Book', coin, fast }` | bid/ask level counts, top bid, top ask. `fast: true` (default) returns 5 levels per side; `--no-fast` returns up to 20 |
| `trades` | `{ type: 'trades', coin }` | one line per trade: side, price, size |
| `activeAssetCtx` | `{ type: 'activeAssetCtx', coin }` | perps: mark price, funding rate, open interest. Spot: arrives as `activeSpotAssetCtx`, printed with mark price, mid price, 24 hour notional volume |
| `candle` | `{ type: 'candle', coin, interval }` | live OHLCV bar for the selected interval |
| `allMids` | `{ type: 'allMids' }` | market-wide mid prices (sent once, previews your `--coins`) |

One subscription is sent per coin per per-coin channel, and once globally for `allMids`. A single `trades` event can contain several trades; `--limit` counts events, not trades.

## Stream Hyperliquid account fills, orders and positions

Watch live Hyperliquid account activity using only a public address. Hyperliquid account data is public, so no private key or API wallet is needed. See [Quick start](#quick-start) to build from source.

```bash
# Default account view: fills, order updates, open orders, perp positions and spot balances
node dist/cli.js --user YOUR_PUBLIC_ADDRESS

# Stream positions across the main perp DEX and every HIP-3 builder DEX
node dist/cli.js --user YOUR_PUBLIC_ADDRESS --channels allDexsClearinghouseState

# Open orders and positions on one HIP-3 builder DEX
node dist/cli.js --user YOUR_PUBLIC_ADDRESS --channels openOrders,clearinghouseState --dex xyz

# Record fills alongside BTC best bid and ask as NDJSON
node dist/cli.js --user YOUR_PUBLIC_ADDRESS --channels userFills,bbo --coins BTC --json > account.ndjson

# Only new fills, excluding the initial snapshot
node dist/cli.js --user YOUR_PUBLIC_ADDRESS --channels userFills --json \
  | jq -c 'select(.channel == "userFills" and .data.isSnapshot != true) | .data.fills[]'
```

| Channel | Subscription sent | Pretty output |
| --- | --- | --- |
| `userFills` | `{ type: 'userFills', user }` | initial snapshot count, then one line per fill with side, price, size, direction and order ID |
| `orderUpdates` | `{ type: 'orderUpdates', user }` | order status (for example `open`, `filled`, `canceled`), side, limit price, size and order ID |
| `openOrders` | `{ type: 'openOrders', user, dex? }` | open order count and up to the first 10 orders |
| `clearinghouseState` | `{ type: 'clearinghouseState', user, dex? }` | account value, margin used and open perp positions |
| `allDexsClearinghouseState` | `{ type: 'allDexsClearinghouseState', user }` | the main perp DEX and each HIP-3 DEX that has positions or a non-zero account value |
| `spotState` | `{ type: 'spotState', user }` | spot token balances and amounts on hold |
| `userFundings` | `{ type: 'userFundings', user }` | initial snapshot count, then each funding payment |

Each account channel sends one subscription, regardless of the number of coins. Account channels always return the whole account; `--coins` filters only market channels, so filter account NDJSON with `jq` if needed. `--dex` affects only `openOrders` and `clearinghouseState`. Use the main account, sub-account or vault address, not an API wallet address.

NDJSON output always contains the complete payload, including the initial snapshots of `userFills` and `userFundings`. Terminal output summarises those snapshots to keep it readable.

In TypeScript:

```ts
import { streamHyperliquidEvents } from 'hyperliquid-ws-stream';

const user = process.env.HYPERLIQUID_ACCOUNT_ADDRESS;
if (!user) throw new Error('Set HYPERLIQUID_ACCOUNT_ADDRESS to a public account address');

const controller = new AbortController();
setTimeout(() => controller.abort(), 30_000);

for await (const event of streamHyperliquidEvents({
  coins: [],
  user,
  channels: ['userFills', 'orderUpdates', 'clearinghouseState'],
  signal: controller.signal,
})) {
  if (event.channel === 'userFills' && !event.data.isSnapshot) {
    for (const fill of event.data.fills) {
      console.log(fill.coin, fill.side, fill.px, fill.sz);
    }
  }
  if (event.channel === 'clearinghouseState') {
    console.log(event.data.clearinghouseState.assetPositions);
  }
}
```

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

## Serve Hyperliquid streams to browsers with Server-Sent Events

Use `--serve` to share one Hyperliquid connection with several browsers or local applications:

```sh
node dist/cli.js --coins BTC,ETH,HYPE/USDC --channels bbo,trades,l2Book --serve 8787
```

Open http://127.0.0.1:8787/ to see a live table of the latest events.

| Endpoint | Description |
| --- | --- |
| `/events` | Server-Sent Events. Each message contains `id`, `ts`, `channel` and `data` |
| `/snapshot` | Latest event for each channel and market as JSON |
| `/health` | Number of published events and connected clients |

```sh
curl -N 'http://127.0.0.1:8787/events?channels=trades&coins=BTC'
curl 'http://127.0.0.1:8787/snapshot?channels=bbo'
```

Filters accept the canonical coin names used by Hyperliquid, such as `@107` for a Spot pair. Browsers reconnect automatically and receive missed events from the latest 500. If those events are no longer available, the server sends a `reset` event, after which you can request `/snapshot`. The server disconnects clients that fall too far behind.

The server listens only on `127.0.0.1`. To allow a separate web application to read it, add `--allow-origin http://localhost:5173`. This option can be repeated. With `--replay`, the server remains available after the replay finishes until you stop it with Ctrl+C or `--duration`.

```ts
import { createStreamRelay, startHyperliquidStream } from 'hyperliquid-ws-stream';

const relay = await createStreamRelay({ port: 8787 });
const stream = await startHyperliquidStream({
  coins: ['BTC'],
  channels: ['trades'],
  onEvent: (event) => relay.publish(event),
});

process.once('SIGINT', () => {
  stream.close();
  relay.close();
});
```

## Record, filter and replay streams

Record live Hyperliquid, Spot or HIP-3 market data and replay it offline:

```sh
hl-stream --coins BTC,ETH,xyz:TSLA --channels bbo,trades --record capture.ndjson --rotate-mb 50 --duration 60
hl-stream --replay capture.ndjson --json
hl-stream --replay capture.ndjson --channels trades --coins BTC --trade-side buy --min-trade-notional 10000 --speed 2

# Compressed recording
hl-stream --coins HYPE --channels l2Book --record hype.ndjson.gz --duration 60
hl-stream --replay hype.ndjson.gz --json
```

Recording creates a new file readable only by its owner and refuses to overwrite an existing file. Rotated files are numbered before the extension, for example `capture.1.ndjson`. Pass several rotated files to `--replay`, separated by commas, to play them in sequence. A single event larger than the rotation size is kept intact in its own file.

Replay also reads NDJSON previously saved from `--json` output. Filter by `--channels` or `--coins`; replaying all channels includes account events. Coin filtering changes public market events and leaves account events intact. Malformed lines stop replay with the file name and line number unless you add `--skip-invalid`.

Trade filters apply to both live output and recordings. They remove individual public trades and drop trade events when no trades remain. Other channels are unchanged.

In a library, use `createStreamRecorder()`, `readRecordedStream()` and `createTradeFilter()`:

```ts
import { readRecordedStream, createTradeFilter } from 'hyperliquid-ws-stream';

const filter = createTradeFilter({ minTradeNotional: 10_000, dedupeTrades: true });
for await (const event of readRecordedStream('capture.ndjson', { channels: ['trades'] })) {
  const filtered = filter.filter(event);
  if (filtered) console.log(filtered);
}
```

Account recordings can contain private information about trading activity. Keep them out of version control. No API key is needed for these public streams; if your application also uses API keys, give them the minimum permissions required and use strict IP whitelists.

Learn more in the [Hyperliquid WebSocket API guide](https://docs.siebly.com/hyperliquid/guides/websockets.html) and at [Siebly](https://siebly.io/).

## Aggregate Hyperliquid trades into candles and order flow

Convert live or recorded public trades into time windows with open, high, low, close, volume, volume-weighted average price (VWAP), taker buying and selling volume, and cumulative volume delta:

```sh
hl-stream --coins BTC,ETH,xyz:TSLA --aggregate-trades 10s --duration 60
hl-stream --coins HYPE --aggregate-trades 1m --json > hype-flow.ndjson
hl-stream --coins BTC --aggregate-trades 5s --serve 8787
hl-stream --replay capture.ndjson.gz --aggregate-trades 1m --json
```

Windows are aligned to UTC and can be between `1s` and `24h`. The command subscribes to public trades by default in this mode. Repeated trades are removed automatically, and existing trade filters apply before aggregation. Aggregated events use the `tradeFlow` channel in JSON output and the Server-Sent Events relay; browser clients can filter by `?channels=tradeFlow&coins=BTC`.

Live windows close shortly after their end time. When the duration ends, you stop the command, or a replay finishes, remaining windows are emitted with `partial: true`. If you use `--limit`, it counts emitted aggregated events and stops immediately at that number. A trade arriving after its window closed is emitted as a separate late bar with `late: true`. Windows without trades are omitted. The initial subscription snapshot and the first window may contain only part of that period.

If you combine `--aggregate-trades` with `--record`, the recording contains the original filtered trades, so you can replay it with a different window.

```ts
import { createTradeAggregator, readRecordedStream } from 'hyperliquid-ws-stream';

const flow = createTradeAggregator({ windowMs: 60_000 });
for await (const event of readRecordedStream('capture.ndjson', { channels: ['trades'] })) {
  for (const bar of flow.add(event)) console.log(bar);
}
for (const bar of flow.flush()) console.log(bar);
```

For other exchanges, see the SDKs at [Siebly](https://siebly.com/).

## Stream Hyperliquid order book depth and estimated fills

Add `--book-summary` to calculate spreads, microprice, depth and order book imbalance for Hyperliquid perpetual, Spot and HIP-3 markets:

```sh
hl-stream --coins BTC,ETH,xyz:TSLA --book-summary --no-fast --duration 60
hl-stream --coins HYPE --book-summary --no-fast --depth-bps 1,2,5 --quote-amounts 1000,50000 --json
hl-stream --coins BTC --book-summary --no-fast --record btc-books.ndjson.gz --duration 60
hl-stream --replay btc-books.ndjson.gz --book-summary --depth-bps 2 --json
hl-stream --coins BTC --book-summary --serve 8787
```

Each `bookSummary` event contains the best bid and ask, mid price and spread. Microprice weights the best bid and ask by the opposite side's size. Depth bands are measured in basis points from the mid price and default to 1, 2, 5 and 10. Imbalance is bid notional minus ask notional, divided by the sum of both; positive values mean there is more visible bid notional in that band.

`bidCoverage` and `askCoverage` indicate whether the visible levels reach each band's boundary. The default fast stream contains five levels per side; add `--no-fast` for up to 20 levels. Calculations include only the levels returned by Hyperliquid.

Fill estimates default to quote amounts of 1,000 and 10,000. A buy spends the specified quote amount across ask levels. A sell sells the base quantity that would be worth that amount at the mid price. Slippage is measured against the mid price. If the visible book cannot fill the whole amount, `complete` is `false`. These estimates describe the current snapshot and do not place orders. If either side of the book is empty, the summary still reports the available side, while `mid` is `null` and `depth` and `fills` are empty.

With `--record`, the file stores the original `l2Book` events for later replay with different settings. `--serve` publishes summaries to the Server-Sent Events relay, where clients can filter by `?channels=bookSummary&coins=BTC`.

```ts
import { createBookSummariser, readRecordedStream } from 'hyperliquid-ws-stream';

const summary = createBookSummariser({ depthBps: [1, 5], quoteAmounts: [1000] });
for await (const event of readRecordedStream('btc-books.ndjson.gz', { channels: ['l2Book'] })) {
  const book = summary.summarise(event);
  if (book) console.log(book);
}
```

## Download historical Hyperliquid candles and continue with live data

Use `--backfill` to load recent OHLCV candles from the Hyperliquid REST API, then continue receiving updates over the WebSocket API. This works for perpetual markets, spot pairs and HIP-3 builder markets, without an API key. The mode selects the `candle` channel automatically. The commands below run from a [source build](#quick-start).

```bash
# Load 100 hourly candles per market and continue with live updates
node dist/cli.js --coins BTC,ETH,HYPE/USDC,xyz:TSLA --backfill 100 --interval 1h --duration 60 --csv candles.csv --json

# Download historical candles to CSV and exit
node dist/cli.js --coins BTC,ETH --backfill 500 --history-only --interval 1d --csv daily.csv > /dev/null

# Print only completed candles, once per candle interval
node dist/cli.js --coins BTC --backfill 20 --closed-candles --interval 1m --json
```

The stream subscribes before downloading history and buffers live updates received during the download, so the initial data includes those updates. When the WebSocket reconnects, it downloads recent candles again to recover missed intervals and update previous values. If that request fails, an error is printed to stderr and the request is retried five seconds later.

`--backfill` accepts 1 to 5000 candles per market. Hyperliquid retains approximately the latest 5000 candles for each interval, so a request returns fewer candles when less history is available. The current, unfinished candle is included unless you pass `--closed-candles`.

With `--closed-candles`, the CLI waits two seconds after an interval ends, fetches the final values over REST and prints the completed candle once. Updates within an open interval are not printed.

NDJSON output uses the separate `candleHistory` channel, leaving the existing `candle` output unchanged. Each object keeps the exchange fields `t`, `T`, `s`, `i`, `o`, `h`, `l`, `c`, `v` and `n`, and adds `coin`, `source` (`history`, `live` or `recovery`) and `closed`. Identify a candle by `coin`, `i` and `t`; later updates replace earlier values for the same candle. `--limit` counts both historical candles and subsequent updates in this mode. Combine it with `--serve` to publish these events to browsers.

`--csv` creates a new owner-only file and refuses to overwrite an existing one. On exit, including Ctrl+C, it writes one row per emitted candle with its latest value, using UTC timestamps. The CLI keeps these candles in memory until it exits.

Use the same feature in Node.js after building from source:

```js
import { fetchHyperliquidCandles, startHyperliquidCandles } from 'hyperliquid-ws-stream';

const history = await fetchHyperliquidCandles({
  coins: ['BTC'],
  interval: '1h',
  count: 24,
});
console.log(history.candles);

const stream = await startHyperliquidCandles({
  coins: ['BTC', 'ETH'],
  interval: '1m',
  count: 100,
  onCandle(candle) {
    console.log(candle.source, candle.coin, new Date(candle.t).toISOString(), candle.c);
  },
  onError(error) {
    console.error(error);
  },
});

process.once('SIGINT', () => stream.close());
```

`stream.getCandles()` returns the retained candles, optionally for one canonical coin name, and `stream.sync()` refreshes them from REST. Both functions accept `testnet`, `signal` and an optional `restClient`. See [examples/historical-live-candles.mjs](examples/historical-live-candles.mjs) for a runnable example and the [Hyperliquid API documentation](https://docs.siebly.com/hyperliquid/) for the underlying SDK clients.

## Stream Hyperliquid technical indicators

```bash
# Print current indicators for BTC and ETH, then stream live updates
node dist/cli.js --coins BTC,ETH --interval 15m --indicators all

# Emit RSI and MACD only when a candle closes
node dist/cli.js --coins HYPE --interval 1h --indicators rsi,macd --closed-candles --json

# Download daily indicators and save them as CSV
node dist/cli.js --coins BTC --interval 1d --backfill 300 --history-only --indicators ema,bollinger --indicator-period 50 --csv btc-indicators.csv > /dev/null

# Serve indicator updates to a browser
node dist/cli.js --coins BTC,ETH --indicators rsi,atr,vwap --serve 8787
```

The CLI downloads 200 recent candles per market by default; change this with `--backfill`. Live streams print the latest calculation for each market first and then send updates when candles change. Add `--history-only` to print every downloaded candle. NDJSON and Server-Sent Events use the `indicators` channel. A correction to an earlier candle recalculates and emits that candle and any later retained candles.

| Indicator | Calculation |
| --- | --- |
| `sma`, `ema` | Simple and exponential moving averages of closing prices. EMA starts with the simple average of the first period |
| `rsi` | Wilder's relative strength index over 14 changes. A flat series returns 50 |
| `macd` | Difference between 12-period and 26-period EMAs, with a 9-period EMA signal and histogram |
| `bollinger` | Simple moving average with upper and lower bands two population standard deviations away |
| `atr` | Wilder's average true range over 14 candles |
| `vwap` | Rolling VWAP using each candle's typical price, weighted by candle volume |

Values are `null` (or `n/a` in the terminal) until enough candles are available. The `crossings` array records whether the closing price crossed the SMA or EMA, or the MACD line crossed its signal, compared with the previous candle. Open candles can change those crossings before they close. Each calculation uses the retained candles, so removing the oldest candle can slightly change recursive indicators such as EMA and RSI.

```js
import { startHyperliquidIndicators } from 'hyperliquid-ws-stream';

const stream = await startHyperliquidIndicators({
  coins: ['BTC', 'ETH'],
  interval: '5m',
  count: 200,
  indicators: ['rsi', 'macd', 'bollinger'],
  onIndicator(update) {
    console.log(update.coin, update.close, update.indicators, update.crossings);
  },
  onError(error) {
    console.error(error);
  },
});

process.once('SIGINT', () => stream.close());
```

Library callers can set `rsiPeriod` and `atrPeriod`. Use `fetchHyperliquidIndicators` for a REST download, or `calculateHyperliquidIndicators` to calculate indicators from candles you already have. These public candle requests need no API key. See the [Hyperliquid technical indicators guide](https://docs.siebly.com/hyperliquid/guides/hyperliquid-technical-indicators-api.html) and the [Siebly SDKs](https://siebly.io/).

## Example output

Captured from the public Hyperliquid mainnet WebSocket on 27 December 2026, around 15:55 UK. No keys are needed for any of these commands.

Best bid and offer for BTC and ETH, pretty output:

```bash
hl-stream --coins BTC,ETH --channels bbo --duration 4
```

```
[15:55:53.665] BBO  BTC    bid=49908.0 (15.14416)  ask=49909.0 (2.17019)  spread=0.20 bps
[15:55:53.823] BBO  BTC    bid=49908.0 (15.14416)  ask=49909.0 (2.17619)  spread=0.20 bps
[15:55:53.823] BBO  ETH    bid=1597.9 (74.8499)  ask=1598.0 (173.2231)  spread=0.63 bps
```

Fast L2 book, 5m candles, and market-wide mids:

```
[15:56:10.725] L2   BTC    levels=5/5  topBid=49900.0  topAsk=49901.0
[15:56:27.503] KLINE BTC    5m  o=49903.0  h=49909.0  l=49900.0  c=49900.0  v=1.79672
[15:56:01.154] MIDS total=1548  BTC=49908.5  kPEPE=0.0038
```

Aliases resolved to canonical names (`HYPE/USDC` becomes `@107`), with spot contexts printed as `CTX` lines:

```bash
hl-stream --coins kPEPE,HYPE/USDC,xyz:TSLA --channels bbo,activeAssetCtx,allMids --duration 6
```

```
[15:55:02.694] CTX  kPEPE  mark=0.003801  funding=-0.0000733642  oi=3877118648.0
[15:55:02.727] CTX  @107   mark=69.534  mid=69.5345  vol24h=16410323.7909400053
[15:55:02.825] CTX  xyz:TSLA mark=392.72  funding=0.00000625  oi=141869.416
[15:55:03.493] BBO  kPEPE  bid=0.0038 (2162465.0)  ask=0.003801 (866190.0)  spread=2.63 bps
[15:55:03.493] BBO  @107   bid=69.534 (28.03)  ask=69.535 (78.47)  spread=0.14 bps
[15:55:04.561] BBO  xyz:TSLA bid=392.72 (4.787)  ask=392.74 (4.943)  spread=0.51 bps
```

NDJSON for one event per channel (long payloads shortened here with `...`):

```bash
hl-stream --coins BTC,ETH --channels bbo,l2Book,trades,activeAssetCtx,candle,allMids --json --limit 40
```

```json
{"ts":1798386898967,"channel":"bbo","data":{"coin":"BTC","time":1798386898498,"bbo":[{"px":"49900.0","sz":"20.77902","n":71},{"px":"49901.0","sz":"0.66274","n":8}]}}
{"ts":1798386898670,"channel":"l2Book","data":{"coin":"BTC","time":1798386897991,"levels":[[{"px":"49899.0","sz":"6.65933","n":23},{"px":"49898.0","sz":"8.99656","n":14},"..."],[{"px":"49901.0","sz":"0.0578","n":4},"..."]],"fast":true}}
{"ts":1798386898716,"channel":"trades","data":[{"coin":"BTC","side":"A","px":"49890.0","sz":"0.00021","time":1798386878686,"hash":"0xc4bdbd6a...","tid":552579101910467,"users":["0x9f369b5b...","0x7609ff49..."]}]}
{"ts":1798386898716,"channel":"activeAssetCtx","data":{"coin":"BTC","ctx":{"funding":"0.0000125","openInterest":"50721.3097","prevDayPx":"49366.0","dayNtlVlm":"1602661026.4328358173","premium":"-0.0001542746","oraclePx":"49911.0","markPx":"49891.0","midPx":"49900.0","impactPxs":["49899.0","49903.3"],"dayBaseVlm":"..."}}}
{"ts":1798386898968,"channel":"candle","data":{"t":1798386840000,"T":1798386899999,"s":"ETH","i":"1m","o":"1598.5","c":"1597.6","h":"1598.5","l":"1597.3","v":"109.4034","n":71}}
```

Trade side is `B` for a buy and `A` for a sell. The first `trades` message after subscribing can contain recent trades from shortly before the subscription.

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
- `startHyperliquidStream(options)`: connects, subscribes, and returns `{ client, close, coins }`. `client` is the underlying `WebsocketClient` if you need to add more subscriptions, and `coins` lists the canonical coin names that were subscribed.
- `buildSubscriptions(coins, channels, options?)`: returns deduplicated, typed `WebsocketSubscription[]` without connecting.
- `resolveCoinNames(client, coins)`: maps requested names to canonical Hyperliquid coin names and reports `unknownCoins`.
- `VALID_CHANNELS`, `USER_CHANNELS`, `VALID_CANDLE_INTERVALS`, `isStreamChannel`, `isUserStreamChannel`, `isCandleInterval`, `normaliseUserAddress`.
- Types `StreamChannel`, `StreamOptions`, `BuildSubscriptionsOptions`, `CandleInterval`, `WebsocketMessageEvent`, and `WebsocketSubscription`.

Importing the package never starts the CLI.

### Library options

| Option | Used by | Default | Description |
| --- | --- | --- | --- |
| `coins` | both | required | Coin names, resolved to canonical names before subscribing |
| `channels` | both | required | Any of `VALID_CHANNELS` |
| `user` | both | none | Public account address; required when `channels` includes an account channel |
| `dex` | both | main perp DEX | HIP-3 builder DEX for `openOrders` and `clearinghouseState` |
| `onCoinsResolved` | both | none | Callback receiving canonical coin names before the first event |
| `interval` | both | `1m` | Candle interval for the `candle` channel |
| `testnet` | both | `false` | Connect to the Hyperliquid testnet WebSocket |
| `fastL2` | both | `true` | Send `fast: true` on `l2Book` subscriptions (5 levels per side) |
| `verbose` | both | `false` | Use the SDK default logger, which prints connection, reconnect, and heartbeat messages |
| `signal` | both | none | `AbortSignal` that closes the stream when aborted |
| `onEvent` | `startHyperliquidStream` | required | Called with each typed `WebsocketMessageEvent` |
| `onError` | `startHyperliquidStream` | none | Called with WebSocket exceptions reported by the SDK |
| `maxBufferSize` | `streamHyperliquidEvents` | `1000` | Maximum queued events while the consumer is busy; older events are dropped first |

The CLI and library read no environment variables. The account example above reads one only to pass it to the library.

## Reconnects and heartbeats

Connection handling comes from the `@siebly/hyperliquid-api` `WebsocketClient`, using its defaults:

- **Heartbeats:** the client sends a `{"method":"ping"}` message every 10 seconds. If no `pong` arrives within 1 second, the socket is closed and reconnected.
- **Reconnects:** after a dropped connection, the client reconnects automatically with exponential backoff, starting at 500 ms and capped at 10 seconds.
- **Resubscribing:** subscriptions are cached and sent again automatically after a reconnect, so streams resume without extra code.
- **Gaps:** events that Hyperliquid published while the connection was down are not replayed. Consumers that need continuity should refresh state from the REST API after a reconnect.
- **Logs:** reconnect and heartbeat messages are hidden unless `verbose: true` is set. WebSocket exceptions are still printed to stderr.

## Tests and live smoke check

```bash
npm run typecheck
npm run build
npm test
npm run smoke
```

`npm test` runs the offline `node:test` unit suite (subscription building, CLI parsing, formatting, type guards, and `AbortSignal` handling). `npm run smoke` connects to Hyperliquid mainnet with no keys and checks live NDJSON and pretty streams across `bbo`, `l2Book`, `activeAssetCtx`, and `allMids`.

## Security

- Public market data and account streams need zero API keys. This tool never asks for or reads a private key. Pass only a public account address to `--user`, and protect saved account output if you prefer not to share that address.
- If you extend it with authenticated requests or order placement, test on testnet first (`--testnet` or `testnet: true`).
- Use a dedicated Hyperliquid API wallet (agent wallet) rather than your main wallet key, and keep keys in environment variables or a secrets manager, never in source control or NDJSON logs.
- Grant only the minimum permissions needed for the capabilities you require, and never grant withdrawal permission to a key or wallet used by a bot.
- When the same bot also uses centralised exchange API keys, enforce strict IP whitelists on those keys and give them only the minimum permissions needed.

See [SECURITY.md](./SECURITY.md) for reporting issues.

## Troubleshooting

| Symptom | Fix |
| --- | --- |
| `Unknown channel(s)` | Channel names are case-sensitive: `bbo`, `l2Book`, `trades`, `activeAssetCtx`, `candle`, `allMids`, and the account channels listed above |
| `Unknown candle interval` | Valid intervals are `1m`, `3m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `8h`, `12h`, `1d`, `3d`, `1w`, `1M` |
| No output for a coin | Check the symbol is listed on Hyperliquid (perps use names like `BTC`, `HYPE`). Unknown coins print `Unknown Hyperliquid coin(s)` on stderr and receive no events |
| `allMids` preview misses a HIP-3 coin | The default `allMids` feed covers native perps and spot only, so HIP-3 names such as `xyz:TSLA` are not in it. Use `bbo` or `activeAssetCtx` for HIP-3 coins |
| `WebSocket connection timed out` | The connection did not open within 10 seconds. Check outbound `wss://` access to Hyperliquid, then run the command again |
| Quiet `orderUpdates` stream | Order updates arrive only when an order is placed, filled or cancelled. Add `openOrders` to receive the current state immediately |
| Quiet `trades` stream | Trades only arrive when fills happen; add `bbo` to confirm the connection is live |
| Gaps after a network drop | The SDK reconnects and resubscribes, but missed events are not replayed |
| Slow consumer misses events with `streamHyperliquidEvents` | The queue holds `maxBufferSize` events (default 1000) and drops the oldest first. Increase `maxBufferSize` or process events faster |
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
