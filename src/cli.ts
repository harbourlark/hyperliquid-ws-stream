#!/usr/bin/env node
import { readFileSync, realpathSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import type { WebsocketMessageEvent } from '@siebly/hyperliquid-api';
import {
  startHyperliquidStream,
  type StreamChannel,
} from './index.js';

const VALID_CHANNELS = new Set<StreamChannel>([
  'bbo',
  'l2Book',
  'trades',
  'activeAssetCtx',
]);

function readVersion(): string {
  const pkgUrl = new URL('../package.json', import.meta.url);
  const pkg: { version?: string } = JSON.parse(readFileSync(pkgUrl, 'utf8'));
  return pkg.version ?? '0.0.0';
}

function isStreamChannel(value: string): value is StreamChannel {
  return VALID_CHANNELS.has(value as StreamChannel);
}

function fail(message: string): never {
  console.error(`[hl-stream] ${message}\nRun hl-stream --help for usage.`);
  process.exit(2);
}

export function parseArgs(argv: string[]) {
  let coins = ['BTC', 'ETH', 'SOL'];
  let channels: StreamChannel[] = ['bbo', 'trades'];
  let json = false;
  let testnet = false;
  let fastL2 = true;
  let limit = 0;

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--coins' && argv[i + 1]) {
      coins = argv[++i]
        .split(',')
        .map((c) => c.trim().toUpperCase())
        .filter(Boolean);
    } else if (arg === '--channels' && argv[i + 1]) {
      const requested = argv[++i]
        .split(',')
        .map((c) => c.trim())
        .filter(Boolean);
      const invalid = requested.filter((c) => !isStreamChannel(c));
      if (invalid.length > 0) {
        fail(
          `Unknown channel(s): ${invalid.join(', ')}. Valid: ${[...VALID_CHANNELS].join(', ')}`,
        );
      }
      const parsed = requested.filter(isStreamChannel);
      if (parsed.length > 0) channels = parsed;
    } else if (arg === '--json') {
      json = true;
    } else if (arg === '--testnet') {
      testnet = true;
    } else if (arg === '--no-fast') {
      fastL2 = false;
    } else if (arg === '--limit' && argv[i + 1]) {
      limit = Math.max(0, Number.parseInt(argv[++i], 10) || 0);
    } else if (arg === '--version' || arg === '-v') {
      console.log(readVersion());
      process.exit(0);
    } else if (arg === '--help' || arg === '-h') {
      console.log(`Usage: hl-stream [options]

Stream live Hyperliquid WebSocket market data with no API key required.

Options:
  --coins <list>      Comma-separated coin symbols (default: BTC,ETH,SOL)
  --channels <list>   bbo, l2Book, trades, activeAssetCtx (default: bbo,trades)
  --json              Emit one JSON object per event (NDJSON)
  --testnet           Connect to Hyperliquid testnet
  --no-fast           Disable fast: true on l2Book subscriptions
  --limit <n>         Exit cleanly after receiving n events
  -v, --version       Print the package version
  -h, --help          Show this help message
`);
      process.exit(0);
    } else {
      fail(`Unknown or incomplete option: ${arg}`);
    }
  }

  if (coins.length === 0) fail('No coins supplied to --coins');
  return { coins, channels, json, testnet, fastL2, limit };
}

function formatEvent(event: WebsocketMessageEvent): string {
  const ts = new Date().toISOString().slice(11, 23);

  if (event.channel === 'bbo') {
    const bid = event.data.bbo[0];
    const ask = event.data.bbo[1];
    const bidPx = bid ? Number(bid.px) : NaN;
    const askPx = ask ? Number(ask.px) : NaN;
    const spreadBps =
      Number.isFinite(bidPx) && Number.isFinite(askPx) && bidPx > 0
        ? (((askPx - bidPx) / bidPx) * 10_000).toFixed(2)
        : 'n/a';
    return `[${ts}] BBO  ${event.data.coin.padEnd(6)} bid=${bid?.px ?? '-'} (${bid?.sz ?? '-'})  ask=${ask?.px ?? '-'} (${ask?.sz ?? '-'})  spread=${spreadBps} bps`;
  }

  if (event.channel === 'l2Book') {
    const [bids, asks] = event.data.levels;
    const topBid = bids[0];
    const topAsk = asks[0];
    return `[${ts}] L2   ${event.data.coin.padEnd(6)} levels=${bids.length}/${asks.length}  topBid=${topBid?.px ?? '-'}  topAsk=${topAsk?.px ?? '-'}`;
  }

  if (event.channel === 'trades') {
    return event.data
      .map(
        (t) =>
          `[${ts}] TRD  ${t.coin.padEnd(6)} ${t.side === 'B' ? 'BUY ' : 'SELL'} px=${t.px}  sz=${t.sz}`,
      )
      .join('\n');
  }

  if (event.channel === 'activeAssetCtx') {
    const { coin, ctx } = event.data;
    return `[${ts}] CTX  ${coin.padEnd(6)} mark=${ctx.markPx}  funding=${ctx.funding}  oi=${ctx.openInterest}`;
  }

  return `[${ts}] ${event.channel}`;
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  let count = 0;

  const stream = await startHyperliquidStream({
    coins: args.coins,
    channels: args.channels,
    testnet: args.testnet,
    fastL2: args.fastL2,
    onEvent: (event) => {
      if (args.json) {
        process.stdout.write(
          JSON.stringify({
            ts: Date.now(),
            channel: event.channel,
            data: event.data,
          }) + '\n',
        );
      } else {
        console.log(formatEvent(event));
      }
      count += 1;
      if (args.limit > 0 && count >= args.limit) {
        stream.close();
        // Let stdout drain before exiting so piped NDJSON is never truncated
        process.stdout.write('', () => process.exit(0));
      }
    },
    onError: (err) => {
      console.error('[hl-stream] WebSocket error:', err);
    },
  });

  const shutdown = () => {
    stream.close();
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

function isMainModule(): boolean {
  if (!process.argv[1]) return false;
  try {
    return (
      realpathSync(process.argv[1]) ===
      realpathSync(fileURLToPath(import.meta.url))
    );
  } catch {
    return false;
  }
}

if (isMainModule()) {
  main().catch((err) => {
    console.error('[hl-stream] Fatal error:', err);
    process.exit(1);
  });
}
