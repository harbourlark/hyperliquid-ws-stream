#!/usr/bin/env node
import { readFileSync, realpathSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import type { CandleInterval, WebsocketMessageEvent } from '@siebly/hyperliquid-api';
import {
  isCandleInterval,
  isStreamChannel,
  startHyperliquidStream,
  VALID_CANDLE_INTERVALS,
  VALID_CHANNELS,
  type StreamChannel,
} from './index.js';

export class CliUsageError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'CliUsageError';
  }
}

export interface ParsedCliArgs {
  coins: string[];
  channels: StreamChannel[];
  interval: CandleInterval;
  json: boolean;
  testnet: boolean;
  fastL2: boolean;
  limit: number;
  durationMs: number;
  showHelp: boolean;
  showVersion: boolean;
}

function readVersion(): string {
  const pkgUrl = new URL('../package.json', import.meta.url);
  const pkg: { version?: string } = JSON.parse(readFileSync(pkgUrl, 'utf8'));
  return pkg.version ?? '0.0.0';
}

function fail(message: string): never {
  console.error(`[hl-stream] ${message}\nRun hl-stream --help for usage.`);
  process.exit(2);
}

function splitFlag(arg: string): { flag: string; inlineValue?: string } {
  const eq = arg.indexOf('=');
  if (eq === -1) return { flag: arg };
  return { flag: arg.slice(0, eq), inlineValue: arg.slice(eq + 1) };
}

export function parseCliArgs(argv: readonly string[]): ParsedCliArgs {
  let coins = ['BTC', 'ETH', 'SOL'];
  let channels: StreamChannel[] = ['bbo', 'trades'];
  let interval: CandleInterval = '1m';
  let json = false;
  let testnet = false;
  let fastL2 = true;
  let limit = 0;
  let durationMs = 0;
  let showHelp = false;
  let showVersion = false;

  for (let i = 0; i < argv.length; i++) {
    const raw = argv[i];
    const { flag, inlineValue } = splitFlag(raw);

    const takeValue = (name: string): string => {
      if (inlineValue !== undefined) {
        if (!inlineValue) throw new CliUsageError(`Missing value for ${name}`);
        return inlineValue;
      }
      const next = argv[i + 1];
      if (next === undefined || next.startsWith('-')) {
        throw new CliUsageError(`Missing value for ${name}`);
      }
      i += 1;
      return next;
    };

    if (flag === '--coins') {
      const value = takeValue('--coins');
      coins = Array.from(
        new Set(
          value
            .split(',')
            .map((c) => c.trim().toUpperCase())
            .filter(Boolean),
        ),
      );
      if (coins.length === 0) {
        throw new CliUsageError('No coins supplied to --coins');
      }
    } else if (flag === '--channels') {
      const value = takeValue('--channels');
      const requested = value
        .split(',')
        .map((c) => c.trim())
        .filter(Boolean);
      if (requested.length === 0) {
        throw new CliUsageError('No channels supplied to --channels');
      }
      const invalid = requested.filter((c) => !isStreamChannel(c));
      if (invalid.length > 0) {
        throw new CliUsageError(
          `Unknown channel(s): ${invalid.join(', ')}. Valid: ${VALID_CHANNELS.join(', ')}`,
        );
      }
      channels = Array.from(new Set(requested.filter(isStreamChannel)));
    } else if (flag === '--interval') {
      const value = takeValue('--interval').trim();
      if (!isCandleInterval(value)) {
        throw new CliUsageError(
          `Unknown candle interval: ${value}. Valid: ${VALID_CANDLE_INTERVALS.join(', ')}`,
        );
      }
      interval = value;
    } else if (flag === '--json') {
      json = true;
    } else if (flag === '--testnet') {
      testnet = true;
    } else if (flag === '--no-fast') {
      fastL2 = false;
    } else if (flag === '--limit') {
      const value = takeValue('--limit');
      const parsed = Number(value);
      if (!Number.isInteger(parsed) || parsed < 0) {
        throw new CliUsageError(`Invalid --limit value: ${value}. Must be a non-negative integer.`);
      }
      limit = parsed;
    } else if (flag === '--duration') {
      const value = takeValue('--duration');
      const parsed = Number(value);
      if (!Number.isFinite(parsed) || parsed <= 0) {
        throw new CliUsageError(`Invalid --duration value: ${value}. Must be a positive number of seconds.`);
      }
      durationMs = Math.round(parsed * 1000);
    } else if (flag === '--version' || flag === '-v') {
      showVersion = true;
    } else if (flag === '--help' || flag === '-h') {
      showHelp = true;
    } else {
      throw new CliUsageError(`Unknown or incomplete option: ${raw}`);
    }
  }

  return {
    coins,
    channels,
    interval,
    json,
    testnet,
    fastL2,
    limit,
    durationMs,
    showHelp,
    showVersion,
  };
}

export function formatHelpText(): string {
  return `Usage: hl-stream [options]

Stream live Hyperliquid WebSocket market data with no API key required.

Options:
  --coins <list>      Comma-separated coin symbols (default: BTC,ETH,SOL)
  --channels <list>   bbo, l2Book, trades, activeAssetCtx, candle, allMids (default: bbo,trades)
  --interval <iv>     Candle interval when using candle channel (default: 1m)
  --json              Emit one JSON object per event (NDJSON)
  --testnet           Connect to Hyperliquid testnet
  --no-fast           Disable fast: true on l2Book subscriptions
  --limit <n>         Exit cleanly after receiving n events
  --duration <sec>    Exit cleanly after <sec> seconds
  -v, --version       Print the package version
  -h, --help          Show this help message
`;
}

export function parseArgs(argv: string[]) {
  try {
    const parsed = parseCliArgs(argv);
    if (parsed.showVersion) {
      console.log(readVersion());
      process.exit(0);
    }
    if (parsed.showHelp) {
      console.log(formatHelpText());
      process.exit(0);
    }
    return parsed;
  } catch (err) {
    if (err instanceof CliUsageError) {
      fail(err.message);
    }
    throw err;
  }
}

export function formatEvent(
  event: WebsocketMessageEvent,
  coins: readonly string[] = [],
): string {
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

  if (event.channel === 'activeSpotAssetCtx') {
    const { coin, ctx } = event.data;
    return `[${ts}] CTX  ${coin.padEnd(6)} mark=${ctx.markPx}  mid=${ctx.midPx ?? '-'}  vol24h=${ctx.dayNtlVlm}`;
  }

  if (event.channel === 'candle') {
    const c = event.data;
    return `[${ts}] KLINE ${c.s.padEnd(6)} ${c.i.padEnd(3)} o=${c.o}  h=${c.h}  l=${c.l}  c=${c.c}  v=${c.v}`;
  }

  if (event.channel === 'allMids') {
    const mids = event.data.mids;
    const total = Object.keys(mids).length;
    const sampleKeys =
      coins.length > 0
        ? coins.filter((coin) => mids[coin] !== undefined)
        : Object.keys(mids).slice(0, 4);
    const preview = sampleKeys.map((coin) => `${coin}=${mids[coin]}`).join('  ');
    return `[${ts}] MIDS total=${total}${preview ? `  ${preview}` : ''}`;
  }

  return `[${ts}] ${event.channel}`;
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const controller = new AbortController();
  let count = 0;
  let durationTimer: NodeJS.Timeout | undefined;
  let exiting = false;

  const finish = () => {
    if (exiting) return;
    exiting = true;
    if (durationTimer) clearTimeout(durationTimer);
    controller.abort();
    // Let stdout drain before exiting so piped NDJSON is never truncated
    process.stdout.write('', () => process.exit(0));
  };

  if (args.durationMs > 0) {
    durationTimer = setTimeout(finish, args.durationMs);
  }

  const stream = await startHyperliquidStream({
    coins: args.coins,
    channels: args.channels,
    interval: args.interval,
    testnet: args.testnet,
    fastL2: args.fastL2,
    signal: controller.signal,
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
        console.log(formatEvent(event, stream.coins));
      }
      count += 1;
      if (args.limit > 0 && count >= args.limit) {
        finish();
      }
    },
    onError: (err) => {
      console.error('[hl-stream] WebSocket error:', err);
    },
  });

  process.on('SIGINT', finish);
  process.on('SIGTERM', finish);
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
