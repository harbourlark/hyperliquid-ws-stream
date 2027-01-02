#!/usr/bin/env node
import { closeSync, ftruncateSync, openSync, readFileSync, realpathSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import type { CandleInterval, WebsocketMessageEvent } from '@siebly/hyperliquid-api';
import { candlesToCsv, fetchHyperliquidCandles, startHyperliquidCandles, type CandleUpdate } from './candles.js';
import { createStreamRelay, type StreamRelay } from './server.js';
import {
  fetchHyperliquidIndicators,
  indicatorsToCsv,
  parseIndicators,
  startHyperliquidIndicators,
  type Indicator,
  type IndicatorUpdate,
} from './indicators.js';
import { createBookSummariser, parseBookList, type BookSummary } from './book.js';
import { createTradeAggregator, parseAggregationWindow, type TradeFlowBar } from './flow.js';
import {
  createStreamRecorder,
  type RecordedStreamEvent,
  createTradeFilter,
  readRecordedStream,
  type StreamRecorder,
} from './recording.js';
import {
  buildSubscriptions,
  isCandleInterval,
  isStreamChannel,
  isUserStreamChannel,
  normaliseUserAddress,
  startHyperliquidStream,
  USER_CHANNELS,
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
  user?: string;
  dex?: string;
  channels: StreamChannel[];
  interval: CandleInterval;
  json: boolean;
  testnet: boolean;
  fastL2: boolean;
  limit: number;
  durationMs: number;
  showHelp: boolean;
  showVersion: boolean;
  record?: string;
  rotateBytes?: number;
  replay?: string[];
  replaySpeed?: number;
  skipInvalid?: boolean;
  coinsExplicit?: boolean;
  channelsExplicit?: boolean;
  minTradeNotional?: number;
  servePort?: number;
  allowOrigins?: string[];
  tradeSide?: 'buy' | 'sell';
  dedupeTrades?: boolean;
  aggregateTradesMs?: number;
  bookSummary?: boolean;
  depthBps?: number[];
  quoteAmounts?: number[];
  backfill?: number;
  historyOnly?: boolean;
  closedCandles?: boolean;
  csv?: string;
  indicators?: Indicator[];
  indicatorPeriod?: number;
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
  let user: string | undefined;
  let dex: string | undefined;
  let channelsExplicit = false;
  let json = false;
  let testnet = false;
  let fastL2 = true;
  let limit = 0;
  let durationMs = 0;
  let showHelp = false;
  let showVersion = false;
  const extra: Partial<ParsedCliArgs> = {};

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
      extra.coinsExplicit = true;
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
      channelsExplicit = true;
    } else if (flag === '--user') {
      try {
        user = normaliseUserAddress(takeValue('--user'));
      } catch (err) {
        if (err instanceof TypeError) throw new CliUsageError(`--user: ${err.message}`);
        throw err;
      }
    } else if (flag === '--dex') {
      dex = takeValue('--dex').trim();
      if (!dex) throw new CliUsageError('Missing value for --dex');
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
    } else if (flag === '--serve') {
      const value = takeValue(flag);
      const n = Number(value);
      if (!/^\d+$/.test(value) || n > 65535) {
        throw new CliUsageError('--serve must be a port from 0 to 65535.');
      }
      extra.servePort = n;
    } else if (flag === '--allow-origin') {
      const value = takeValue(flag);
      let valid = false;
      try {
        const url = new URL(value);
        valid = (url.protocol === 'http:' || url.protocol === 'https:') && url.origin === value;
      } catch {
        valid = false;
      }
      if (!valid) throw new CliUsageError('--allow-origin must be an HTTP or HTTPS origin without a path.');
      extra.allowOrigins = [...(extra.allowOrigins ?? []), value];
    } else if (flag === '--record') {
      extra.record = takeValue(flag);
    } else if (flag === '--rotate-mb') {
      const n = Number(takeValue(flag));
      if (!Number.isFinite(n) || n <= 0) {
        throw new CliUsageError('--rotate-mb must be a positive number.');
      }
      extra.rotateBytes = n * 1024 * 1024;
    } else if (flag === '--replay') {
      extra.replay = takeValue(flag).split(',');
      if (extra.replay.some((file) => !file.trim())) {
        throw new CliUsageError('--replay requires one or more recording files.');
      }
    } else if (flag === '--speed') {
      extra.replaySpeed = Number(takeValue(flag));
      if (!Number.isFinite(extra.replaySpeed) || extra.replaySpeed < 0) {
        throw new CliUsageError('--speed must be zero (immediate) or a positive number.');
      }
    } else if (flag === '--skip-invalid') {
      extra.skipInvalid = true;
    } else if (flag === '--min-trade-notional') {
      extra.minTradeNotional = Number(takeValue(flag));
      if (!Number.isFinite(extra.minTradeNotional) || extra.minTradeNotional < 0) {
        throw new CliUsageError('--min-trade-notional must be zero or a positive number.');
      }
    } else if (flag === '--trade-side') {
      const side = takeValue(flag);
      if (side !== 'buy' && side !== 'sell') {
        throw new CliUsageError('--trade-side must be buy or sell.');
      }
      extra.tradeSide = side;
    } else if (flag === '--aggregate-trades') {
      try {
        extra.aggregateTradesMs = parseAggregationWindow(takeValue(flag));
      } catch (err) {
        if (err instanceof TypeError) throw new CliUsageError(flag + ': ' + err.message);
        throw err;
      }
    } else if (flag === '--backfill') {
      const value = takeValue(flag);
      const n = Number(value);
      if (!/^\d+$/.test(value) || !Number.isInteger(n) || n < 1 || n > 5000) {
        throw new CliUsageError('--backfill must be an integer between 1 and 5000.');
      }
      extra.backfill = n;
    } else if (flag === '--history-only' || flag === '--closed-candles') {
      if (inlineValue !== undefined) throw new CliUsageError(flag + ' does not take a value.');
      if (flag === '--history-only') extra.historyOnly = true;
      else extra.closedCandles = true;
    } else if (flag === '--indicators') {
      try {
        extra.indicators = parseIndicators(takeValue(flag));
      } catch (err) {
        if (err instanceof TypeError) throw new CliUsageError(flag + ': ' + err.message);
        throw err;
      }
    } else if (flag === '--indicator-period') {
      const value = takeValue(flag);
      const n = Number(value);
      if (!/^\d+$/.test(value) || !Number.isInteger(n) || n < 2 || n > 1000) {
        throw new CliUsageError('--indicator-period must be an integer between 2 and 1000.');
      }
      extra.indicatorPeriod = n;
    } else if (flag === '--csv') {
      extra.csv = takeValue(flag);
    } else if (flag === '--book-summary') {
      if (inlineValue !== undefined) throw new CliUsageError('--book-summary does not take a value.');
      extra.bookSummary = true;
    } else if (flag === '--depth-bps' || flag === '--quote-amounts') {
      try {
        const values = parseBookList(takeValue(flag), flag === '--depth-bps' ? 'depth' : 'quote');
        if (flag === '--depth-bps') extra.depthBps = values;
        else extra.quoteAmounts = values;
      } catch (err) {
        if (err instanceof TypeError) throw new CliUsageError(flag + ': ' + err.message);
        throw err;
      }
    } else if (flag === '--dedupe-trades') {
      extra.dedupeTrades = true;
    } else if (flag === '--version' || flag === '-v') {
      showVersion = true;
    } else if (flag === '--help' || flag === '-h') {
      showHelp = true;
    } else {
      throw new CliUsageError(`Unknown or incomplete option: ${raw}`);
    }
  }

  if (extra.indicators) {
    extra.backfill ??= 200;
  } else if (extra.indicatorPeriod !== undefined) {
    throw new CliUsageError('--indicator-period requires --indicators.');
  }

  if (extra.backfill !== undefined) {
    if (!channelsExplicit && user === undefined) channels = ['candle'];
    if (user !== undefined || dex !== undefined || channels.length !== 1 || channels[0] !== 'candle') {
      throw new CliUsageError('--backfill supports only the public candle channel.');
    }
    if (
      extra.replay || extra.record !== undefined || extra.rotateBytes !== undefined ||
      extra.aggregateTradesMs !== undefined || extra.bookSummary ||
      extra.minTradeNotional !== undefined || extra.tradeSide !== undefined || extra.dedupeTrades
    ) {
      throw new CliUsageError('--backfill cannot be combined with recording, replay, trade filters or other summary modes.');
    }
    if (extra.historyOnly && (extra.servePort !== undefined || extra.allowOrigins)) {
      throw new CliUsageError('--history-only cannot be combined with --serve.');
    }
  } else if (extra.historyOnly || extra.closedCandles || extra.csv !== undefined) {
    throw new CliUsageError('--history-only, --closed-candles and --csv require --backfill.');
  }

  if (extra.allowOrigins && extra.servePort === undefined) {
    throw new CliUsageError('--allow-origin requires --serve.');
  }
  if (extra.rotateBytes !== undefined && extra.record === undefined) {
    throw new CliUsageError('--rotate-mb requires --record.');
  }
  if (extra.replay) {
    if (extra.record !== undefined) {
      throw new CliUsageError('--record and --replay cannot be combined.');
    }
    if (user !== undefined || dex !== undefined || testnet) {
      throw new CliUsageError('--user, --dex and --testnet apply only to live streams.');
    }
    extra.channelsExplicit = channelsExplicit;
    if (!channelsExplicit) channels = [...VALID_CHANNELS];
  } else if (extra.replaySpeed !== undefined || extra.skipInvalid) {
    throw new CliUsageError('--speed and --skip-invalid require --replay.');
  }

  if (user !== undefined && !channelsExplicit) {
    channels = ['userFills', 'orderUpdates', 'openOrders', 'clearinghouseState', 'spotState'];
  }
  if (extra.aggregateTradesMs !== undefined) {
    if (!channelsExplicit && user === undefined) channels = ['trades'];
    if (user !== undefined || dex !== undefined || channels.length !== 1 || channels[0] !== 'trades') {
      throw new CliUsageError('--aggregate-trades supports only the public trades channel.');
    }
    if (extra.replay) extra.channelsExplicit = true;
  }
  if (extra.bookSummary) {
    if (extra.aggregateTradesMs !== undefined) throw new CliUsageError('--book-summary and --aggregate-trades cannot be combined.');
    if (!channelsExplicit && user === undefined) channels = ['l2Book'];
    if (user !== undefined || dex !== undefined || channels.length !== 1 || channels[0] !== 'l2Book') {
      throw new CliUsageError('--book-summary supports only the public l2Book channel.');
    }
    if (extra.replay) extra.channelsExplicit = true;
  } else if (extra.depthBps !== undefined || extra.quoteAmounts !== undefined) {
    throw new CliUsageError('--depth-bps and --quote-amounts require --book-summary.');
  }
  if (
    (extra.minTradeNotional !== undefined || extra.tradeSide !== undefined || extra.dedupeTrades) &&
    !channels.includes('trades')
  ) {
    throw new CliUsageError('Trade filters require the trades channel.');
  }
  try {
    if (!extra.replay) buildSubscriptions([], channels, { user, dex });
  } catch (err) {
    if (err instanceof TypeError) throw new CliUsageError(err.message);
    throw err;
  }
  if (!extra.replay && channels.every(isUserStreamChannel)) {
    coins = [];
  }

  return {
    coins,
    channels,
    user,
    dex,
    interval,
    json,
    testnet,
    fastL2,
    limit,
    durationMs,
    showHelp,
    showVersion,
    ...extra,
  };
}

export function formatHelpText(): string {
  return `Usage: hl-stream [options]

Stream live Hyperliquid WebSocket market data with no API key required.

Options:
  --coins <list>      Comma-separated coin symbols (default: BTC,ETH,SOL)
  --channels <list>   Market: bbo, l2Book, trades, activeAssetCtx, candle, allMids (default: bbo,trades)
                      Account: ${USER_CHANNELS.join(', ')}
  --user <address>    Watch a public account address (default channels with --user:
                      userFills,orderUpdates,openOrders,clearinghouseState,spotState)
  --dex <name>        HIP-3 builder DEX for openOrders and clearinghouseState (for example xyz)
  --interval <iv>     Candle interval when using candle channel (default: 1m)
  --backfill <n>      Load n recent exchange candles per market (1-5000), then stream live
                      candles and recover missed data after reconnections
  --indicators <list> Stream technical indicators: sma, ema, rsi, macd, bollinger, atr, vwap
                      or all. Uses 200 historical candles unless --backfill is set
  --indicator-period <n> Period for SMA, EMA, Bollinger Bands and rolling VWAP (default 20)
  --history-only      Exit after loading historical candles; requires --backfill or --indicators
  --closed-candles    Emit each candle once, only after its interval ends; requires --backfill
  --csv <file>        Save the latest value of each emitted candle to a new CSV file on exit;
                      requires --backfill
  --json              Emit one JSON object per event (NDJSON)
  --testnet           Connect to Hyperliquid testnet
  --no-fast           Disable fast: true on l2Book subscriptions
  --serve <port>      Serve live events over local HTTP and Server-Sent Events
  --allow-origin <url> Allow a browser origin to read --serve (repeatable)
  --record <file>     Record emitted events to a new NDJSON file (.gz for gzip)
  --rotate-mb <n>     Split recordings into numbered files at this size in MiB
  --replay <files>    Replay recorded NDJSON or gzip files, separated by commas
                      Filter replay with --channels and --coins
  --speed <n>         Replay speed: 0 immediate (default), 1 original timing, 2 twice as fast
  --skip-invalid      Warn about and skip malformed lines during replay
  --min-trade-notional <n>  Keep public trades with price * size at least n
  --trade-side <side> Keep public trades where the taker was buy or sell
  --dedupe-trades     Drop repeated public trades
  --aggregate-trades <window>  Emit OHLCV, VWAP and buy/sell trade flow (for example 5s, 1m)
  --book-summary      Emit spread, depth bands, imbalance and estimated order book fills
  --depth-bps <list>  Depth bands in basis points (default 1,2,5,10)
  --quote-amounts <list>  Quote amounts for fill estimates (default 1000,10000)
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

  const side = (value: 'A' | 'B') => (value === 'B' ? 'BUY ' : 'SELL');

  if (event.channel === 'userFills') {
    const { fills, isSnapshot } = event.data;
    if (isSnapshot) {
      return `[${ts}] FILLS snapshot count=${fills.length}`;
    }
    if (fills.length === 0) return `[${ts}] FILLS count=0`;
    return fills
      .map(
        (f) =>
          `[${ts}] FILL ${f.coin.padEnd(6)} ${side(f.side)} px=${f.px}  sz=${f.sz}  dir=${f.dir}  oid=${f.oid}`,
      )
      .join('\n');
  }

  if (event.channel === 'orderUpdates') {
    if (event.data.length === 0) return `[${ts}] ORDERS updates=0`;
    return event.data
      .map(
        ({ order, status }) =>
          `[${ts}] ORDER ${order.coin.padEnd(6)} ${status} ${side(order.side)} px=${order.limitPx}  sz=${order.sz}  oid=${order.oid}`,
      )
      .join('\n');
  }

  if (event.channel === 'openOrders') {
    const { orders, dex } = event.data;
    const preview = orders
      .slice(0, 10)
      .map((o) => `${o.coin} ${side(o.side).trim()} ${o.sz}@${o.limitPx} (oid=${o.oid})`)
      .join('; ');
    return `[${ts}] OPEN dex=${dex || 'main'} count=${orders.length}${preview ? '  ' + preview : ''}${orders.length > 10 ? '; ...' : ''}`;
  }

  if (event.channel === 'clearinghouseState' || event.channel === 'allDexsClearinghouseState') {
    const states =
      event.channel === 'clearinghouseState'
        ? [[event.data.dex, event.data.clearinghouseState] as const]
        : event.data.clearinghouseStates;
    const visible =
      event.channel === 'allDexsClearinghouseState'
        ? states.filter(
            ([dex, state]) =>
              !dex || state.assetPositions.length > 0 || Number(state.marginSummary.accountValue) !== 0,
          )
        : states;
    const lines = visible.map(([dex, state]) => {
      const positions = state.assetPositions
        .map(
          ({ position: p }) =>
            `${p.coin}=${p.szi}@${p.entryPx ?? '-'} (unrealised PnL=${p.unrealizedPnl})`,
        )
        .join('; ');
      return `[${ts}] POSITIONS dex=${dex || 'main'} accountValue=${state.marginSummary.accountValue} marginUsed=${state.marginSummary.totalMarginUsed}${positions ? '  ' + positions : '  no positions'}`;
    });
    return lines.length > 0 ? lines.join('\n') : `[${ts}] POSITIONS no active accounts`;
  }

  if (event.channel === 'spotState') {
    const balances = event.data.spotState.balances
      .map((b) => `${b.coin}=${b.total} (hold=${b.hold})`)
      .join('  ');
    return `[${ts}] SPOT${balances ? ' ' + balances : ' no balances'}`;
  }

  if (event.channel === 'userFundings') {
    const { fundings, isSnapshot } = event.data;
    if (isSnapshot || fundings.length === 0) {
      return `[${ts}] FUNDING ${isSnapshot ? 'snapshot ' : ''}count=${fundings.length}`;
    }
    return fundings
      .map(
        (f) =>
          `[${ts}] FUNDING ${f.coin.padEnd(6)} rate=${f.fundingRate}  position=${f.szi}  usdc=${f.usdc}`,
      )
      .join('\n');
  }

  return `[${ts}] ${event.channel}`;
}

function isDisplayEvent(value: unknown): value is WebsocketMessageEvent {
  const obj = (v: unknown): v is Record<string, unknown> =>
    typeof v === 'object' && v !== null && !Array.isArray(v);
  if (!obj(value)) return false;
  const d = value.data;
  switch (value.channel) {
    case 'bbo':
      return obj(d) && typeof d.coin === 'string' && Array.isArray(d.bbo) &&
        d.bbo.every((v: unknown) => v === null || obj(v));
    case 'l2Book':
      return obj(d) && typeof d.coin === 'string' && Array.isArray(d.levels) &&
        Array.isArray(d.levels[0]) && Array.isArray(d.levels[1]) &&
        d.levels[0].every(obj) && d.levels[1].every(obj);
    case 'trades':
      return Array.isArray(d) && d.every((t: unknown) => obj(t) && typeof t.coin === 'string');
    case 'activeAssetCtx':
    case 'activeSpotAssetCtx':
      return obj(d) && typeof d.coin === 'string' && obj(d.ctx);
    case 'candle':
      return obj(d) && typeof d.s === 'string';
    case 'allMids':
      return obj(d) && obj(d.mids);
    default:
      return false;
  }
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const controller = new AbortController();
  let count = 0;
  let durationTimer: NodeJS.Timeout | undefined;
  let exiting = false;
  let resolvedCoins: readonly string[] = [];
  let recorder: StreamRecorder | undefined;
  let relay: StreamRelay | undefined;
  let aggregationTimer: NodeJS.Timeout | undefined;
  let csvFd: number | undefined;
  const csvCandles = new Map<string, CandleUpdate>();
  let lastReplayTs = Date.now();
  const aggregator = args.aggregateTradesMs !== undefined
    ? createTradeAggregator({ windowMs: args.aggregateTradesMs })
    : undefined;
  const formatFlow = (bar: TradeFlowBar): string =>
    '[' + new Date(bar.startTime).toISOString() + '] ' + bar.coin +
    ' tradeFlow close=' + bar.close + ' vwap=' + Number(bar.vwap.toFixed(6)) +
    ' volume=' + Number(bar.volume.toFixed(8)) +
    ' buy=' + Number(bar.buyVolume.toFixed(8)) +
    ' sell=' + Number(bar.sellVolume.toFixed(8)) +
    ' delta=' + Number(bar.deltaVolume.toFixed(8)) +
    ' cumulativeDelta=' + Number(bar.cumulativeDeltaVolume.toFixed(8)) +
    (bar.partial ? ' (partial)' : '');
  const bookSummariser = args.bookSummary
    ? createBookSummariser({ depthBps: args.depthBps, quoteAmounts: args.quoteAmounts })
    : undefined;
  const formatBook = (book: BookSummary): string => {
    const n = (v: number | null): string => v === null ? 'n/a' : String(Number(v.toFixed(6)));
    return '[' + new Date(book.time).toISOString() + '] ' + book.coin +
      ' bookSummary mid=' + n(book.mid) + ' spreadBps=' + n(book.spreadBps) +
      book.depth.map((d) => ' depth' + d.bps + 'bps=' + n(d.bidNotional) + '/' + n(d.askNotional) +
        ' imbalance=' + n(d.imbalance)).join('') +
      book.fills.map((f) => ' ' + f.side + f.requestedQuote + '=' + n(f.averagePrice) +
        (f.complete ? '' : ' (partial)')).join('');
  };
  const filter = createTradeFilter({
    minTradeNotional: args.minTradeNotional,
    tradeSide: args.tradeSide,
    dedupeTrades: args.dedupeTrades,
  });

  const csvIndicators = new Map<string, IndicatorUpdate>();
  const saveIndicator = (update: IndicatorUpdate): void => {
    csvIndicators.set(JSON.stringify([update.coin, update.interval, update.t]), update);
  };
  const closeCsv = () => {
    if (csvFd === undefined) return;
    const fd = csvFd;
    csvFd = undefined;
    try {
      ftruncateSync(fd, 0);
      writeFileSync(fd, args.indicators
        ? indicatorsToCsv(csvIndicators.values())
        : candlesToCsv(csvCandles.values()));
    } finally {
      closeSync(fd);
    }
  };
  process.once('exit', () => closeCsv());

  const closeRecorder = () => {
    recorder?.close();
    recorder = undefined;
  };
  process.once('exit', closeRecorder);

  const finish = (code = 0) => {
    if (exiting) return;
    exiting = true;
    if (durationTimer) clearTimeout(durationTimer);
    if (aggregationTimer) clearInterval(aggregationTimer);
    if (aggregator && code === 0 && !(args.limit > 0 && count >= args.limit)) {
      for (const bar of aggregator.flush()) {
        const ts = args.replay ? lastReplayTs : Date.now();
        const event = { channel: 'tradeFlow', data: bar };
        relay?.publish(event, ts);
        process.stdout.write((args.json ? JSON.stringify({ ts, ...event }) : formatFlow(bar)) + '\n');
        count += 1;
        if (args.limit > 0 && count >= args.limit) break;
      }
    }
    controller.abort();
    closeRecorder();
    try {
      closeCsv();
    } catch (error) {
      console.error('[hl-stream] CSV error:', error instanceof Error ? error.message : error);
      code = 1;
    }
    relay?.close();
    // Let stdout drain before exiting so piped NDJSON is never truncated
    process.stdout.write('', () => process.exit(code));
  };

  const onSignal = () => finish();
  process.on('SIGINT', onSignal);
  process.on('SIGTERM', onSignal);

  if (args.durationMs > 0) {
    durationTimer = setTimeout(finish, args.durationMs);
  }

  if (args.servePort !== undefined) {
    relay = await createStreamRelay({ port: args.servePort, allowOrigins: args.allowOrigins });
    if (exiting) {
      relay.close();
      return;
    }
    console.error('[hl-stream] Serving events at ' + relay.url);
  }

  if (args.replay) {
    const selectedCoins = args.coinsExplicit ? args.coins : [];
    try {
      const replaySource = readRecordedStream(args.replay, {
        speed: args.replaySpeed ?? 0,
        signal: controller.signal,
        channels: args.channelsExplicit ? args.channels : undefined,
        coins: selectedCoins,
        onInvalidLine: args.skipInvalid
          ? (error) => console.error('[hl-stream] Skipping malformed line: ' + error.message)
          : undefined,
      });
      async function* replayOutput(): AsyncGenerator<RecordedStreamEvent> {
        for await (const event of replaySource) {
          if (exiting) return;
          lastReplayTs = event.ts;
          const filtered = filter.filter(event);
          if (!filtered) continue;
          if (bookSummariser) {
            const data = bookSummariser.summarise(filtered);
            if (data) yield { ts: event.ts, channel: 'bookSummary', data };
          } else if (!aggregator) {
            yield filtered;
          } else {
            for (const data of aggregator.add(filtered)) {
              yield { ts: event.ts, channel: 'tradeFlow', data };
            }
          }
        }
        if (aggregator && !exiting) {
          for (const data of aggregator.flush()) {
            yield { ts: lastReplayTs, channel: 'tradeFlow', data };
          }
        }
      }
      for await (const filtered of replayOutput()) {
        if (exiting) break;
        relay?.publish(filtered, filtered.ts);
        const display = { channel: filtered.channel, data: filtered.data, wsKey: 'public' };
        let text: string;
        if (args.json) {
          text = JSON.stringify(filtered);
        } else {
          const time = '[' + new Date(filtered.ts).toISOString().slice(11, 23) + ']';
          text = filtered.channel === 'bookSummary'
            ? formatBook(filtered.data as BookSummary)
            : filtered.channel === 'tradeFlow'
            ? formatFlow(filtered.data as TradeFlowBar)
            : isDisplayEvent(display)
            ? formatEvent(display, selectedCoins).replace(/\[\d\d:\d\d:\d\d\.\d\d\d\]/g, time)
            : time + ' ' + filtered.channel + ' ' + JSON.stringify(filtered.data);
        }
        if (!process.stdout.write(text + '\n')) {
          await new Promise<void>((resolve) => {
            const done = () => {
              process.stdout.removeListener('drain', done);
              controller.signal.removeEventListener('abort', done);
              resolve();
            };
            process.stdout.once('drain', done);
            controller.signal.addEventListener('abort', done, { once: true });
          });
        }
        count += 1;
        if (args.limit > 0 && count >= args.limit) break;
      }
      if (relay && !exiting) {
        console.error('[hl-stream] Replay finished; the server remains available until stopped.');
      } else {
        finish();
      }
    } catch (error) {
      console.error('[hl-stream] Replay error:', error instanceof Error ? error.message : error);
      finish(1);
    }
    return;
  }

  if (args.indicators) {
    const emitIndicator = (update: IndicatorUpdate): void => {
      if (exiting) return;
      if (args.csv !== undefined) saveIndicator(update);
      const ts = Date.now();
      relay?.publish({ channel: 'indicators', data: update }, ts);
      const format = (value: number | null): string => value === null ? 'n/a' : String(Number(value.toPrecision(8)));
      const values: string[] = [];
      for (const [name, value] of Object.entries(update.indicators)) {
        if (value !== null && typeof value === 'object') {
          values.push(name + '=' + Object.entries(value).map(([k, v]) => k + ':' + format(v as number | null)).join('/'));
        } else {
          values.push(name + '=' + format(value as number | null));
        }
      }
      if (update.crossings.length) {
        values.push('crossings=' + update.crossings.map((c) => c.indicator + ':' + c.direction).join(','));
      }
      process.stdout.write((args.json
        ? JSON.stringify({ ts, channel: 'indicators', data: update })
        : '[' + new Date(update.t).toISOString() + '] ' + update.coin + ' ' + update.interval +
          ' ' + update.source + (update.closed ? ' closed' : ' open') +
          ' c=' + update.close + ' ' + values.join(' ')) + '\n');
      count += 1;
      if (args.limit > 0 && count >= args.limit) finish();
    };
    try {
      if (args.csv !== undefined) csvFd = openSync(args.csv, 'wx', 0o600);
      const options = {
        coins: args.coins,
        count: args.backfill ?? 200,
        interval: args.interval,
        testnet: args.testnet,
        signal: controller.signal,
        closedOnly: args.closedCandles,
        indicators: args.indicators,
        period: args.indicatorPeriod,
      };
      if (args.historyOnly) {
        const history = await fetchHyperliquidIndicators(options);
        for (const update of history) {
          if (exiting) break;
          emitIndicator(update);
        }
        finish();
      } else {
        await startHyperliquidIndicators({
          ...options,
          onHistory: args.csv !== undefined
            ? (updates) => { for (const update of updates) saveIndicator(update); }
            : undefined,
          onIndicator: emitIndicator,
          onError: (error) => console.error(
            '[hl-stream] Indicator error:', error instanceof Error ? error.message : error,
          ),
        });
      }
    } catch (error) {
      if (exiting) return;
      console.error('[hl-stream] Indicator error:', error instanceof Error ? error.message : error);
      finish(1);
    }
    return;
  }

  if (args.backfill !== undefined) {
    const emitCandle = (candle: CandleUpdate): void => {
      if (exiting) return;
      if (args.csv !== undefined) {
        csvCandles.set(JSON.stringify([candle.coin, candle.i, candle.t]), candle);
      }
      const ts = Date.now();
      relay?.publish({ channel: 'candleHistory', data: candle }, ts);
      const text = args.json
        ? JSON.stringify({ ts, channel: 'candleHistory', data: candle })
        : '[' + new Date(candle.t).toISOString() + '] ' + candle.coin +
          ' ' + candle.i + ' ' + candle.source + (candle.closed ? ' closed' : ' open') +
          ' o=' + candle.o + ' h=' + candle.h + ' l=' + candle.l +
          ' c=' + candle.c + ' v=' + candle.v + ' n=' + candle.n;
      process.stdout.write(text + '\n');
      count += 1;
      if (args.limit > 0 && count >= args.limit) finish();
    };
    try {
      if (args.csv !== undefined) {
        csvFd = openSync(args.csv, 'wx', 0o600);
      }
      if (args.historyOnly) {
        const history = await fetchHyperliquidCandles({
          coins: args.coins,
          count: args.backfill,
          interval: args.interval,
          testnet: args.testnet,
          signal: controller.signal,
        });
        for (const candle of history.candles) {
          if (exiting) break;
          if (!args.closedCandles || candle.closed) emitCandle(candle);
        }
        finish();
      } else {
        await startHyperliquidCandles({
          coins: args.coins,
          count: args.backfill,
          interval: args.interval,
          testnet: args.testnet,
          signal: controller.signal,
          closedOnly: args.closedCandles,
          onCandle: emitCandle,
          onError: (error) => console.error(
            '[hl-stream] Candle error:', error instanceof Error ? error.message : error,
          ),
        });
      }
    } catch (error) {
      if (exiting) return;
      console.error('[hl-stream] Candle error:', error instanceof Error ? error.message : error);
      finish(1);
    }
    return;
  }

  if (args.record) {
    recorder = createStreamRecorder(args.record, { maxBytes: args.rotateBytes });
  }

  function emitFlow(bars: TradeFlowBar[]): void {
    for (const bar of bars) {
      if (exiting) return;
      const ts = Date.now();
      relay?.publish({ channel: 'tradeFlow', data: bar }, ts);
      process.stdout.write(
        (args.json ? JSON.stringify({ ts, channel: 'tradeFlow', data: bar }) : formatFlow(bar)) + '\n',
      );
      count += 1;
      if (args.limit > 0 && count >= args.limit) finish();
    }
  }

  if (aggregator && !exiting) {
    aggregationTimer = setInterval(() => {
      if (!exiting) emitFlow(aggregator.expire(Date.now() - 1000));
    }, 500);
  }

  try {
    await startHyperliquidStream({
      coins: args.coins,
      channels: args.channels,
      user: args.user,
      dex: args.dex,
      interval: args.interval,
      testnet: args.testnet,
      fastL2: args.fastL2,
      signal: controller.signal,
      onEvent: (incoming) => {
        if (exiting) return;
        const event = filter.filter(incoming);
        if (!event) return;
        const ts = Date.now();
        try {
          recorder?.write(event, ts);
        } catch (error) {
          console.error('[hl-stream] Recording error:', error instanceof Error ? error.message : error);
          finish(1);
          return;
        }
        if (bookSummariser) {
          try {
            const data = bookSummariser.summarise(event);
            if (data) {
              relay?.publish({ channel: 'bookSummary', data }, ts);
              process.stdout.write(
                (args.json ? JSON.stringify({ ts, channel: 'bookSummary', data }) : formatBook(data)) + '\n',
              );
              count += 1;
              if (args.limit > 0 && count >= args.limit) finish();
            }
          } catch (error) {
            console.error('[hl-stream] Order book error:', error instanceof Error ? error.message : error);
            finish(1);
          }
          return;
        }
        if (aggregator) {
          try {
            emitFlow(aggregator.add(event));
          } catch (error) {
            console.error('[hl-stream] Aggregation error:', error instanceof Error ? error.message : error);
            finish(1);
          }
          return;
        }
        relay?.publish(event, ts);
        if (args.json) {
          process.stdout.write(
            JSON.stringify({
              ts,
              channel: event.channel,
              data: event.data,
            }) + '\n',
          );
        } else {
          console.log(formatEvent(event, resolvedCoins));
        }
        count += 1;
        if (args.limit > 0 && count >= args.limit) {
          finish();
        }
      },
      onCoinsResolved: (coins) => {
        resolvedCoins = coins;
      },
      onError: (err) => {
        console.error('[hl-stream] WebSocket error:', err);
      },
    });
  } catch (error) {
    if (aggregationTimer) clearInterval(aggregationTimer);
    closeRecorder();
    relay?.close();
    controller.abort();
    throw error;
  }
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
