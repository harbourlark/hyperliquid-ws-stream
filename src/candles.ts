import {
  RestClient,
  type Candle,
  type CandleInterval,
  type WebsocketClient,
  type WebsocketMessageEvent,
} from '@siebly/hyperliquid-api';
import type { StreamOptions } from './index.js';

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;

const INTERVAL_MS: Record<CandleInterval, number> = {
  '1m': MINUTE, '3m': 3 * MINUTE, '5m': 5 * MINUTE, '15m': 15 * MINUTE,
  '30m': 30 * MINUTE, '1h': HOUR, '2h': 2 * HOUR, '4h': 4 * HOUR,
  '8h': 8 * HOUR, '12h': 12 * HOUR, '1d': DAY, '3d': 3 * DAY,
  '1w': 7 * DAY, '1M': 31 * DAY,
};

export type CandleSource = 'history' | 'live' | 'recovery';

export interface CandleUpdate extends Candle {
  coin: string;
  source: CandleSource;
  /** True when the candle's end time has passed. */
  closed: boolean;
}

export type CandleRestClient = Pick<RestClient, 'getCandles' | 'nameToCoin'>;

export interface FetchCandlesOptions {
  coins: string[];
  /** Number of recent candles per market, including the current candle. Default 100. */
  count?: number;
  interval?: CandleInterval;
  testnet?: boolean;
  signal?: AbortSignal;
  restClient?: CandleRestClient;
}

export interface HistoricalCandles {
  coins: string[];
  candles: CandleUpdate[];
}

type StreamHandle = { close: () => void; client: WebsocketClient; coins: string[] };

export interface CandleStreamOptions extends FetchCandlesOptions {
  verbose?: boolean;
  /** Deliver each candle only once, after its interval has ended. */
  closedOnly?: boolean;
  onCandle: (candle: CandleUpdate) => void;
  onError?: (error: unknown) => void;
  /** Time allowed after a candle ends before fetching its final values. Default 2000 ms. */
  closeDelayMs?: number;
  /** Optional stream starter for custom transports and tests. */
  startStream?: (options: StreamOptions) => Promise<StreamHandle>;
}

export interface CandleStream {
  readonly coins: string[];
  close: () => void;
  /** Latest retained candles, ordered by market and opening time. */
  getCandles: (coin?: string) => CandleUpdate[];
  /** Fetch recent candles over REST and merge them with the live stream. */
  sync: () => Promise<void>;
}

function isInterval(value: string): value is CandleInterval {
  return Object.prototype.hasOwnProperty.call(INTERVAL_MS, value);
}

function settings(options: FetchCandlesOptions): {
  coins: string[]; count: number; interval: CandleInterval;
} {
  const coins = Array.from(new Set(options.coins.map((c) => c.trim().toUpperCase()).filter(Boolean)));
  const count = options.count ?? 100;
  const interval = options.interval ?? '1m';
  if (coins.length === 0) throw new TypeError('At least one coin is required for candles.');
  if (!Number.isInteger(count) || count < 1 || count > 5000) {
    throw new TypeError('Candle count must be an integer between 1 and 5000.');
  }
  if (!isInterval(interval)) throw new TypeError('Unknown candle interval: ' + String(interval));
  return { coins, count, interval };
}

function validTime(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0 && value <= 8.64e15;
}

function validateCandle(value: unknown): Candle {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TypeError('Invalid Hyperliquid candle.');
  }
  const c = value as Record<string, unknown>;
  if (
    typeof c.s !== 'string' ||
    typeof c.i !== 'string' ||
    !isInterval(c.i) ||
    !validTime(c.t) ||
    !validTime(c.T) ||
    c.T < c.t ||
    typeof c.n !== 'number' ||
    !Number.isInteger(c.n) ||
    c.n < 0
  ) throw new TypeError('Invalid Hyperliquid candle.');
  for (const key of ['o', 'h', 'l', 'c', 'v'] as const) {
    const v = c[key];
    if (typeof v !== 'string' || !/^\d+(?:\.\d+)?(?:e[+-]?\d+)?$/i.test(v) ||
        !Number.isFinite(Number(v)) || Number(v) < 0) {
      throw new TypeError('Invalid Hyperliquid candle field: ' + key);
    }
  }
  return value as Candle;
}


function createRest(options: FetchCandlesOptions): CandleRestClient {
  return options.restClient ?? new RestClient({ testnet: options.testnet ?? false });
}

function aborted(): Error {
  const error = new Error('Candle stream aborted.');
  error.name = 'AbortError';
  return error;
}

function abortable<T>(promise: Promise<T>, signal: AbortSignal): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(aborted());
    if (signal.aborted) {
      promise.catch(() => {});
      onAbort();
      return;
    }
    signal.addEventListener('abort', onAbort, { once: true });
    promise.then(resolve, reject).finally(() => signal.removeEventListener('abort', onAbort));
  });
}

async function resolveMarkets(
  rest: CandleRestClient,
  coins: readonly string[],
  signal: AbortSignal,
): Promise<string[]> {
  const resolved: string[] = [];
  for (const coin of coins) {
    resolved.push(await abortable(Promise.resolve().then(() => rest.nameToCoin(coin)), signal));
  }
  return Array.from(new Set(resolved));
}

function sorted(candles: Iterable<Candle>): Candle[] {
  return [...candles].sort((a, b) => a.t - b.t);
}

async function requestCandles(
  rest: CandleRestClient,
  coin: string,
  interval: CandleInterval,
  startTime: number,
  endTime: number,
  signal: AbortSignal,
): Promise<Candle[]> {
  const response = await abortable(rest.getCandles({ coin, interval, startTime, endTime }), signal);
  if (!Array.isArray(response)) throw new TypeError('Invalid Hyperliquid candle response.');
  return sorted(
    response
      .map(validateCandle)
      .filter((c) => c.s === coin && c.i === interval && c.t <= endTime),
  );
}

async function recentCandles(
  rest: CandleRestClient,
  coin: string,
  interval: CandleInterval,
  count: number,
  signal: AbortSignal,
): Promise<Candle[]> {
  const now = Date.now();
  const start = Math.max(0, now - (count + 1) * INTERVAL_MS[interval]);
  const found = new Map<number, Candle>();
  for (const c of await requestCandles(rest, coin, interval, start, now, signal)) found.set(c.t, c);
  if (found.size < count && start > 0) {
    // Quiet markets can have intervals without candles. Look further back for the remainder.
    const older = await requestCandles(rest, coin, interval, 0, start - 1, signal);
    for (const c of older) if (!found.has(c.t)) found.set(c.t, c);
  }
  return sorted(found.values()).slice(-count);
}

function normaliseCandle(candle: Candle, source: CandleSource, closed: boolean): CandleUpdate {
  return {
    coin: candle.s,
    t: candle.t,
    T: candle.T,
    s: candle.s,
    i: candle.i,
    o: candle.o,
    h: candle.h,
    l: candle.l,
    c: candle.c,
    v: candle.v,
    n: candle.n,
    source,
    closed,
  };
}

function sameCandle(a: Candle, b: Candle): boolean {
  return a.o === b.o && a.h === b.h && a.l === b.l && a.c === b.c &&
    a.v === b.v && a.n === b.n && a.T === b.T;
}

function stale(next: Candle, previous: Candle): boolean {
  return next.n < previous.n || (next.n === previous.n && Number(next.v) < Number(previous.v));
}

/** Download recent exchange candles without opening a WebSocket connection. */
export async function fetchHyperliquidCandles(options: FetchCandlesOptions): Promise<HistoricalCandles> {
  const config = settings(options);
  const signal = options.signal ?? new AbortController().signal;
  if (signal.aborted) throw aborted();
  const rest = createRest(options);
  const coins = await resolveMarkets(rest, config.coins, signal);
  const candles: CandleUpdate[] = [];
  for (const coin of coins) {
    const history = await recentCandles(rest, coin, config.interval, config.count, signal);
    const now = Date.now();
    for (const c of history) candles.push(normaliseCandle(c, 'history', now > c.T));
  }
  return { coins, candles };
}

interface Entry {
  candle: Candle;
  emittedClosed: boolean;
}

interface Series {
  entries: Map<number, Entry>;
  floor: number;
}

/**
 * Subscribe first, buffer live updates, then deliver historical candles followed
 * by live changes. Reconnections trigger a REST refresh to recover missed candles.
 */
export async function startHyperliquidCandles(options: CandleStreamOptions): Promise<CandleStream> {
  const config = settings(options);
  const closeDelayMs = options.closeDelayMs ?? 2000;
  if (!Number.isFinite(closeDelayMs) || closeDelayMs < 0) {
    throw new TypeError('closeDelayMs must be a non-negative number.');
  }
  if (options.signal?.aborted) throw aborted();

  const rest = createRest(options);
  const controller = new AbortController();
  const signal = controller.signal;
  let stream: StreamHandle | undefined;
  let client: WebsocketClient | undefined;
  let coins: string[] = [];
  let ready = false;
  let closed = false;
  let initialBuffer: Candle[] = [];
  let reconnectPending = false;
  let failedSync = false;
  let retryAt = 0;
  let timer: NodeJS.Timeout | undefined;
  let syncing: Promise<void> | undefined;
  const series = new Map<string, Series>();
  const capacity = Math.min(5000, config.count + 1);

  const report = (error: unknown) => {
    if (closed) return;
    if (options.onError) options.onError(error);
    else console.error('[hl-stream] Candle error:', error instanceof Error ? error.message : error);
  };

  const onReconnected = () => {
    if (closed) return;
    reconnectPending = true;
    if (ready) void synchronise(false);
  };

  const close = () => {
    if (closed) return;
    closed = true;
    controller.abort();
    if (timer) clearInterval(timer);
    client?.off('reconnected', onReconnected);
    options.signal?.removeEventListener('abort', close);
    initialBuffer = [];
    stream?.close();
    if (!stream) client?.closeAll();
  };

  options.signal?.addEventListener('abort', close, { once: true });

  const settled = (c: Candle, now = Date.now()): boolean => now > c.T + closeDelayMs;

  function emit(entry: Entry, source: CandleSource, forceClosed = false): void {
    if (closed) return;
    const c = entry.candle;
    if (options.closedOnly) {
      if (!forceClosed || entry.emittedClosed) return;
      entry.emittedClosed = true;
      options.onCandle(normaliseCandle(c, source, true));
    } else {
      options.onCandle(normaliseCandle(c, source, Date.now() > c.T));
    }
  }

  function prune(s: Series): void {
    if (s.entries.size <= capacity) return;
    const keys = [...s.entries.keys()].sort((a, b) => a - b);
    while (s.entries.size > capacity) {
      const key = keys.shift()!;
      s.entries.delete(key);
      s.floor = Math.max(s.floor, key);
    }
  }

  /** Store a candle and return its entry only when the stored values changed. */
  function merge(c: Candle, protectNewer: boolean): Entry | undefined {
    const s = series.get(c.s);
    if (!s || c.t <= s.floor) return undefined;
    const previous = s.entries.get(c.t);
    if (previous) {
      if (sameCandle(previous.candle, c)) return undefined;
      if (protectNewer && stale(c, previous.candle)) return undefined;
      previous.candle = { ...c };
      return previous;
    }
    const entry: Entry = { candle: { ...c }, emittedClosed: false };
    s.entries.set(c.t, entry);
    prune(s);
    return s.entries.has(c.t) ? entry : undefined;
  }

  function orderedEntries(s: Series): Entry[] {
    return [...s.entries.values()].sort((a, b) => a.candle.t - b.candle.t);
  }

  function hasDueCandles(): boolean {
    if (!options.closedOnly) return false;
    const now = Date.now();
    for (const s of series.values()) {
      for (const e of s.entries.values()) {
        if (!e.emittedClosed && settled(e.candle, now)) return true;
      }
    }
    return false;
  }

  async function performSync(): Promise<void> {
    const recovered = reconnectPending || failedSync;
    reconnectPending = false;
    const now = Date.now();
    try {
      for (const coin of coins) {
        if (closed) return;
        const s = series.get(coin)!;
        const entries = orderedEntries(s);
        const due = options.closedOnly
          ? entries.filter((e) => !e.emittedClosed && settled(e.candle, now))
          : [];
        const latest = entries[entries.length - 1];
        const previous = entries[entries.length - 2];
        let start = previous?.candle.t ?? latest?.candle.t ??
          Math.max(0, now - (config.count + 1) * INTERVAL_MS[config.interval]);
        if (due.length > 0) start = Math.min(start, due[0].candle.t);

        const fetched = await requestCandles(rest, coin, config.interval, start, Date.now(), signal);
        if (closed) return;
        const source: CandleSource = recovered ? 'recovery' : 'live';
        const changed = new Map<number, Entry>();
        for (const c of fetched) {
          const entry = merge(c, true);
          if (entry) changed.set(c.t, entry);
        }
        for (const entry of orderedEntries(s)) {
          if (closed) return;
          if (options.closedOnly) {
            if (!entry.emittedClosed && settled(entry.candle)) emit(entry, source, true);
          } else if (changed.get(entry.candle.t) === entry) {
            emit(entry, source);
          }
        }
      }
      failedSync = false;
      retryAt = 0;
    } catch (error) {
      if (closed) return;
      failedSync = true;
      retryAt = Date.now() + 5000;
      throw error;
    }
  }

  function synchronise(rejectOnError: boolean): Promise<void> {
    if (closed || !ready) return Promise.resolve();
    if (syncing) return syncing;
    const promise = performSync();
    syncing = promise.then(() => {}, () => {}).then(() => {
      syncing = undefined;
      if (!closed && reconnectPending) void synchronise(false);
    });
    return promise.catch((error: unknown) => {
      if (rejectOnError) throw error;
      report(error);
    });
  }

  try {
    coins = await resolveMarkets(rest, config.coins, signal);
    for (const coin of coins) series.set(coin, { entries: new Map(), floor: -1 });

    const startStream = options.startStream ?? (await import('./index.js')).startHyperliquidStream;
    if (closed) throw aborted();

    const onEvent = (event: WebsocketMessageEvent) => {
      if (closed || event.channel !== 'candle') return;
      try {
        const c = validateCandle(event.data);
        if (!series.has(c.s) || c.i !== config.interval) return;
        if (!ready) {
          if (initialBuffer.length >= 20_000) {
            initialBuffer.shift();
            reconnectPending = true;
          }
          initialBuffer.push(c);
          return;
        }
        const entry = merge(c, false);
        if (entry && !options.closedOnly) emit(entry, 'live');
      } catch (error) {
        report(error);
      }
    };

    stream = await abortable(startStream({
      coins,
      channels: ['candle'],
      interval: config.interval,
      testnet: options.testnet ?? false,
      verbose: options.verbose,
      onClient: (created) => {
        client = created;
        created.on('reconnected', onReconnected);
        if (closed) created.closeAll();
      },
      onEvent,
      onError: report,
      signal,
    }).then((handle) => {
      if (closed) handle.close();
      return handle;
    }), signal);

    if (closed) throw aborted();
    const history = new Map<string, Candle[]>();
    for (const coin of coins) {
      history.set(coin, await recentCandles(rest, coin, config.interval, config.count, signal));
      if (closed) throw aborted();
    }

    for (const coin of coins) {
      for (const c of history.get(coin) ?? []) merge(c, false);
    }
    for (const c of initialBuffer) {
      const s = series.get(c.s)!;
      const existing = s.entries.get(c.t);
      if (!existing || !stale(c, existing.candle)) merge(c, false);
    }
    initialBuffer = [];

    // Deliver the requested number of initial candles per market.
    for (const coin of coins) {
      const s = series.get(coin)!;
      const entries = orderedEntries(s);
      while (s.entries.size > config.count) {
        const first = entries.shift()!;
        s.entries.delete(first.candle.t);
        s.floor = Math.max(s.floor, first.candle.t);
      }
    }

    ready = true;
    for (const coin of coins) {
      for (const entry of orderedEntries(series.get(coin)!)) {
        if (closed) break;
        if (options.closedOnly) {
          if (settled(entry.candle)) emit(entry, 'history', true);
        } else {
          emit(entry, 'history');
        }
      }
    }

    if (!closed) {
      timer = setInterval(() => {
        if (closed || syncing || Date.now() < retryAt) return;
        if (reconnectPending || failedSync || hasDueCandles()) void synchronise(false);
      }, Math.max(10, Math.min(1000, closeDelayMs)));
      if (reconnectPending) void synchronise(false);
    }
  } catch (error) {
    close();
    throw error;
  }

  return {
    coins: [...coins],
    close,
    getCandles(coin) {
      const markets = coin === undefined ? coins : coins.filter((c) => c === coin);
      return markets.flatMap((market) =>
        orderedEntries(series.get(market)!).map((entry) =>
          normaliseCandle(entry.candle, 'history', Date.now() > entry.candle.T),
        ),
      );
    },
    sync: async () => {
      if (syncing) await syncing;
      await synchronise(true);
    },
  };
}

function csvCell(value: string | number | boolean): string {
  let text = String(value);
  if (typeof value === 'string' && ['=', '+', '@', '-', String.fromCharCode(9), String.fromCharCode(13)].includes(text[0]) && !/^@[0-9]+$/.test(text)) text = "'" + text;
  return /[",\r\n]/.test(text) ? '"' + text.replace(/"/g, '""') + '"' : text;
}

/** Export one row per market and opening time, keeping the last value received. */
export function candlesToCsv(candles: Iterable<CandleUpdate>): string {
  const unique = new Map<string, CandleUpdate>();
  for (const c of candles) unique.set(JSON.stringify([c.coin, c.i, c.t]), c);
  const rows = [[
    'coin', 'interval', 'open_time', 'close_time', 'open', 'high', 'low', 'close',
    'volume', 'trades', 'closed',
  ].join(',')];
  for (const c of unique.values()) {
    rows.push([
      c.coin,
      c.i,
      new Date(c.t).toISOString(),
      new Date(c.T).toISOString(),
      c.o, c.h, c.l, c.c, c.v, c.n, c.closed,
    ].map(csvCell).join(','));
  }
  return rows.join('\n') + '\n';
}
