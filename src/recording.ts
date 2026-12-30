import { closeSync, createReadStream, existsSync, openSync, writeSync } from 'node:fs';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { createGunzip, gzipSync } from 'node:zlib';
import type { Trade, WebsocketMessageEvent } from '@siebly/hyperliquid-api';

export interface TradeFilterOptions {
  /** Minimum trade value, calculated as price multiplied by size. */
  minTradeNotional?: number;
  /** Keep only public trades where the taker bought or sold. */
  tradeSide?: 'buy' | 'sell';
  /** Drop repeated public trades, identified by market, time and trade ID. */
  dedupeTrades?: boolean;
}

export interface TradeFilter {
  /** Returns null when every trade in a trades event was filtered out. */
  filter<T extends { channel: string; data: unknown }>(event: T): T | null;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}

function isTrade(value: unknown): value is Trade {
  return (
    isObject(value) &&
    typeof value.coin === 'string' &&
    typeof value.px === 'string' &&
    typeof value.sz === 'string' &&
    (value.side === 'A' || value.side === 'B') &&
    typeof value.time === 'number' &&
    typeof value.tid === 'number'
  );
}

function hasValidFilters(options: TradeFilterOptions): void {
  if (
    options.minTradeNotional !== undefined &&
    (!Number.isFinite(options.minTradeNotional) || options.minTradeNotional < 0)
  ) {
    throw new TypeError('Minimum trade notional must be zero or a positive number.');
  }
  if (
    options.tradeSide !== undefined &&
    options.tradeSide !== 'buy' &&
    options.tradeSide !== 'sell'
  ) {
    throw new TypeError('Trade side must be buy or sell.');
  }
}

/**
 * Create a stateful filter for live or recorded events.
 * Events on channels other than public trades pass through unchanged.
 */
export function createTradeFilter(options: TradeFilterOptions = {}): TradeFilter {
  hasValidFilters(options);
  const seen = new Set<string>();
  const enabled =
    options.minTradeNotional !== undefined ||
    options.tradeSide !== undefined ||
    options.dedupeTrades === true;

  return {
    filter<T extends { channel: string; data: unknown }>(event: T): T | null {
      if (!enabled || event.channel !== 'trades') return event;
      if (!Array.isArray(event.data)) {
        throw new TypeError('Invalid trades event.');
      }
      const trades: Trade[] = [];
      for (const trade of event.data) {
        if (!isTrade(trade)) throw new TypeError('Invalid trade in trades event.');
        if (options.dedupeTrades) {
          const key = JSON.stringify([trade.coin, trade.time, trade.tid]);
          if (seen.has(key)) continue;
          seen.add(key);
          if (seen.size > 20_000) {
            const first = seen.values().next().value;
            if (first !== undefined) seen.delete(first);
          }
        }
        if (
          options.minTradeNotional !== undefined &&
          !(Number(trade.px) * Number(trade.sz) >= options.minTradeNotional)
        ) {
          continue;
        }
        if (
          options.tradeSide !== undefined &&
          trade.side !== (options.tradeSide === 'buy' ? 'B' : 'A')
        ) {
          continue;
        }
        trades.push(trade);
      }
      if (trades.length === 0) return null;
      return { ...event, data: trades };
    },
  };
}

export interface RecordedStreamEvent {
  ts: number;
  channel: string;
  data: unknown;
}

export interface StreamRecorderOptions {
  /** Start a new numbered file before a file would exceed this size. */
  maxBytes?: number;
}

export interface StreamRecorder {
  write(event: Pick<WebsocketMessageEvent, 'channel' | 'data'>, ts?: number): void;
  close(): void;
  readonly files: readonly string[];
}

function rotatedName(file: string, index: number): string {
  if (index === 0) return file;
  const slash = Math.max(file.lastIndexOf('/'), file.lastIndexOf('\\'));
  const dot = file.lastIndexOf('.');
  if (dot <= slash) return file + '.' + index;
  return file.slice(0, dot) + '.' + index + file.slice(dot);
}

/** Record stream events without overwriting existing files. Names ending in .gz use gzip. */
export function createStreamRecorder(
  file: string,
  options: StreamRecorderOptions = {},
): StreamRecorder {
  if (!file) throw new TypeError('Recording file must not be empty.');
  const maxBytes = options.maxBytes;
  if (maxBytes !== undefined && (!Number.isFinite(maxBytes) || maxBytes <= 0)) {
    throw new TypeError('Maximum recording size must be a positive number.');
  }
  const compressed = file.endsWith('.gz');
  let fd = openSync(file, 'wx', 0o600);
  let current = file;
  let bytes = 0;
  let closed = false;
  const files = [file];

  function writeBuffer(buffer: Buffer): void {
    let offset = 0;
    while (offset < buffer.length) {
      offset += writeSync(fd, buffer, offset, buffer.length - offset);
    }
    bytes += buffer.length;
  }

  return {
    files,
    write(event, ts = Date.now()) {
      if (closed) throw new Error('Stream recorder is closed.');
      // Serialise first so unsupported values do not leave a partial recording entry.
      const line = Buffer.from(
        JSON.stringify({ ts, channel: event.channel, data: event.data }) + '\n',
      );
      const buffer = compressed ? gzipSync(line) : line;
      if (maxBytes !== undefined && bytes > 0 && bytes + buffer.length > maxBytes) {
        const next = rotatedName(file, files.length);
        if (existsSync(next)) {
          throw new Error('Recording file already exists: ' + next);
        }
        const nextFd = openSync(next, 'wx', 0o600);
        closeSync(fd);
        fd = nextFd;
        current = next;
        bytes = 0;
        files.push(current);
      }
      writeBuffer(buffer);
    },
    close() {
      if (closed) return;
      closed = true;
      closeSync(fd);
    },
  };
}

export interface ReplayOptions {
  /** 0 replays immediately; 1 preserves recorded timing; 2 replays twice as fast. */
  speed?: number;
  /** Maximum pause between events, in milliseconds. */
  maxDelayMs?: number;
  signal?: AbortSignal;
  channels?: readonly string[];
  coins?: readonly string[];
  /** Skip malformed lines instead of throwing an error with the line number. */
  onInvalidLine?: (error: Error) => void;
}

function filterMarket(event: RecordedStreamEvent, coins: ReadonlySet<string>): RecordedStreamEvent | null {
  if (coins.size === 0) return event;
  const matches = (coin: string) => coins.has(coin.toUpperCase());
  const data = event.data;
  if (event.channel === 'trades' && Array.isArray(data)) {
    const trades = data.filter(
      (trade: unknown) => isObject(trade) && typeof trade.coin === 'string' && matches(trade.coin),
    );
    return trades.length ? { ...event, data: trades } : null;
  }
  if (!isObject(data)) return null;
  if (
    event.channel === 'bbo' ||
    event.channel === 'l2Book' ||
    event.channel === 'activeAssetCtx' ||
    event.channel === 'activeSpotAssetCtx'
  ) {
    return typeof data.coin === 'string' && matches(data.coin) ? event : null;
  }
  if (event.channel === 'candle') {
    return typeof data.s === 'string' && matches(data.s) ? event : null;
  }
  if (event.channel === 'allMids' && isObject(data.mids)) {
    const mids = Object.fromEntries(
      Object.entries(data.mids).filter(([coin]) => matches(coin)),
    );
    return Object.keys(mids).length ? { ...event, data: { ...data, mids } } : null;
  }
  // Account events describe a whole account and remain unchanged.
  return event;
}

/** Read NDJSON or gzip recordings sequentially, including earlier hl-stream --json captures. */
export async function* readRecordedStream(
  files: string | readonly string[],
  options: ReplayOptions = {},
): AsyncGenerator<RecordedStreamEvent, void, void> {
  const speed = options.speed ?? 0;
  if (!Number.isFinite(speed) || speed < 0) {
    throw new TypeError('Replay speed must be zero or a positive number.');
  }
  if (
    options.maxDelayMs !== undefined &&
    (!Number.isFinite(options.maxDelayMs) || options.maxDelayMs < 0)
  ) {
    throw new TypeError('Maximum replay delay must be zero or a positive number.');
  }
  const channels = new Set(options.channels ?? []);
  const coins = new Set((options.coins ?? []).map((coin) => coin.toUpperCase()));
  let previous: number | undefined;

  for (const file of typeof files === 'string' ? [files] : files) {
    if (options.signal?.aborted) return;
    const input = createReadStream(file);
    const compressed = file.endsWith('.gz');
    const source = compressed ? input.pipe(createGunzip()) : input;
    if (compressed) input.on('error', (error) => source.destroy(error));
    const lines = createInterface({ input: source, crlfDelay: Infinity });
    let number = 0;
    try {
      for await (const line of lines) {
        number++;
        if (options.signal?.aborted) return;
        if (!line.trim()) continue;
        let event: RecordedStreamEvent;
        try {
          const parsed: unknown = JSON.parse(line);
          if (
            !isObject(parsed) ||
            typeof parsed.ts !== 'number' ||
            !Number.isFinite(parsed.ts) ||
            Math.abs(parsed.ts) > 8.64e15 ||
            typeof parsed.channel !== 'string' ||
            parsed.data === undefined
          ) {
            throw new Error('Expected an object with ts, channel and data.');
          }
          event = { ts: parsed.ts, channel: parsed.channel, data: parsed.data };
        } catch (error) {
          const invalid = new Error(
            file + ':' + number + ': ' + (error instanceof Error ? error.message : String(error)),
          );
          if (!options.onInvalidLine) throw invalid;
          options.onInvalidLine(invalid);
          continue;
        }
        const channelMatches =
          channels.size === 0 ||
          channels.has(event.channel) ||
          (event.channel === 'activeSpotAssetCtx' && channels.has('activeAssetCtx'));
        if (!channelMatches) continue;
        const selected = filterMarket(event, coins);
        if (!selected) continue;
        if (speed > 0 && previous !== undefined) {
          let wait = Math.max(0, selected.ts - previous) / speed;
          if (options.maxDelayMs !== undefined) wait = Math.min(wait, options.maxDelayMs);
          // Split long waits because Node.js timers overflow above 2^31-1 ms.
          while (wait > 0) {
            const part = Math.min(wait, 2_147_483_647);
            try {
              await delay(part, undefined, { signal: options.signal });
            } catch (error) {
              if (options.signal?.aborted) return;
              throw error;
            }
            wait -= part;
          }
        }
        if (options.signal?.aborted) return;
        previous = selected.ts;
        yield selected;
      }
    } finally {
      lines.close();
      source.destroy();
      input.destroy();
    }
  }
}
