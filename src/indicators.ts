import type { Candle, CandleInterval } from '@siebly/hyperliquid-api';
import {
  fetchHyperliquidCandles,
  startHyperliquidCandles,
  type CandleSource,
  type CandleStream,
  type CandleStreamOptions,
  type CandleUpdate,
  type FetchCandlesOptions,
} from './candles.js';

export const INDICATORS = ['sma', 'ema', 'rsi', 'macd', 'bollinger', 'atr', 'vwap'] as const;
export type Indicator = (typeof INDICATORS)[number];

export interface IndicatorSettings {
  /** Indicators to calculate. Default: all supported indicators. */
  indicators?: Indicator[];
  /** Period for SMA, EMA, Bollinger Bands and rolling VWAP. Default 20. */
  period?: number;
  /** Period for Wilder's RSI. Default 14. */
  rsiPeriod?: number;
  /** Period for Wilder's ATR. Default 14. */
  atrPeriod?: number;
}

export interface IndicatorValues {
  sma?: number | null;
  ema?: number | null;
  rsi?: number | null;
  macd?: {
    macd: number | null;
    signal: number | null;
    histogram: number | null;
  };
  bollinger?: {
    upper: number | null;
    middle: number | null;
    lower: number | null;
  };
  atr?: number | null;
  vwap?: number | null;
}

export interface IndicatorCrossing {
  indicator: 'sma' | 'ema' | 'macd';
  direction: 'above' | 'below';
}

export interface IndicatorUpdate extends Pick<Candle, 't' | 'T'> {
  coin: string;
  interval: CandleInterval;
  close: Candle['c'];
  source: CandleSource;
  closed: boolean;
  indicators: IndicatorValues;
  crossings: IndicatorCrossing[];
}

type Series = (number | null)[];

function integer(value: number, min: number, max: number, name: string): number {
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new TypeError(name + ' must be an integer between ' + min + ' and ' + max + '.');
  }
  return value;
}

export function parseIndicators(value: string): Indicator[] {
  const names = value.split(',').map((s) => s.trim().toLowerCase());
  if (names.length === 1 && names[0] === 'all') return [...INDICATORS];
  for (const name of names) {
    if (!(INDICATORS as readonly string[]).includes(name)) {
      throw new TypeError('Unknown indicator: ' + (name || '(empty)') + '. Use all or a list of ' + INDICATORS.join(', ') + '.');
    }
  }
  return INDICATORS.filter((i) => names.includes(i));
}

function resolveSettings(settings: IndicatorSettings): Required<IndicatorSettings> {
  const indicators = settings.indicators ?? [...INDICATORS];
  if (indicators.length === 0) throw new TypeError('At least one indicator is required.');
  for (const name of indicators) {
    if (!(INDICATORS as readonly string[]).includes(name)) {
      throw new TypeError('Unknown indicator: ' + String(name) + '.');
    }
  }
  return {
    indicators: [...new Set(indicators)],
    period: integer(settings.period ?? 20, 2, 1000, 'Indicator period'),
    rsiPeriod: integer(settings.rsiPeriod ?? 14, 2, 1000, 'RSI period'),
    atrPeriod: integer(settings.atrPeriod ?? 14, 2, 1000, 'ATR period'),
  };
}

function exponential(values: Series, period: number): Series {
  const result: Series = new Array(values.length).fill(null);
  const alpha = 2 / (period + 1);
  let seed: number[] = [];
  let previous: number | null = null;
  for (let i = 0; i < values.length; i++) {
    const value = values[i];
    if (value === null) continue;
    if (previous === null) {
      seed.push(value);
      if (seed.length === period) {
        previous = seed.reduce((a, b) => a + b, 0) / period;
        seed = [];
      }
    } else {
      previous = alpha * value + (1 - alpha) * previous;
    }
    result[i] = previous;
  }
  return result;
}

function difference(a: number | null, b: number | null): number | null {
  return a === null || b === null ? null : a - b;
}

function crossing(
  indicator: IndicatorCrossing['indicator'],
  before: number | null,
  after: number | null,
  output: IndicatorCrossing[],
): void {
  if (before === null || after === null) return;
  if (before <= 0 && after > 0) output.push({ indicator, direction: 'above' });
  if (before >= 0 && after < 0) output.push({ indicator, direction: 'below' });
}

function calculateMarket(candles: CandleUpdate[], cfg: Required<IndicatorSettings>): IndicatorUpdate[] {
  const use = new Set(cfg.indicators);
  const close = candles.map((c) => Number(c.c));
  const p = cfg.period;

  const sma: Series = candles.map(() => null);
  const deviation: Series = candles.map(() => null);
  const vwap: Series = candles.map(() => null);
  for (let i = p - 1; i < candles.length; i++) {
    if (use.has('sma') || use.has('bollinger')) {
      let sum = 0;
      for (let j = i - p + 1; j <= i; j++) sum += close[j];
      const mean = sum / p;
      sma[i] = mean;
      if (use.has('bollinger')) {
        let variance = 0;
        for (let j = i - p + 1; j <= i; j++) variance += (close[j] - mean) ** 2;
        deviation[i] = Math.sqrt(variance / p);
      }
    }
    if (use.has('vwap')) {
      let volume = 0;
      let weighted = 0;
      for (let j = i - p + 1; j <= i; j++) {
        const c = candles[j];
        const v = Number(c.v);
        volume += v;
        weighted += ((Number(c.h) + Number(c.l) + Number(c.c)) / 3) * v;
      }
      vwap[i] = volume > 0 ? weighted / volume : null;
    }
  }

  const ema = use.has('ema') ? exponential(close, p) : [];
  const fast = use.has('macd') ? exponential(close, 12) : [];
  const slow = use.has('macd') ? exponential(close, 26) : [];
  const macd = use.has('macd') ? candles.map((_, i) => difference(fast[i], slow[i])) : [];
  const signal = use.has('macd') ? exponential(macd, 9) : [];

  const rsi: Series = candles.map(() => null);
  if (use.has('rsi')) {
    const period = cfg.rsiPeriod;
    let gain = 0;
    let loss = 0;
    for (let i = 1; i < candles.length; i++) {
      const change = close[i] - close[i - 1];
      const up = Math.max(change, 0);
      const down = Math.max(-change, 0);
      if (i <= period) {
        gain += up / period;
        loss += down / period;
      } else {
        gain = (gain * (period - 1) + up) / period;
        loss = (loss * (period - 1) + down) / period;
      }
      if (i >= period) {
        rsi[i] = loss === 0 ? (gain === 0 ? 50 : 100) : 100 - 100 / (1 + gain / loss);
      }
    }
  }

  const atr: Series = candles.map(() => null);
  if (use.has('atr')) {
    const period = cfg.atrPeriod;
    let average = 0;
    for (let i = 0; i < candles.length; i++) {
      const high = Number(candles[i].h);
      const low = Number(candles[i].l);
      const range = i === 0
        ? high - low
        : Math.max(high - low, Math.abs(high - close[i - 1]), Math.abs(low - close[i - 1]));
      if (i < period) average += range / period;
      else average = (average * (period - 1) + range) / period;
      if (i >= period - 1) atr[i] = average;
    }
  }

  return candles.map((c, i) => {
    const values: IndicatorValues = {};
    const crossings: IndicatorCrossing[] = [];
    if (use.has('sma')) {
      values.sma = sma[i];
      if (i > 0) crossing('sma', difference(close[i - 1], sma[i - 1]), difference(close[i], sma[i]), crossings);
    }
    if (use.has('ema')) {
      values.ema = ema[i];
      if (i > 0) crossing('ema', difference(close[i - 1], ema[i - 1]), difference(close[i], ema[i]), crossings);
    }
    if (use.has('rsi')) values.rsi = rsi[i];
    if (use.has('macd')) {
      values.macd = { macd: macd[i], signal: signal[i], histogram: difference(macd[i], signal[i]) };
      if (i > 0) {
        crossing('macd', difference(macd[i - 1], signal[i - 1]), difference(macd[i], signal[i]), crossings);
      }
    }
    if (use.has('bollinger')) {
      const middle = sma[i];
      const sd = deviation[i];
      values.bollinger = {
        upper: middle === null || sd === null ? null : middle + 2 * sd,
        middle,
        lower: middle === null || sd === null ? null : middle - 2 * sd,
      };
    }
    if (use.has('atr')) values.atr = atr[i];
    if (use.has('vwap')) values.vwap = vwap[i];
    return {
      coin: c.coin,
      interval: c.i,
      t: c.t,
      T: c.T,
      close: c.c,
      source: c.source,
      closed: c.closed,
      indicators: values,
      crossings,
    };
  });
}

/** Calculate separate indicator series for each market and candle interval. */
export function calculateHyperliquidIndicators(
  candles: Iterable<CandleUpdate>,
  settings: IndicatorSettings = {},
): IndicatorUpdate[] {
  const cfg = resolveSettings(settings);
  const groups = new Map<string, Map<number, CandleUpdate>>();
  for (const c of candles) {
    for (const key of ['h', 'l', 'c', 'v'] as const) {
      if (c[key].trim() === '' || !Number.isFinite(Number(c[key])) || Number(c[key]) < 0) {
        throw new TypeError('Invalid candle field for indicators: ' + key);
      }
    }
    const key = JSON.stringify([c.coin, c.i]);
    let group = groups.get(key);
    if (!group) {
      group = new Map();
      groups.set(key, group);
    }
    group.set(c.t, c);
  }
  return [...groups.values()].flatMap((group) =>
    calculateMarket([...group.values()].sort((a, b) => a.t - b.t), cfg),
  );
}

export type FetchIndicatorsOptions = FetchCandlesOptions & IndicatorSettings;

/** Download candles and calculate indicators without opening a WebSocket. */
export async function fetchHyperliquidIndicators(options: FetchIndicatorsOptions & {
  closedOnly?: boolean;
}): Promise<IndicatorUpdate[]> {
  resolveSettings(options);
  const history = await fetchHyperliquidCandles({ ...options, count: options.count ?? 200 });
  const candles = options.closedOnly ? history.candles.filter((c) => c.closed) : history.candles;
  return calculateHyperliquidIndicators(candles, options);
}

export interface IndicatorStreamOptions extends Omit<CandleStreamOptions, 'onCandle'>, IndicatorSettings {
  onIndicator: (update: IndicatorUpdate) => void;
  /** Also emit initial calculations from earlier historical candles. Default false. */
  includeHistory?: boolean;
  /** Receive all initial historical indicators together before the first snapshot. */
  onHistory?: (updates: IndicatorUpdate[]) => void;
}

export interface IndicatorStream extends Omit<CandleStream, 'getCandles'> {
  getIndicators: () => IndicatorUpdate[];
}

/** Load historical candles, emit the latest indicators and continue with live updates. */
export async function startHyperliquidIndicators(options: IndicatorStreamOptions): Promise<IndicatorStream> {
  const cfg = resolveSettings(options);
  const count = integer(options.count ?? 200, 1, 5000, 'Candle count');
  const capacity = Math.min(5000, count + 1);
  const markets = new Map<string, Map<number, CandleUpdate>>();
  let initial = true;
  let stopped = false;
  const { onIndicator, includeHistory, onHistory, indicators, period, rsiPeriod, atrPeriod, ...candleOptions } = options;

  let stream: CandleStream | undefined;
  const close = () => {
    stopped = true;
    stream?.close();
  };

  const deliver = (update: IndicatorUpdate) => {
    if (!stopped && !options.signal?.aborted) onIndicator(update);
  };

  stream = await startHyperliquidCandles({
    ...candleOptions,
    count,
    onCandle(candle) {
      if (stopped) return;
      const key = JSON.stringify([candle.coin, candle.i]);
      let market = markets.get(key);
      if (!market) {
        market = new Map();
        markets.set(key, market);
      }
      market.set(candle.t, candle);
      let ordered = [...market.values()].sort((a, b) => a.t - b.t);
      if (ordered.length > capacity) {
        for (const old of ordered.slice(0, ordered.length - capacity)) market.delete(old.t);
        ordered = ordered.slice(ordered.length - capacity);
      }
      if (initial && !includeHistory) return;
      const calculated = calculateMarket(ordered, cfg);
      for (const update of calculated) {
        if (update.t < candle.t) continue;
        // Correcting an earlier candle also changes later indicator values.
        deliver(update.t === candle.t ? update : { ...update, source: candle.source });
      }
    },
  });
  if (stopped) stream.close();

  const getIndicators = () =>
    [...markets.values()].flatMap((market) =>
      calculateMarket([...market.values()].sort((a, b) => a.t - b.t), cfg),
    );

  if (initial) {
    initial = false;
    if (onHistory && !stopped && !options.signal?.aborted) {
      try {
        onHistory(getIndicators());
      } catch (error) {
        close();
        throw error;
      }
    }
    if (!includeHistory) {
      try {
        for (const market of markets.values()) {
          const ordered = [...market.values()].sort((a, b) => a.t - b.t);
          const latest = calculateMarket(ordered, cfg).at(-1);
          if (latest) deliver(latest);
        }
      } catch (error) {
        close();
        throw error;
      }
    }
  }

  return {
    coins: stream.coins,
    close,
    getIndicators,
    sync: () => stream!.sync(),
  };
}

function csvCell(value: string | number | boolean | null | undefined): string {
  if (value === null || value === undefined) return '';
  let text = String(value);
  // Negative numbers are valid indicator values, for example MACD.
  if (typeof value === 'string' && ['=', '+', '@', '-', '\t', '\r'].includes(text[0])) {
    text = "'" + text;
  }
  return /[",\r\n]/.test(text) ? '"' + text.replace(/"/g, '""') + '"' : text;
}

/** Export the latest indicator calculation for each market and candle. */
export function indicatorsToCsv(updates: Iterable<IndicatorUpdate>): string {
  const unique = new Map<string, IndicatorUpdate>();
  for (const u of updates) unique.set(JSON.stringify([u.coin, u.interval, u.t]), u);
  const rows = [[
    'coin', 'interval', 'open_time', 'close_time', 'close', 'closed',
    'sma', 'ema', 'rsi', 'macd', 'macd_signal', 'macd_histogram',
    'bollinger_upper', 'bollinger_middle', 'bollinger_lower', 'atr', 'vwap', 'crossings',
  ].join(',')];
  for (const u of unique.values()) {
    const v = u.indicators;
    rows.push([
      u.coin, u.interval, new Date(u.t).toISOString(), new Date(u.T).toISOString(),
      u.close, u.closed, v.sma, v.ema, v.rsi,
      v.macd?.macd, v.macd?.signal, v.macd?.histogram,
      v.bollinger?.upper, v.bollinger?.middle, v.bollinger?.lower,
      v.atr, v.vwap,
      u.crossings.map((c) => c.indicator + ':' + c.direction).join(';'),
    ].map(csvCell).join(','));
  }
  return rows.join('\n') + '\n';
}
