import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import type { Candle, GetCandlesRequest, WebsocketClient } from '@siebly/hyperliquid-api';
import {
  candlesToCsv,
  fetchHyperliquidCandles,
  startHyperliquidCandles,
  type CandleRestClient,
  type CandleUpdate,
  type StreamOptions,
} from '../src/index.js';
import { CliUsageError, parseCliArgs } from '../src/cli.js';

const current = (): number => Math.floor(Date.now() / 60_000) * 60_000;

function candle(t: number, n = 1, close = '100', s = 'BTC'): Candle {
  return {
    t, T: t + 59_999, s, i: '1m',
    o: '100', h: '120', l: '90', c: close, v: String(n), n,
  };
}

function fixture(initial: Candle[]) {
  let data = initial;
  const requests: GetCandlesRequest[] = [];
  const emitter = new EventEmitter();
  let streamOptions: StreamOptions | undefined;
  let closed = false;
  let failNext = false;
  let duringHistory: (() => void) | undefined;

  const restClient: CandleRestClient = {
    nameToCoin: async (name) => name === 'HYPE/USDC' ? '@107' : name,
    getCandles: async (request) => {
      requests.push(request);
      if (failNext) {
        failNext = false;
        throw new Error('REST unavailable');
      }
      const snapshot = data
        .filter((c) => c.s === request.coin && c.i === request.interval &&
          c.T >= request.startTime && c.t <= (request.endTime ?? Date.now()))
        .map((c) => ({ ...c }));
      if (duringHistory) {
        const callback = duringHistory;
        duringHistory = undefined;
        callback();
      }
      return snapshot;
    },
  };
  const client = Object.assign(emitter, { closeAll: () => { closed = true; } }) as unknown as WebsocketClient;
  return {
    restClient,
    requests,
    emitter,
    setData: (next: Candle[]) => { data = next; },
    failNext: () => { failNext = true; },
    duringHistory: (callback: () => void) => { duringHistory = callback; },
    isClosed: () => closed,
    live: (c: Candle) => {
      streamOptions!.onEvent({ channel: 'candle', data: c, wsKey: 'public' } as Parameters<StreamOptions['onEvent']>[0]);
    },
    startStream: async (options: StreamOptions) => {
      streamOptions = options;
      options.onClient?.(client);
      options.signal?.addEventListener('abort', () => { closed = true; }, { once: true });
      return { close: () => { closed = true; }, client, coins: options.coins };
    },
  };
}


import {
  calculateHyperliquidIndicators,
  fetchHyperliquidIndicators,
  indicatorsToCsv,
  startHyperliquidIndicators,
  type IndicatorUpdate,
} from '../src/index.js';

function series(prices: number[], coin = 'BTC'): CandleUpdate[] {
  const t = current();
  return prices.map((p, i) => ({
    ...candle(t - (prices.length - 1 - i) * 60_000, 1, String(p), coin),
    coin,
    v: String(i + 1),
    source: 'history',
    closed: i < prices.length - 1,
  }));
}

test('calculates moving averages, oscillators, volatility and rolling VWAP separately per market', () => {
  const rising = series(Array.from({ length: 50 }, (_, i) => 100 + i));
  const flat = series(Array.from({ length: 50 }, () => 100), 'ETH');
  const result = calculateHyperliquidIndicators([...rising, ...flat], { period: 3 });
  assert.equal(result.length, 100);
  assert.equal(result[1].indicators.sma, null);
  assert.equal(result[2].indicators.sma, 101);
  assert.equal(result[2].indicators.ema, 101);
  assert.equal(result[3].indicators.ema, 102);
  assert.equal(result[13].indicators.rsi, null);
  assert.equal(result[14].indicators.rsi, 100);
  assert.equal(result[49].indicators.rsi, 100);
  assert.equal(result[24].indicators.macd?.macd, null);
  assert.equal(result[32].indicators.macd?.signal, null);
  assert.ok(result[33].indicators.macd?.signal !== null);
  assert.ok(result[49].indicators.macd!.macd! > 0);
  assert.equal(result[99].indicators.rsi, 50);
  assert.equal(result[99].indicators.macd?.macd, 0);
  assert.deepEqual(result[99].indicators.bollinger, { upper: 100, middle: 100, lower: 100 });
  assert.ok(Math.abs(result[99].indicators.atr! - 30) < 1e-8);
  const last = rising.slice(-3);
  const expected = last.reduce((sum, c) => sum + ((120 + 90 + Number(c.c)) / 3) * Number(c.v), 0) /
    last.reduce((sum, c) => sum + Number(c.v), 0);
  assert.ok(Math.abs(result[49].indicators.vwap! - expected) < 1e-8);

  const falling = calculateHyperliquidIndicators(series(Array.from({ length: 50 }, (_, i) => 120 - i)), {
    indicators: ['rsi', 'macd'],
  });
  assert.equal(falling.at(-1)?.indicators.rsi, 0);
  assert.equal(falling.at(-1)?.indicators.sma, undefined);
  const macd = falling.at(-1)!.indicators.macd!.macd!;
  assert.ok(macd < 0);
  assert.ok(indicatorsToCsv(falling).includes(',' + macd + ','));

  const crosses = calculateHyperliquidIndicators(series([100, 100, 100, 110, 90]), {
    indicators: ['sma'], period: 3,
  });
  assert.deepEqual(crosses[3].crossings, [{ indicator: 'sma', direction: 'above' }]);
  assert.deepEqual(crosses[4].crossings, [{ indicator: 'sma', direction: 'below' }]);
  assert.throws(() => calculateHyperliquidIndicators(rising, { period: 1 }), TypeError);
  assert.throws(() => calculateHyperliquidIndicators(rising, { indicators: [] }), TypeError);
});

test('streams indicator snapshots and recalculates corrected candles without duplicating updates', async () => {
  const data = series([100, 102, 104, 106]);
  const f = fixture(data);
  const output: IndicatorUpdate[] = [];
  const initial: IndicatorUpdate[] = [];
  const errors: unknown[] = [];
  const stream = await startHyperliquidIndicators({
    coins: ['BTC'], count: 4, period: 3, indicators: ['sma', 'rsi'],
    restClient: f.restClient, startStream: f.startStream,
    onHistory: (updates) => initial.push(...updates),
    onIndicator: (u) => output.push(u),
    onError: (e) => errors.push(e),
  });
  try {
    assert.equal(initial.length, 4);
    assert.equal(output.length, 1);
    assert.equal(output[0].indicators.sma, 104);

    f.live({ ...data[3], c: '109', n: 2, v: '4' });
    assert.equal(output.length, 2);
    assert.equal(output[1].indicators.sma, 105);
    f.live({ ...data[3], c: '109', n: 2, v: '4' });
    assert.equal(output.length, 2);

    f.live({ ...data[1], c: '108', n: 3, v: '3' });
    assert.deepEqual(output.slice(2).map((u) => u.t), [data[1].t, data[2].t, data[3].t]);
    assert.equal(stream.getIndicators().at(-1)?.indicators.sma, 107);
  } finally {
    stream.close();
  }
  const before = output.length;
  f.live({ ...data[3], c: '110', n: 9, v: '9' });
  assert.equal(output.length, before);
  assert.deepEqual(errors, []);

  const history = await fetchHyperliquidIndicators({
    coins: ['BTC'], count: 4, closedOnly: true, restClient: f.restClient, indicators: ['rsi'],
  });
  assert.equal(history.length, 3);
});

test('parses indicator options and preserves existing backfill requirements', () => {
  const args = parseCliArgs(['--indicators', 'rsi,macd', '--indicator-period', '10', '--history-only', '--csv', 'i.csv']);
  assert.deepEqual(args.indicators, ['rsi', 'macd']);
  assert.equal(args.indicatorPeriod, 10);
  assert.equal(args.backfill, 200);
  assert.deepEqual(args.channels, ['candle']);
  assert.equal(parseCliArgs(['--indicators', 'all', '--backfill', '300']).indicators?.length, 7);
  for (const argv of [
    ['--indicators', 'unknown'], ['--indicators', 'rsi,'], ['--indicator-period', '10'],
    ['--indicators', 'all', '--indicator-period', '1'],
    ['--indicators', 'all', '--channels', 'trades'],
    ['--indicators', 'all', '--record', 'x.ndjson'],
  ]) assert.throws(() => parseCliArgs(argv), CliUsageError);
});
