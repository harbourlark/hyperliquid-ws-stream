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

test('downloads canonical market candles in chronological order and exports unique CSV rows', async () => {
  const t = current();
  const f = fixture([
    candle(t, 2, '102', '@107'),
    candle(t - 120_000, 1, '100', '@107'),
    candle(t - 60_000, 1, '101', '@107'),
  ]);
  const result = await fetchHyperliquidCandles({
    coins: ['HYPE/USDC', '@107'], count: 2, restClient: f.restClient,
  });
  assert.deepEqual(result.coins, ['@107']);
  assert.deepEqual(result.candles.map((c) => c.t), [t - 60_000, t]);
  assert.equal(result.candles[0].closed, true);
  assert.equal(result.candles[1].closed, false);

  const updated: CandleUpdate = { ...result.candles[1], c: '105', source: 'live' };
  const quoted: CandleUpdate = { ...result.candles[0], coin: '=SUM(1,2)' };
  const csv = candlesToCsv([...result.candles, updated, quoted]);
  const rows = csv.trim().split('\n');
  assert.equal(rows.length, 4);
  assert.equal(rows[0], 'coin,interval,open_time,close_time,open,high,low,close,volume,trades,closed');
  assert.match(rows[2], /,105,/);
  assert.ok(rows[3].includes("'=SUM(1,2)"));
  await assert.rejects(fetchHyperliquidCandles({ coins: ['BTC'], count: 0, restClient: f.restClient }), TypeError);
  await assert.rejects(fetchHyperliquidCandles({ coins: [], restClient: f.restClient }), TypeError);
});

test('merges buffered live candles, suppresses duplicates and recovers missed candles after reconnecting', async () => {
  const t = current();
  const f = fixture([candle(t - 120_000), candle(t - 60_000, 2, '101'), candle(t, 2, '102')]);
  const output: CandleUpdate[] = [];
  const errors: unknown[] = [];
  f.duringHistory(() => f.live(candle(t, 4, '104')));
  const controller = new AbortController();
  const stream = await startHyperliquidCandles({
    coins: ['BTC'], count: 2, restClient: f.restClient, startStream: f.startStream,
    signal: controller.signal, onCandle: (c) => output.push(c), onError: (e) => errors.push(e),
  });
  assert.deepEqual(output.map((c) => [c.t, c.c, c.source]), [
    [t - 60_000, '101', 'history'],
    [t, '104', 'history'],
  ]);
  f.live(candle(t, 4, '104'));
  f.live(candle(t, 5, '105', 'ETH'));
  assert.equal(output.length, 2);
  f.live(candle(t, 5, '105'));
  assert.equal(output[2].source, 'live');

  // An older REST snapshot must not replace a newer live candle.
  f.emitter.emit('reconnected');
  await stream.sync();
  assert.equal(stream.getCandles('BTC').at(-1)?.c, '105');

  f.duringHistory(() => f.live(candle(t, 6, '106')));
  f.setData([candle(t - 60_000, 3, '103'), candle(t, 5, '105')]);
  f.emitter.emit('reconnected');
  await delay(10);
  assert.ok(output.some((c) => c.t === t - 60_000 && c.c === '103' && c.source === 'recovery'));
  assert.equal(stream.getCandles('BTC').at(-1)?.c, '106');

  f.failNext();
  await assert.rejects(stream.sync(), /REST unavailable/);
  await stream.sync();
  controller.abort();
  assert.equal(f.isClosed(), true);
  assert.equal(f.emitter.listenerCount('reconnected'), 0);
  const count = output.length;
  f.live(candle(t, 7, '107'));
  assert.equal(output.length, count);
  assert.deepEqual(errors, []);
});

test('delivers completed candles once using final REST values', async () => {
  const now = Date.now();
  const previous = candle(current() - 120_000);
  const ending: Candle = { ...candle(current() - 60_000), T: now + 40 };
  const f = fixture([previous, ending]);
  const output: CandleUpdate[] = [];
  const stream = await startHyperliquidCandles({
    coins: ['BTC'], count: 2, closedOnly: true, closeDelayMs: 10,
    restClient: f.restClient, startStream: f.startStream,
    onCandle: (c) => output.push(c),
  });
  try {
    assert.deepEqual(output.map((c) => c.t), [previous.t]);
    f.live({ ...ending, n: 2, v: '2', c: '102' });
    assert.equal(output.length, 1);
    f.setData([previous, { ...ending, n: 3, v: '3', c: '103' }]);
    await delay(100);
    assert.equal(output.length, 2);
    assert.equal(output[1].c, '103');
    assert.equal(output[1].closed, true);
    await stream.sync();
    assert.equal(output.length, 2);
  } finally {
    stream.close();
  }
});

test('closes the WebSocket when initial candle download fails and fetches older sparse candles', async () => {
  const t = current();
  const f = fixture([candle(t)]);
  f.failNext();
  await assert.rejects(startHyperliquidCandles({
    coins: ['BTC'], count: 1, restClient: f.restClient,
    startStream: f.startStream, onCandle: () => {},
  }), /REST unavailable/);
  assert.equal(f.isClosed(), true);

  const sparse = fixture([candle(t - 10 * 60_000), candle(t)]);
  const result = await fetchHyperliquidCandles({ coins: ['BTC'], count: 2, restClient: sparse.restClient });
  assert.deepEqual(result.candles.map((c) => c.t), [t - 10 * 60_000, t]);
  assert.equal(sparse.requests.length, 2);
});

test('parses candle backfill options and rejects incompatible modes', () => {
  const args = parseCliArgs([
    '--backfill', '100', '--coins', 'BTC', '--interval', '1h',
    '--closed-candles', '--csv', 'btc.csv',
  ]);
  assert.deepEqual(args.channels, ['candle']);
  assert.equal(args.backfill, 100);
  assert.equal(args.closedCandles, true);
  assert.equal(args.csv, 'btc.csv');
  for (const argv of [
    ['--backfill', '0'], ['--backfill', '5001'], ['--backfill', '1.5'],
    ['--csv', 'x.csv'], ['--history-only'],
    ['--backfill', '2', '--channels', 'trades'],
    ['--backfill', '2', '--replay', 'x.ndjson'],
    ['--backfill', '2', '--record', 'x.ndjson'],
    ['--backfill', '2', '--history-only', '--serve', '8080'],
  ]) {
    assert.throws(() => parseCliArgs(argv), CliUsageError);
  }
});
