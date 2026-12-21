import assert from 'node:assert/strict';
import test from 'node:test';
import {
  buildSubscriptions,
  isCandleInterval,
  isStreamChannel,
  startHyperliquidStream,
  type WebsocketMessageEvent,
} from '../src/index.js';
import { CliUsageError, formatEvent, parseCliArgs } from '../src/cli.js';

test('buildSubscriptions deduplicates coins/channels and emits allMids once', () => {
  const subs = buildSubscriptions(
    ['btc', ' BTC ', 'eth', ''],
    ['bbo', 'allMids', 'bbo', 'candle'],
    { fastL2: false, interval: '5m' },
  );

  assert.deepEqual(subs, [
    { type: 'allMids' },
    { type: 'bbo', coin: 'BTC' },
    { type: 'candle', coin: 'BTC', interval: '5m' },
    { type: 'bbo', coin: 'ETH' },
    { type: 'candle', coin: 'ETH', interval: '5m' },
  ]);
});

test('buildSubscriptions preserves legacy boolean fastL2 argument', () => {
  const subs = buildSubscriptions(['HYPE'], ['l2Book'], false);
  assert.deepEqual(subs, [{ type: 'l2Book', coin: 'HYPE', fast: false }]);
});

test('parseCliArgs supports defaults, --flag=value, candle interval, and duration', () => {
  const defaults = parseCliArgs([]);
  assert.deepEqual(defaults.coins, ['BTC', 'ETH', 'SOL']);
  assert.deepEqual(defaults.channels, ['bbo', 'trades']);
  assert.equal(defaults.interval, '1m');
  assert.equal(defaults.durationMs, 0);
  assert.equal(defaults.fastL2, true);

  const custom = parseCliArgs([
    '--coins=btc,hype,BTC',
    '--channels=candle,allMids',
    '--interval=15m',
    '--duration=2.5',
    '--limit=10',
    '--no-fast',
    '--testnet',
    '--json',
  ]);
  assert.deepEqual(custom.coins, ['BTC', 'HYPE']);
  assert.deepEqual(custom.channels, ['candle', 'allMids']);
  assert.equal(custom.interval, '15m');
  assert.equal(custom.durationMs, 2500);
  assert.equal(custom.limit, 10);
  assert.equal(custom.fastL2, false);
  assert.equal(custom.testnet, true);
  assert.equal(custom.json, true);
});

test('parseCliArgs rejects invalid channels, intervals, limits, durations, and flags', () => {
  assert.throws(() => parseCliArgs(['--channels', 'unknown']), CliUsageError);
  assert.throws(() => parseCliArgs(['--interval', '2m']), CliUsageError);
  assert.throws(() => parseCliArgs(['--limit', '-1']), CliUsageError);
  assert.throws(() => parseCliArgs(['--duration', '0']), CliUsageError);
  assert.throws(() => parseCliArgs(['--coins', ' , ']), CliUsageError);
  assert.throws(() => parseCliArgs(['--bogus']), CliUsageError);
});

test('formatEvent formats bbo, candle, and allMids payloads cleanly', () => {
  const bboEvent: WebsocketMessageEvent = {
    wsKey: 'public',
    channel: 'bbo',
    data: {
      coin: 'BTC',
      time: 1766268304401,
      bbo: [
        { px: '100000', sz: '1.5', n: 2 },
        { px: '100010', sz: '2.0', n: 3 },
      ],
    },
  };
  const bboLine = formatEvent(bboEvent);
  assert.match(bboLine, /BBO\s+BTC\s+bid=100000 \(1\.5\)\s+ask=100010 \(2\.0\)\s+spread=1\.00 bps/);

  const candleEvent: WebsocketMessageEvent = {
    wsKey: 'public',
    channel: 'candle',
    data: {
      t: 1766268300000,
      T: 1766268359999,
      s: 'ETH',
      i: '1m',
      o: '3000',
      h: '3010',
      l: '2995',
      c: '3005',
      v: '42.5',
      n: 18,
    },
  };
  const candleLine = formatEvent(candleEvent);
  assert.match(candleLine, /KLINE ETH\s+1m\s+o=3000\s+h=3010\s+l=2995\s+c=3005\s+v=42\.5/);

  const midsEvent: WebsocketMessageEvent = {
    wsKey: 'public',
    channel: 'allMids',
    data: {
      mids: { BTC: '100005', ETH: '3005', SOL: '185.2' },
    },
  };
  const midsLine = formatEvent(midsEvent, ['BTC', 'SOL']);
  assert.match(midsLine, /MIDS total=3\s+BTC=100005\s+SOL=185\.2/);
});

test('type guards validate channels and candle intervals', () => {
  assert.equal(isStreamChannel('candle'), true);
  assert.equal(isStreamChannel('allMids'), true);
  assert.equal(isStreamChannel('invalid'), false);
  assert.equal(isCandleInterval('1m'), true);
  assert.equal(isCandleInterval('1M'), true);
  assert.equal(isCandleInterval('99m'), false);
});

test('startHyperliquidStream rejects immediately if AbortSignal is already aborted', async () => {
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(
    () =>
      startHyperliquidStream({
        coins: ['BTC'],
        channels: ['bbo'],
        signal: controller.signal,
        onEvent: () => {},
      }),
    /aborted/i,
  );
});
