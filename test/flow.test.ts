import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { dirname } from 'node:path';
import test from 'node:test';
import type { Trade } from '@siebly/hyperliquid-api';
import { createStreamRecorder, createTradeAggregator, parseAggregationWindow } from '../src/index.js';
import { CliUsageError, parseCliArgs } from '../src/cli.js';

const trade = (coin: string, time: number, tid: number, px: number, sz: number, side: 'A' | 'B' = 'B'): Trade => ({
  coin, time, tid, px: String(px), sz: String(sz), side,
  hash: '0x1', users: ['0xa', '0xb'],
});

test('aggregates Hyperliquid trades into price, VWAP and order-flow windows', () => {
  const a = createTradeAggregator({ windowMs: 5000 });
  const first = trade('BTC', 1000, 1, 100, 2);
  const second = trade('BTC', 2000, 2, 110, 1, 'A');
  assert.deepEqual(a.add({ channel: 'trades', data: [second, first] }), []);
  assert.deepEqual(a.add({ channel: 'trades', data: [first] }), []);
  assert.deepEqual(a.add({ channel: 'bbo', data: {} }), []);
  a.add({ channel: 'trades', data: [trade('xyz:TSLA', 3000, 3, 200, 3)] });
  const [bar] = a.add({ channel: 'trades', data: [trade('BTC', 6000, 4, 120, 4, 'A')] });
  assert.equal(bar.coin, 'BTC');
  assert.equal(bar.startTime, 0);
  assert.equal(bar.endTime, 5000);
  assert.equal(bar.open, 100);
  assert.equal(bar.high, 110);
  assert.equal(bar.low, 100);
  assert.equal(bar.close, 110);
  assert.equal(bar.volume, 3);
  assert.equal(bar.notional, 310);
  assert.equal(bar.vwap, 310 / 3);
  assert.equal(bar.trades, 2);
  assert.equal(bar.deltaVolume, 1);
  assert.equal(bar.partial, false);

  const late = a.add({ channel: 'trades', data: [trade('BTC', 4000, 5, 105, 1)] });
  assert.equal(late[0].late, true);
  assert.equal(late[0].cumulativeDeltaVolume, 2);

  const expired = a.expire(6000);
  assert.deepEqual(expired.map((b) => b.coin), ['xyz:TSLA']);
  const remaining = a.flush();
  assert.equal(remaining.length, 1);
  assert.equal(remaining[0].partial, true);
  assert.equal(remaining[0].cumulativeDeltaVolume, -2);
  assert.deepEqual(a.flush(), []);
  assert.throws(() => a.add({ channel: 'trades', data: [{}] }), /Invalid trades/);
});

test('validates trade aggregation CLI options', () => {
  assert.equal(parseAggregationWindow('5s'), 5000);
  assert.equal(parseAggregationWindow('1h'), 3_600_000);
  assert.deepEqual(parseCliArgs(['--aggregate-trades', '1m']).channels, ['trades']);
  for (const args of [
    ['--aggregate-trades'], ['--aggregate-trades', '0s'], ['--aggregate-trades', '25h'],
    ['--aggregate-trades', '1m', '--channels', 'bbo'],
  ]) assert.throws(() => parseCliArgs(args), CliUsageError);
});

test('replays compressed recordings as aggregated trade flow', () => {
  const dir = mkdtempSync(join(tmpdir(), 'hl-flow-'));
  try {
    const file = join(dir, 'capture.ndjson.gz');
    const recorder = createStreamRecorder(file);
    recorder.write({ channel: 'bbo', data: {} } as Parameters<typeof recorder.write>[0], 1000);
    recorder.write({
      channel: 'trades',
      data: [
        trade('BTC', 1000, 1, 100, 2),
        trade('BTC', 2000, 2, 110, 1, 'A'),
        trade('ETH', 2000, 3, 50, 10),
        trade('BTC', 6000, 4, 120, 1),
      ],
    } as Parameters<typeof recorder.write>[0], 6000);
    recorder.close();
    const run = (extra: string[]) => spawnSync(process.execPath, [
      join(dirname(fileURLToPath(import.meta.url)), '../src/cli.js'), '--replay', file, '--aggregate-trades', '5s', ...extra,
    ], { encoding: 'utf8' });
    const result = run(['--coins', 'BTC', '--json']);
    assert.equal(result.status, 0, result.stderr);
    const events = result.stdout.trim().split('\n').map((line) => JSON.parse(line));
    assert.equal(events.length, 2);
    assert.equal(events[0].channel, 'tradeFlow');
    assert.equal(events[0].data.volume, 3);
    assert.equal(events[1].data.partial, true);
    const limited = run(['--limit', '1', '--json']);
    assert.equal(limited.status, 0, limited.stderr);
    assert.equal(limited.stdout.trim().split('\n').length, 1);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
