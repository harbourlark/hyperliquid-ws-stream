import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { appendFileSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { Trade } from '@siebly/hyperliquid-api';
import {
  createStreamRecorder,
  createTradeFilter,
  readRecordedStream,
  type RecordedStreamEvent,
  type WebsocketMessageEvent,
} from '../src/index.js';
import { CliUsageError, parseCliArgs } from '../src/cli.js';

const buy: Trade = {
  coin: 'BTC', side: 'B', px: '100', sz: '2', time: 1000, tid: 1,
  hash: '0x1', users: ['0xa', '0xb'],
};
const sell: Trade = { ...buy, side: 'A', sz: '0.5', tid: 2 };
const eth: Trade = { ...buy, coin: 'ETH', tid: 3 };

async function collect(file: string | string[], options: Parameters<typeof readRecordedStream>[1] = {}) {
  const events: RecordedStreamEvent[] = [];
  for await (const event of readRecordedStream(file, options)) events.push(event);
  return events;
}

test('records, rotates and replays plain and compressed streams', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'hl-recording-'));
  try {
    for (const name of ['capture.ndjson', 'capture.gz']) {
      const recorder = createStreamRecorder(join(dir, name), { maxBytes: 1 });
      const events: WebsocketMessageEvent[] = [
        { channel: 'trades', data: [buy, sell, eth], wsKey: 'public' },
        { channel: 'allMids', data: { mids: { BTC: '100', ETH: '50' } }, wsKey: 'public' },
        { channel: 'trades', data: [eth], wsKey: 'public' },
      ];
      events.forEach((event, i) => recorder.write(event, 1000 + i));
      recorder.close();
      recorder.close();
      assert.equal(recorder.files.length, 3);
      const all = await collect([...recorder.files]);
      assert.deepEqual(all, events.map((e, i) => ({ ts: 1000 + i, channel: e.channel, data: e.data })));
      const filtered = await collect([...recorder.files], { channels: ['trades'], coins: ['btc'] });
      assert.deepEqual(filtered, [{ ts: 1000, channel: 'trades', data: [buy, sell] }]);
      assert.throws(() => createStreamRecorder(join(dir, name)), /EEXIST/);
      assert.throws(() => recorder.write(events[0]), /closed/);
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('filters public trades by notional and side and removes duplicates', () => {
  const filter = createTradeFilter({ minTradeNotional: 100, tradeSide: 'buy', dedupeTrades: true });
  const event: WebsocketMessageEvent = {
    channel: 'trades', data: [buy, sell, eth, buy], wsKey: 'public',
  };
  assert.deepEqual(filter.filter(event)?.data, [buy, eth]);
  assert.equal(filter.filter(event), null);
  assert.equal(event.data.length, 4);
  const other = { channel: 'allMids', data: { mids: { BTC: '100' } } };
  assert.equal(filter.filter(other), other);
  assert.throws(() => createTradeFilter({ minTradeNotional: -1 }), TypeError);
});

test('replay reports malformed lines, supports skipping and stops on abort', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'hl-replay-'));
  const file = join(dir, 'capture.ndjson');
  try {
    const recorder = createStreamRecorder(file);
    recorder.write({ channel: 'trades', data: [buy] }, 1000);
    recorder.write({ channel: 'trades', data: [eth] }, 1_000_000);
    recorder.close();
    appendFileSync(file, 'invalid\r\n');
    await assert.rejects(collect(file), /capture.ndjson:3:/);
    const errors: Error[] = [];
    assert.equal((await collect(file, { onInvalidLine: (e) => errors.push(e) })).length, 2);
    assert.equal(errors.length, 1);

    const controller = new AbortController();
    const replay = readRecordedStream(file, { speed: 1, signal: controller.signal });
    assert.equal((await replay.next()).done, false);
    const next = replay.next();
    controller.abort();
    assert.equal((await next).done, true);

    const cli = join(process.cwd(), 'dist', 'cli.js');
    const result = spawnSync(process.execPath, [
      cli, '--replay', file, '--channels', 'trades', '--skip-invalid',
      '--trade-side', 'buy', '--json', '--limit', '1',
    ], { encoding: 'utf8', timeout: 10000 });
    assert.equal(result.status, 0, result.stderr);
    assert.deepEqual(JSON.parse(result.stdout.trim()), { ts: 1000, channel: 'trades', data: [buy] });

    const before = readFileSync(file, 'utf8');
    const overwrite = spawnSync(process.execPath, [cli, '--record', file], { encoding: 'utf8', timeout: 10000 });
    assert.equal(overwrite.status, 1);
    assert.equal(readFileSync(file, 'utf8'), before);
    const missing = spawnSync(process.execPath, [cli, '--replay', join(dir, 'missing')], { encoding: 'utf8', timeout: 10000 });
    assert.equal(missing.status, 1);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('validates recording and replay CLI options', () => {
  assert.throws(() => parseCliArgs(['--speed', '2']), CliUsageError);
  assert.throws(() => parseCliArgs(['--rotate-mb', '2']), CliUsageError);
  assert.throws(() => parseCliArgs(['--replay', 'a', '--record', 'b']), CliUsageError);
  assert.throws(() => parseCliArgs(['--channels', 'bbo', '--trade-side', 'buy']), CliUsageError);
  assert.deepEqual(parseCliArgs(['--replay', 'a,b', '--channels', 'userFills']).replay, ['a', 'b']);
});
