import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { WsBook } from '@siebly/hyperliquid-api';
import { createBookSummariser, createStreamRecorder } from '../src/index.js';
import { CliUsageError, parseCliArgs } from '../src/cli.js';

const book: WsBook = {
  coin: 'BTC',
  time: 1000,
  levels: [
    [{ px: '98', sz: '5', n: 1 }, { px: '99', sz: '2', n: 1 }],
    [{ px: '102', sz: '5', n: 1 }, { px: '101', sz: '2', n: 1 }],
  ],
};
const event = (data: unknown) => ({ channel: 'l2Book', data });

test('summarises Hyperliquid order book spread, depth and fill estimates', () => {
  const s = createBookSummariser({ depthBps: [100, 300], quoteAmounts: [198, 1000] });
  const r = s.summarise(event(book))!;
  assert.equal(r.bestBid, 99);
  assert.equal(r.bestAsk, 101);
  assert.equal(r.mid, 100);
  assert.equal(r.spread, 2);
  assert.equal(r.spreadBps, 200);
  assert.equal(r.microprice, 100);
  assert.equal(r.depth[0]!.bidNotional, 198);
  assert.equal(r.depth[0]!.askNotional, 202);
  assert.equal(r.depth[0]!.bidCoverage, true);
  assert.equal(r.depth[1]!.bidCoverage, false);
  assert.equal(r.depth[1]!.askCoverage, false);
  assert.equal(r.fills[0]!.averagePrice, 101);
  assert.equal(r.fills[1]!.averagePrice, 99);
  assert.equal(r.fills[1]!.complete, true);
  assert.equal(r.fills[0]!.complete, true);
  assert.equal(r.fills[2]!.quote, 712);
  assert.equal(r.fills[2]!.complete, false);
  assert.equal(r.fills[3]!.complete, false);
  assert.equal(s.summarise({ channel: 'trades', data: [] }), null);
});

test('handles one-sided books and rejects malformed or crossed books', () => {
  const s = createBookSummariser();
  const empty = s.summarise(event({ ...book, levels: [book.levels[0], []] }))!;
  assert.equal(empty.mid, null);
  assert.deepEqual(empty.fills, []);
  assert.throws(() => s.summarise(event({ ...book, levels: [null, []] })), TypeError);
  assert.throws(() => s.summarise(event({ ...book, levels: [book.levels[1], book.levels[0]] })), TypeError);
  assert.throws(() => createBookSummariser({ depthBps: [10000] }), TypeError);
  assert.deepEqual(parseCliArgs(['--book-summary']).channels, ['l2Book']);
  for (const args of [
    ['--depth-bps', '10'],
    ['--book-summary', '--channels', 'trades'],
    ['--book-summary', '--aggregate-trades', '5s'],
    ['--book-summary', '--depth-bps', '0'],
    ['--book-summary', '--quote-amounts', '1,'],
  ]) assert.throws(() => parseCliArgs(args), CliUsageError);
});

test('replays compressed order book recordings as summary events', () => {
  const dir = mkdtempSync(join(tmpdir(), 'hl-book-'));
  try {
    const file = join(dir, 'books.ndjson.gz');
    const recorder = createStreamRecorder(file);
    recorder.write({ channel: 'allMids', data: { mids: { BTC: '100' } } }, 900);
    recorder.write({ channel: 'l2Book', data: book }, 1000);
    recorder.write({ channel: 'l2Book', data: { ...book, coin: 'ETH' } }, 1100);
    recorder.close();
    const cli = join(process.cwd(), 'dist', 'cli.js');
    const result = spawnSync(process.execPath, [
      cli, '--replay', file, '--book-summary', '--coins', 'BTC',
      '--depth-bps', '100', '--quote-amounts', '202', '--json',
    ], { encoding: 'utf8', timeout: 10000 });
    assert.equal(result.status, 0, result.stderr);
    const rows = result.stdout.trim().split(String.fromCharCode(10)).map((line) => JSON.parse(line));
    assert.equal(rows.length, 1);
    assert.equal(rows[0].channel, 'bookSummary');
    assert.equal(rows[0].data.coin, 'BTC');
    assert.equal(rows[0].data.fills[0].averagePrice, 101);
    const pretty = spawnSync(process.execPath, [cli, '--replay', file, '--book-summary', '--limit', '1'], {
      encoding: 'utf8', timeout: 10000,
    });
    assert.equal(pretty.status, 0, pretty.stderr);
    assert.match(pretty.stdout, /BTC bookSummary mid=100/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
