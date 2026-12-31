import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  createStreamRecorder,
  createStreamRelay,
  type RelayEnvelope,
  type WebsocketMessageEvent,
} from '../src/index.js';
import { CliUsageError, parseCliArgs } from '../src/cli.js';

const buy = {
  coin: 'BTC', side: 'B', px: '100', sz: '2', time: 1000, tid: 1,
  hash: '0x1', users: ['0xa', '0xb'],
};

async function readEvent(reader: ReadableStreamDefaultReader<Uint8Array>): Promise<string> {
  const decoder = new TextDecoder();
  let text = '';
  const timeout = setTimeout(() => void reader.cancel(), 3000);
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) throw new Error('Stream ended: ' + text);
      text += decoder.decode(value, { stream: true });
      if (text.includes('data: ') && text.endsWith('\n\n')) return text;
    }
  } finally {
    clearTimeout(timeout);
  }
}

test('relay publishes filtered events, snapshots and resumed streams', async () => {
  const relay = await createStreamRelay({ port: 0, bufferSize: 3, allowOrigins: ['http://localhost:5173'] });
  const controller = new AbortController();
  try {
    relay.publish({ channel: 'trades', data: [buy, { ...buy, coin: 'ETH', tid: 2 }] }, 1000);
    const snapshot = (await (await fetch(relay.url + '/snapshot?coins=ETH')).json()) as { events: RelayEnvelope[] };
    assert.deepEqual(snapshot.events, [{ id: 1, ts: 1000, channel: 'trades', data: [{ ...buy, coin: 'ETH', tid: 2 }] }]);

    const response = await fetch(relay.url + '/events?channels=allMids&coins=BTC', { signal: controller.signal });
    assert.match(response.headers.get('content-type') ?? '', /text\/event-stream/);
    const reader = response.body!.getReader();
    relay.publish({ channel: 'bbo', data: { coin: 'BTC', bbo: [null, null] } }, 1001);
    relay.publish({ channel: 'allMids', data: { mids: { BTC: '100', ETH: '50' } } }, 1002);
    const frame = await readEvent(reader);
    assert.match(frame, /id: 3/);
    const payload = JSON.parse(frame.split('\n').find((l) => l.startsWith('data: '))!.slice(6));
    assert.deepEqual(payload.data, { mids: { BTC: '100' } });

    const resumed = await fetch(relay.url + '/events', {
      headers: { 'Last-Event-ID': '1' },
      signal: controller.signal,
    });
    const resumedReader = resumed.body!.getReader();
    assert.match(await readEvent(resumedReader), /id: 2/);

    relay.publish({ channel: 'bbo', data: { coin: 'ETH', bbo: [null, null] } });
    relay.publish({ channel: 'bbo', data: { coin: 'SOL', bbo: [null, null] } });
    const reset = await fetch(relay.url + '/events?lastEventId=0', { signal: controller.signal });
    assert.match(await readEvent(reset.body!.getReader()), /event: reset/);

    const denied = await fetch(relay.url + '/snapshot', { headers: { Origin: 'http://example.com' } });
    assert.equal(denied.status, 403);
    const allowed = await fetch(relay.url + '/snapshot', { headers: { Origin: 'http://localhost:5173' } });
    assert.equal(allowed.headers.get('access-control-allow-origin'), 'http://localhost:5173');
    assert.equal((await fetch(relay.url + '/events?lastEventId=bad')).status, 400);
    assert.equal((await fetch(relay.url + '/missing')).status, 404);
    assert.equal((await fetch(relay.url + '/snapshot', { method: 'POST' })).status, 405);
    assert.match(await (await fetch(relay.url + '/')).text(), /Hyperliquid live stream/);
  } finally {
    controller.abort();
    relay.close();
  }
});

test('CLI validates relay options and serves a replay', async () => {
  const parsed = parseCliArgs(['--serve', '0', '--allow-origin', 'http://localhost:5173']);
  assert.equal(parsed.servePort, 0);
  assert.deepEqual(parsed.allowOrigins, ['http://localhost:5173']);
  assert.throws(() => parseCliArgs(['--serve', '70000']), CliUsageError);
  assert.throws(() => parseCliArgs(['--allow-origin', 'http://localhost:5173']), CliUsageError);

  const dir = mkdtempSync(join(tmpdir(), 'hl-relay-'));
  const file = join(dir, 'capture.ndjson');
  const recorder = createStreamRecorder(file);
  const event = { channel: 'allMids', data: { mids: { BTC: '100' } }, wsKey: 'public' } as WebsocketMessageEvent;
  recorder.write(event, 1000);
  recorder.close();
  const cli = resolve(fileURLToPath(import.meta.url), '..', '..', 'src', 'cli.js');
  const child = spawn(process.execPath, [cli, '--replay', file, '--serve', '0', '--json'], {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stderr = '';
  child.stdout.resume();
  child.stderr.on('data', (d) => (stderr += String(d)));
  const exited = new Promise<number | null>((r) => child.once('exit', (code) => r(code)));
  try {
    let url = '';
    for (let i = 0; i < 100 && !url; i++) {
      url = stderr.match(/Serving events at (http:\/\/\S+)/)?.[1] ?? '';
      if (!url) await delay(50);
    }
    assert.ok(url, stderr);
    let events: RelayEnvelope[] = [];
    for (let i = 0; i < 100 && !events.length; i++) {
      events = ((await (await fetch(url + '/snapshot')).json()) as { events: RelayEnvelope[] }).events;
      if (!events.length) await delay(50);
    }
    assert.deepEqual(events, [{ id: 1, ts: 1000, channel: 'allMids', data: { mids: { BTC: '100' } } }]);
    child.kill('SIGTERM');
    assert.equal(await exited, 0);
  } finally {
    if (child.exitCode === null) child.kill('SIGKILL');
    rmSync(dir, { recursive: true, force: true });
  }
});
