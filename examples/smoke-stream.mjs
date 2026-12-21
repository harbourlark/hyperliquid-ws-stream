#!/usr/bin/env node
// Live mainnet smoke test: no API keys needed. Exits 0 on pass, 1 on failure.
import { spawn, spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url));
const pkg = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8'));
const started = Date.now();
let failed = false;

function check(label, ok, detail = '') {
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${label}${detail ? `  (${detail})` : ''}`);
  if (!ok) failed = true;
}

const version = spawnSync(process.execPath, [cli, '--version'], { encoding: 'utf8' });
check('--version', version.status === 0 && version.stdout.trim() === pkg.version, version.stdout.trim());

const help = spawnSync(process.execPath, [cli, '--help'], { encoding: 'utf8' });
check('--help', help.status === 0 && help.stdout.includes('--channels') && help.stdout.includes('--duration'));

const bad = spawnSync(process.execPath, [cli, '--channels', 'nope'], { encoding: 'utf8' });
check('rejects unknown channel', bad.status === 2);

function runStream(args, timeoutMs) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [cli, ...args], { stdio: ['ignore', 'pipe', 'pipe'] });
    let out = '';
    let err = '';
    child.stdout.on('data', (d) => (out += d));
    child.stderr.on('data', (d) => (err += d));
    const timer = setTimeout(() => child.kill('SIGKILL'), timeoutMs);
    child.on('close', (code, signal) => {
      clearTimeout(timer);
      resolve({ code, signal, out, err });
    });
  });
}

const json = await runStream(
  ['--coins=BTC,ETH', '--channels=bbo,l2Book,activeAssetCtx,allMids', '--json', '--limit=12'],
  12_000,
);
const events = json.out.split('\n').filter(Boolean).map((line) => {
  try {
    return JSON.parse(line);
  } catch {
    return null;
  }
});
const counts = {};
for (const e of events) if (e) counts[e.channel] = (counts[e.channel] ?? 0) + 1;
check('NDJSON stream exits cleanly', json.code === 0, `code=${json.code} signal=${json.signal}`);
check('12 valid NDJSON events', events.length === 12 && events.every(Boolean), `got ${events.length}`);
check('at least 2 channels seen', Object.keys(counts).length >= 2, JSON.stringify(counts));
const bbo = events.find((e) => e?.channel === 'bbo');
check('bbo has bid and ask', Boolean(bbo?.data?.bbo?.[0]?.px && bbo?.data?.bbo?.[1]?.px), bbo ? `${bbo.data.coin} ${bbo.data.bbo[0].px}/${bbo.data.bbo[1].px}` : 'none');

const pretty = await runStream(['--coins', 'BTC', '--channels', 'bbo,allMids', '--limit', '2'], 8_000);
check('pretty output exits cleanly', pretty.code === 0 && /(BBO|MIDS)/.test(pretty.out), `code=${pretty.code} ${pretty.out.split('\n')[0] || pretty.err.slice(0, 200)}`);

console.log(`\n${failed ? 'Smoke test FAILED' : 'Smoke test passed'} in ${((Date.now() - started) / 1000).toFixed(1)}s`);
process.exit(failed ? 1 : 0);
