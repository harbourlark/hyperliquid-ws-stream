import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';

export interface RelayEvent {
  channel: string;
  data: unknown;
}

export interface RelayEnvelope {
  id: number;
  ts: number;
  channel: string;
  data: unknown;
}

export interface StreamRelayOptions {
  /** TCP port. Use 0 to select a free port. */
  port?: number;
  /** Recent events retained for reconnecting clients. Default 500. */
  bufferSize?: number;
  /** Browser origins allowed to read the relay from another site. */
  allowOrigins?: string[];
  maxClients?: number;
  heartbeatMs?: number;
}

export interface StreamRelay {
  readonly url: string;
  readonly port: number;
  publish(event: RelayEvent, ts?: number): void;
  close(): void;
}

interface Filter {
  channels: Set<string>;
  coins: Set<string>;
}

const isObject = (v: unknown): v is Record<string, unknown> =>
  typeof v === 'object' && v !== null && !Array.isArray(v);

function eventCoins(channel: string, data: unknown): string[] {
  if (channel === 'trades' && Array.isArray(data)) {
    return Array.from(
      new Set(data.flatMap((t) => (isObject(t) && typeof t.coin === 'string' ? [t.coin] : []))),
    );
  }
  if (isObject(data)) {
    if (typeof data.coin === 'string') return [data.coin];
    if (channel === 'candle' && typeof data.s === 'string') return [data.s];
  }
  return [];
}

function select(event: RelayEnvelope, filter: Filter): RelayEnvelope | null {
  if (filter.channels.size && !filter.channels.has(event.channel)) return null;
  if (!filter.coins.size) return event;
  if (event.channel === 'trades' && Array.isArray(event.data)) {
    const data = event.data.filter(
      (t) => isObject(t) && typeof t.coin === 'string' && filter.coins.has(t.coin),
    );
    return data.length ? { ...event, data } : null;
  }
  if (event.channel === 'allMids' && isObject(event.data) && isObject(event.data.mids)) {
    const mids = Object.fromEntries(
      Object.entries(event.data.mids).filter(([coin]) => filter.coins.has(coin)),
    );
    return { ...event, data: { ...event.data, mids } };
  }
  return eventCoins(event.channel, event.data).some((coin) => filter.coins.has(coin))
    ? event
    : null;
}

function parseFilter(url: URL): Filter {
  const list = (name: string) =>
    new Set(
      (url.searchParams.get(name) ?? '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean),
    );
  return { channels: list('channels'), coins: list('coins') };
}

const PAGE = [
  '<!doctype html><html lang="en-GB"><head><meta charset="utf-8">',
  '<meta name="viewport" content="width=device-width,initial-scale=1">',
  '<title>Hyperliquid WebSocket stream</title>',
  '<style>body{font:14px system-ui,sans-serif;margin:24px;background:#10141a;color:#e6e9ef}',
  'input,button{font:inherit;padding:6px 8px;margin:4px 4px 12px 0}',
  'table{width:100%;border-collapse:collapse}th,td{text-align:left;padding:6px;border-bottom:1px solid #303845}',
  'td code{white-space:pre-wrap;overflow-wrap:anywhere}</style></head><body>',
  '<h1>Hyperliquid live stream</h1>',
  '<input id="channels" placeholder="Channels, for example trades,bbo">',
  '<input id="coins" placeholder="Coins, for example BTC,ETH">',
  '<button id="connect">Connect</button><button id="pause">Pause</button>',
  '<p id="status">Connecting</p>',
  '<table><thead><tr><th>Time</th><th>Channel</th><th>Market</th><th>Data</th></tr></thead>',
  '<tbody id="rows"></tbody></table>',
  '<script>',
  'const by=id=>document.getElementById(id);let source;const body=by("rows");',
  'function add(e){const key=e.channel+":"+(e.market||"");let row=null;',
  'for(const r of Array.from(body.rows)){if(r.dataset.key===key){row=r;break;}}',
  'if(!row){row=document.createElement("tr");row.dataset.key=key;for(let i=0;i<4;i++)row.appendChild(document.createElement("td"));}',
  'row.cells[0].textContent=new Date(e.ts).toLocaleTimeString();row.cells[1].textContent=e.channel;',
  'row.cells[2].textContent=e.market||"";const code=document.createElement("code");code.textContent=JSON.stringify(e.data);',
  'row.cells[3].replaceChildren(code);body.prepend(row);while(body.rows.length>200)body.deleteRow(body.rows.length-1);}',
  'function display(e){if(Array.isArray(e.data)&&e.channel==="trades"){const groups={};',
  'for(const t of e.data){(groups[t.coin]=groups[t.coin]||[]).push(t);}',
  'for(const market of Object.keys(groups))add({...e,market,data:groups[market]});}',
  'else if(e.data&&typeof e.data==="object")add({...e,market:e.data.coin||e.data.s||""});else add(e);}',
  'function connect(){if(source)source.close();body.replaceChildren();const q=new URLSearchParams();',
  'if(by("channels").value.trim())q.set("channels",by("channels").value.trim());',
  'if(by("coins").value.trim())q.set("coins",by("coins").value.trim());',
  'fetch("/snapshot?"+q).then(r=>r.json()).then(d=>d.events.forEach(display)).catch(()=>{});',
  'source=new EventSource("/events?"+q);',
  'source.onopen=()=>{by("status").textContent="Connected";};',
  'source.onerror=()=>{by("status").textContent="Disconnected; reconnecting";};',
  'source.onmessage=m=>display(JSON.parse(m.data));}',
  'by("connect").onclick=connect;by("pause").onclick=()=>{if(source)source.close();by("status").textContent="Paused";};',
  'connect();',
  '<\/script></body></html>',
].join('');

/** Start a loopback-only HTTP and Server-Sent Events relay for one upstream stream. */
export async function createStreamRelay(options: StreamRelayOptions = {}): Promise<StreamRelay> {
  const port = options.port ?? 8787;
  const bufferSize = options.bufferSize ?? 500;
  const maxClients = options.maxClients ?? 100;
  const heartbeatMs = options.heartbeatMs ?? 15_000;
  if (!Number.isInteger(port) || port < 0 || port > 65535) {
    throw new TypeError('Port must be an integer from 0 to 65535.');
  }
  if (!Number.isInteger(bufferSize) || bufferSize < 1) {
    throw new TypeError('bufferSize must be a positive integer.');
  }
  if (!Number.isInteger(maxClients) || maxClients < 1) {
    throw new TypeError('maxClients must be a positive integer.');
  }
  if (!Number.isFinite(heartbeatMs) || heartbeatMs <= 0) {
    throw new TypeError('heartbeatMs must be positive.');
  }
  const origins = new Set(
    (options.allowOrigins ?? []).map((origin) => {
      const parsed = new URL(origin);
      if ((parsed.protocol !== 'http:' && parsed.protocol !== 'https:') || parsed.origin !== origin) {
        throw new TypeError('Allowed origins must be HTTP or HTTPS origins without a path.');
      }
      return parsed.origin;
    }),
  );

  let sequence = 0;
  let actualPort = port;
  let closed = false;
  const startedAt = Date.now();
  const buffer: RelayEnvelope[] = [];
  const snapshot = new Map<string, RelayEnvelope>();
  const clients = new Map<ServerResponse, Filter>();

  const frame = (event: RelayEnvelope) =>
    'id: ' + event.id + '\ndata: ' + JSON.stringify(event) + '\n\n';

  const send = (res: ServerResponse, event: RelayEnvelope, filter: Filter) => {
    const selected = select(event, filter);
    if (!selected) return;
    // Drop clients that cannot keep up; the browser reconnects with Last-Event-ID.
    if (res.writableLength > 1024 * 1024) {
      clients.delete(res);
      res.destroy();
      return;
    }
    res.write(frame(selected));
  };

  const json = (res: ServerResponse, status: number, data: unknown) => {
    res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
    res.end(JSON.stringify(data));
  };

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const hosts = ['127.0.0.1:' + actualPort, 'localhost:' + actualPort];
    if (!hosts.includes(req.headers.host ?? '')) {
      json(res, 403, { error: 'Forbidden host' });
      return;
    }
    const origin = req.headers.origin;
    if (origin !== undefined) {
      const same = origins.has(origin) || hosts.some((h) => origin === 'http://' + h);
      if (!same) {
        json(res, 403, { error: 'Origin not allowed' });
        return;
      }
      res.setHeader('Access-Control-Allow-Origin', origin);
      res.setHeader('Vary', 'Origin');
    }
    if (req.method !== 'GET') {
      json(res, 405, { error: 'Use GET' });
      return;
    }
    const url = new URL(req.url ?? '/', 'http://127.0.0.1:' + actualPort);
    const filter = parseFilter(url);
    if (url.pathname === '/') {
      res.writeHead(200, {
        'Content-Type': 'text/html; charset=utf-8',
        'Cache-Control': 'no-store',
        'X-Content-Type-Options': 'nosniff',
      });
      res.end(PAGE);
      return;
    }
    if (url.pathname === '/health') {
      json(res, 200, { status: 'ok', events: sequence, clients: clients.size, startedAt });
      return;
    }
    if (url.pathname === '/snapshot') {
      const events: RelayEnvelope[] = [];
      for (const event of snapshot.values()) {
        const selected = select(event, filter);
        if (selected) events.push(selected);
      }
      events.sort((a, b) => a.id - b.id);
      json(res, 200, { events });
      return;
    }
    if (url.pathname === '/events') {
      const lastHeader = req.headers['last-event-id'];
      const lastValue =
        (Array.isArray(lastHeader) ? lastHeader[0] : lastHeader) ??
        url.searchParams.get('lastEventId') ??
        undefined;
      if (lastValue !== undefined && !/^\d+$/.test(lastValue)) {
        json(res, 400, { error: 'Invalid Last-Event-ID' });
        return;
      }
      if (clients.size >= maxClients) {
        json(res, 503, { error: 'Too many connected clients' });
        return;
      }
      res.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-store',
        Connection: 'keep-alive',
      });
      res.write('retry: 2000\n\n');
      if (lastValue !== undefined) {
        const last = Number(lastValue);
        const first = buffer[0];
        if (last > sequence || (last < sequence && (!first || last < first.id - 1))) {
          res.write('event: reset\ndata: ' + JSON.stringify({ latest: sequence }) + '\n\n');
        } else {
          for (const event of buffer) {
            if (event.id > last) send(res, event, filter);
          }
        }
      }
      if (!res.destroyed) clients.set(res, filter);
      res.on('close', () => clients.delete(res));
      return;
    }
    json(res, 404, { error: 'Not found' });
  });

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, '127.0.0.1', () => {
      server.off('error', reject);
      resolve();
    });
  });
  const address = server.address();
  if (address && typeof address === 'object') actualPort = address.port;

  const heartbeat = setInterval(() => {
    for (const res of clients.keys()) res.write(': heartbeat\n\n');
  }, heartbeatMs);
  heartbeat.unref();

  return {
    get url() {
      return 'http://127.0.0.1:' + actualPort;
    },
    get port() {
      return actualPort;
    },
    publish(event, ts = Date.now()) {
      if (closed) return;
      const envelope: RelayEnvelope = { id: ++sequence, ts, channel: event.channel, data: event.data };
      buffer.push(envelope);
      if (buffer.length > bufferSize) buffer.shift();
      if (event.channel === 'trades' && Array.isArray(event.data)) {
        const groups = new Map<string, unknown[]>();
        for (const trade of event.data) {
          const coin = isObject(trade) && typeof trade.coin === 'string' ? trade.coin : '';
          const group = groups.get(coin);
          if (group) group.push(trade);
          else groups.set(coin, [trade]);
        }
        for (const [coin, data] of groups) {
          snapshot.set('trades:' + coin, { ...envelope, data: data.slice(-50) });
        }
      } else {
        const coins = eventCoins(event.channel, event.data);
        snapshot.set(event.channel + ':' + (coins[0] ?? ''), envelope);
      }
      for (const [res, filter] of clients) send(res, envelope, filter);
    },
    close() {
      if (closed) return;
      closed = true;
      clearInterval(heartbeat);
      for (const res of clients.keys()) res.end();
      clients.clear();
      server.close();
      server.closeAllConnections();
    },
  };
}
