import {
  WebsocketClient,
  type CandleInterval,
  type DefaultLogger,
  type WebsocketMessageEvent,
  type WebsocketSubscription,
} from '@siebly/hyperliquid-api';

export type {
  CandleInterval,
  WebsocketMessageEvent,
  WebsocketSubscription,
};

export type StreamChannel =
  | 'bbo'
  | 'l2Book'
  | 'trades'
  | 'activeAssetCtx'
  | 'candle'
  | 'allMids';

export const VALID_CHANNELS: readonly StreamChannel[] = [
  'bbo',
  'l2Book',
  'trades',
  'activeAssetCtx',
  'candle',
  'allMids',
];

export const VALID_CANDLE_INTERVALS: readonly CandleInterval[] = [
  '1m',
  '3m',
  '5m',
  '15m',
  '30m',
  '1h',
  '2h',
  '4h',
  '8h',
  '12h',
  '1d',
  '3d',
  '1w',
  '1M',
];

const CHANNEL_SET = new Set<string>(VALID_CHANNELS);
const INTERVAL_SET = new Set<string>(VALID_CANDLE_INTERVALS);

export function isStreamChannel(value: string): value is StreamChannel {
  return CHANNEL_SET.has(value);
}

export function isCandleInterval(value: string): value is CandleInterval {
  return INTERVAL_SET.has(value);
}

export interface BuildSubscriptionsOptions {
  fastL2?: boolean;
  interval?: CandleInterval;
}

export interface StreamOptions {
  coins: string[];
  channels: StreamChannel[];
  interval?: CandleInterval;
  testnet?: boolean;
  fastL2?: boolean;
  verbose?: boolean;
  signal?: AbortSignal;
  onEvent: (event: WebsocketMessageEvent) => void;
  onError?: (err: unknown) => void;
}

const silentLogger: DefaultLogger = {
  trace: () => {},
  info: () => {},
  error: (...params: unknown[]) => {
    console.error(...params);
  },
};

export function buildSubscriptions(
  coins: readonly string[],
  channels: readonly StreamChannel[],
  fastL2OrOptions: boolean | BuildSubscriptionsOptions = true,
): WebsocketSubscription[] {
  const fastL2 =
    typeof fastL2OrOptions === 'boolean'
      ? fastL2OrOptions
      : (fastL2OrOptions.fastL2 ?? true);
  const interval: CandleInterval =
    typeof fastL2OrOptions === 'boolean'
      ? '1m'
      : (fastL2OrOptions.interval ?? '1m');

  const uniqueCoins = Array.from(
    new Set(
      coins
        .map((c) => c.trim())
        .filter(Boolean)
        // Upper-case plain lower-case input (btc -> BTC) but keep canonical
        // mixed-case names such as kPEPE and HIP-3 dex prefixes such as xyz:TSLA.
        .map((c) => (c === c.toLowerCase() ? c.toUpperCase() : c)),
    ),
  );
  const uniqueChannels = Array.from(new Set(channels));

  const subs: WebsocketSubscription[] = [];
  if (uniqueChannels.includes('allMids')) {
    subs.push({ type: 'allMids' });
  }

  for (const coin of uniqueCoins) {
    for (const channel of uniqueChannels) {
      if (channel === 'allMids') continue;
      if (channel === 'l2Book') {
        subs.push({ type: 'l2Book', coin, fast: fastL2 });
      } else if (channel === 'bbo') {
        subs.push({ type: 'bbo', coin });
      } else if (channel === 'trades') {
        subs.push({ type: 'trades', coin });
      } else if (channel === 'activeAssetCtx') {
        subs.push({ type: 'activeAssetCtx', coin });
      } else if (channel === 'candle') {
        subs.push({ type: 'candle', coin, interval });
      }
    }
  }
  return subs;
}

/**
 * Map requested coin names to the canonical names Hyperliquid expects on the wire.
 * Handles aliases such as KPEPE -> kPEPE, XYZ:TSLA -> xyz:TSLA and HYPE/USDC -> @107.
 * Unknown names are kept as given and reported back; if metadata cannot be loaded,
 * the requested names are used unchanged.
 */
export async function resolveCoinNames(
  client: Pick<WebsocketClient, 'nameToCoin'>,
  coins: readonly string[],
): Promise<{ coins: string[]; unknownCoins: string[] }> {
  const resolved: string[] = [];
  const unknownCoins: string[] = [];
  for (const coin of coins) {
    try {
      resolved.push(await client.nameToCoin(coin));
    } catch (err) {
      if (!(err instanceof RangeError)) {
        return { coins: [...coins], unknownCoins: [] };
      }
      unknownCoins.push(coin);
      resolved.push(coin);
    }
  }
  return { coins: Array.from(new Set(resolved)), unknownCoins };
}

export async function startHyperliquidStream(
  options: StreamOptions,
): Promise<{ close: () => void; client: WebsocketClient; coins: string[] }> {
  if (options.signal?.aborted) {
    throw new Error('Stream aborted before connection started');
  }

  const client = new WebsocketClient(
    { testnet: options.testnet ?? false },
    options.verbose ? undefined : silentLogger,
  );

  let closed = false;
  const close = () => {
    if (closed) return;
    closed = true;
    options.signal?.removeEventListener('abort', close);
    client.closeAll();
  };

  options.signal?.addEventListener('abort', close, { once: true });

  client.on('message', (event: WebsocketMessageEvent) => {
    if (!closed) {
      options.onEvent(event);
    }
  });

  client.on('exception', (err: unknown) => {
    if (!closed) {
      options.onError?.(err);
    }
  });

  const requestedCoins = Array.from(
    new Set(options.coins.map((c) => c.trim().toUpperCase()).filter(Boolean)),
  );
  const { coins, unknownCoins } = await resolveCoinNames(client, requestedCoins);
  if (unknownCoins.length > 0) {
    console.error(
      `[hl-stream] Unknown Hyperliquid coin(s): ${unknownCoins.join(', ')}. Coin names are case-sensitive; check the spelling (for example kPEPE).`,
    );
  }

  const subs = buildSubscriptions(coins, options.channels, {
    fastL2: options.fastL2 ?? true,
    interval: options.interval ?? '1m',
  });
  await client.subscribe(subs);

  return { client, close, coins };
}

export async function* streamHyperliquidEvents(
  options: Omit<StreamOptions, 'onEvent'> & { maxBufferSize?: number },
): AsyncGenerator<WebsocketMessageEvent, void, void> {
  const maxBufferSize = Math.max(1, options.maxBufferSize ?? 1000);
  const queue: WebsocketMessageEvent[] = [];
  let notify: (() => void) | null = null;
  let done = false;

  const wake = () => {
    const fn = notify;
    notify = null;
    fn?.();
  };

  const onAbort = () => {
    done = true;
    wake();
  };

  if (options.signal?.aborted) {
    return;
  }
  options.signal?.addEventListener('abort', onAbort, { once: true });

  const stream = await startHyperliquidStream({
    ...options,
    onEvent: (event) => {
      if (done) return;
      if (queue.length >= maxBufferSize) {
        queue.shift();
      }
      queue.push(event);
      wake();
    },
  });

  try {
    while (!done) {
      if (queue.length > 0) {
        yield queue.shift()!;
        continue;
      }
      await new Promise<void>((resolve) => {
        notify = resolve;
      });
    }
    while (queue.length > 0) {
      yield queue.shift()!;
    }
  } finally {
    done = true;
    options.signal?.removeEventListener('abort', onAbort);
    stream.close();
  }
}
