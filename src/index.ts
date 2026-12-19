import {
  WebsocketClient,
  type DefaultLogger,
  type WebsocketMessageEvent,
  type WebsocketSubscription,
} from '@siebly/hyperliquid-api';

export type StreamChannel = 'bbo' | 'l2Book' | 'trades' | 'activeAssetCtx';

export interface StreamOptions {
  coins: string[];
  channels: StreamChannel[];
  testnet?: boolean;
  fastL2?: boolean;
  verbose?: boolean;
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
  fastL2 = true,
): WebsocketSubscription[] {
  const subs: WebsocketSubscription[] = [];
  for (const rawCoin of coins) {
    const coin = rawCoin.trim().toUpperCase();
    if (!coin) continue;
    for (const channel of channels) {
      if (channel === 'l2Book') {
        subs.push({ type: 'l2Book', coin, fast: fastL2 });
      } else if (channel === 'bbo') {
        subs.push({ type: 'bbo', coin });
      } else if (channel === 'trades') {
        subs.push({ type: 'trades', coin });
      } else if (channel === 'activeAssetCtx') {
        subs.push({ type: 'activeAssetCtx', coin });
      }
    }
  }
  return subs;
}

export async function startHyperliquidStream(
  options: StreamOptions,
): Promise<{ close: () => void; client: WebsocketClient }> {
  const client = new WebsocketClient(
    { testnet: options.testnet ?? false },
    options.verbose ? undefined : silentLogger,
  );

  client.on('message', (event: WebsocketMessageEvent) => {
    options.onEvent(event);
  });

  client.on('exception', (err: unknown) => {
    options.onError?.(err);
  });

  const subs = buildSubscriptions(
    options.coins,
    options.channels,
    options.fastL2 ?? true,
  );
  await client.subscribe(subs);

  return {
    client,
    close: () => {
      client.closeAll();
    },
  };
}
