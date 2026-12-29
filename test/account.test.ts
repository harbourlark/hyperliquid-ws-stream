import assert from 'node:assert/strict';
import test, { type TestContext } from 'node:test';
import {
  WebsocketClient,
  type WebsocketSubscription,
} from '@siebly/hyperliquid-api';
import {
  buildSubscriptions,
  startHyperliquidStream,
  streamHyperliquidEvents,
  USER_CHANNELS,
  type WebsocketMessageEvent,
} from '../src/index.js';
import { CliUsageError, formatEvent, parseCliArgs } from '../src/cli.js';

const user = '0x00000000000000000000000000000000000000ab';

const fills: WebsocketMessageEvent = {
  wsKey: 'public',
  channel: 'userFills',
  data: {
    user,
    fills: [
      {
        coin: 'ETH',
        px: '3000',
        sz: '0.5',
        side: 'B',
        time: 1766268304401,
        startPosition: '0',
        dir: 'Open Long',
        closedPnl: '0',
        hash: '0x0',
        oid: 42,
        crossed: false,
        fee: '0',
        tid: 1,
        feeToken: 'USDC',
      },
    ],
  },
};

test('account subscriptions are sent once, alongside mixed market subscriptions', () => {
  assert.deepEqual(
    buildSubscriptions(
      ['BTC', 'ETH'],
      ['userFills', 'userFills', 'orderUpdates', 'openOrders', 'clearinghouseState', 'bbo'],
      { user: user.toUpperCase().replace('0X', '0x'), dex: 'xyz' },
    ),
    [
      { type: 'userFills', user },
      { type: 'orderUpdates', user },
      { type: 'openOrders', user, dex: 'xyz' },
      { type: 'clearinghouseState', user, dex: 'xyz' },
      { type: 'bbo', coin: 'BTC' },
      { type: 'bbo', coin: 'ETH' },
    ],
  );
});

test('CLI selects account channels and rejects invalid or conflicting account options', () => {
  const defaults = parseCliArgs(['--user', user]);
  assert.deepEqual(defaults.channels, [
    'userFills',
    'orderUpdates',
    'openOrders',
    'clearinghouseState',
    'spotState',
  ]);
  assert.equal(defaults.user, user);
  assert.deepEqual(defaults.coins, []);

  const mixed = parseCliArgs([
    '--channels=userFills,bbo',
    '--coins=HYPE',
    '--user=' + user,
  ]);
  assert.deepEqual(mixed.channels, ['userFills', 'bbo']);
  assert.deepEqual(mixed.coins, ['HYPE']);

  const hip3 = parseCliArgs(['--user', user, '--channels', 'openOrders', '--dex', 'xyz']);
  assert.equal(hip3.dex, 'xyz');

  assert.throws(() => parseCliArgs(['--channels', USER_CHANNELS[0]]), CliUsageError);
  assert.throws(() => parseCliArgs(['--user', user, '--channels', 'bbo']), CliUsageError);
  assert.throws(() => parseCliArgs(['--dex', 'xyz']), CliUsageError);
  assert.throws(
    () => parseCliArgs(['--user', user, '--channels', 'spotState', '--dex', 'xyz']),
    CliUsageError,
  );

  const privateKeyLike = '0x' + '1'.repeat(64);
  assert.throws(
    () => parseCliArgs(['--user', privateKeyLike]),
    (err: unknown) =>
      err instanceof CliUsageError && !err.message.includes(privateKeyLike),
  );
});

test('account events format fills, snapshots, orders and positions', () => {
  assert.match(formatEvent(fills), /FILL ETH\s+BUY\s+px=3000\s+sz=0\.5\s+dir=Open Long\s+oid=42/);
  assert.match(
    formatEvent({
      wsKey: 'public',
      channel: 'userFills',
      data: { user, isSnapshot: true, fills: [] },
    }),
    /FILLS snapshot count=0/,
  );
  assert.match(
    formatEvent({
      wsKey: 'public',
      channel: 'orderUpdates',
      data: [
        {
          order: {
            coin: 'BTC',
            limitPx: '50000',
            oid: 7,
            side: 'A',
            sz: '0.1',
            timestamp: 1766268304401,
          },
          status: 'canceled',
          statusTimestamp: 1766268304500,
        },
      ],
    }),
    /ORDER BTC\s+canceled SELL px=50000\s+sz=0\.1\s+oid=7/,
  );
  const marginSummary = {
    accountValue: '1000',
    totalMarginUsed: '100',
    totalNtlPos: '1500',
    totalRawUsd: '1000',
  };
  assert.match(
    formatEvent({
      wsKey: 'public',
      channel: 'clearinghouseState',
      data: {
        user,
        dex: 'xyz',
        clearinghouseState: {
          marginSummary,
          crossMarginSummary: marginSummary,
          crossMaintenanceMarginUsed: '0',
          withdrawable: '900',
          time: 1766268304401,
          assetPositions: [
            {
              type: 'oneWay',
              position: {
                coin: 'xyz:TSLA',
                cumFunding: { allTime: '0', sinceChange: '0', sinceOpen: '0' },
                entryPx: '300',
                leverage: { type: 'cross', value: 2 },
                liquidationPx: null,
                marginUsed: '100',
                maxLeverage: 10,
                positionValue: '1500',
                returnOnEquity: '0',
                szi: '5',
                unrealizedPnl: '12',
              },
            },
          ],
        },
      },
    }),
    /POSITIONS dex=xyz accountValue=1000 marginUsed=100  xyz:TSLA=5@300/,
  );
});

function mockSocket(t: TestContext, beforeResolve?: () => Promise<void>) {
  const subscriptions: WebsocketSubscription[] = [];
  const closes: WebsocketClient[] = [];
  const names = t.mock.method(WebsocketClient.prototype, 'nameToCoin', async (name: string) => {
    await beforeResolve?.();
    return name;
  });
  t.mock.method(
    WebsocketClient.prototype,
    'subscribe',
    async function (
      this: WebsocketClient,
      topics: WebsocketSubscription | readonly WebsocketSubscription[],
    ) {
      const list: readonly WebsocketSubscription[] =
        'type' in topics ? [topics] : topics;
      subscriptions.push(...list);
      this.emit('message', fills);
    },
  );
  t.mock.method(WebsocketClient.prototype, 'closeAll', function (this: WebsocketClient) {
    closes.push(this);
  });
  return { subscriptions, closes, names };
}

test('library streams account events without resolving default market coins', async (t) => {
  const mock = mockSocket(t);
  const controller = new AbortController();
  for await (const event of streamHyperliquidEvents({
    coins: ['BTC'],
    channels: ['userFills'],
    user,
    signal: controller.signal,
  })) {
    assert.deepEqual(event, fills);
    break;
  }
  assert.equal(mock.names.mock.callCount(), 0);
  assert.deepEqual(mock.subscriptions, [{ type: 'userFills', user }]);
  assert.ok(mock.closes.length > 0);

  await assert.rejects(
    startHyperliquidStream({ coins: [], channels: ['userFills'], onEvent: () => {} }),
    /require a public user address/,
  );
});

test('aborting while resolving coins prevents a later subscription', async (t) => {
  const controller = new AbortController();
  const mock = mockSocket(t, async () => {
    controller.abort();
  });
  const stream = await startHyperliquidStream({
    coins: ['BTC'],
    channels: ['bbo'],
    signal: controller.signal,
    onEvent: () => assert.fail('event after abort'),
  });
  assert.equal(mock.subscriptions.length, 0);
  assert.ok(mock.closes.length > 0);
  stream.close();
});

test('resolved coins are reported before the first event', async (t) => {
  mockSocket(t);
  const order: string[] = [];
  const stream = await startHyperliquidStream({
    coins: ['btc'],
    channels: ['allMids'],
    onCoinsResolved: (coins) => order.push('resolved:' + coins.join(',')),
    onEvent: (event) => order.push(event.channel),
  });
  stream.close();
  assert.deepEqual(order, ['resolved:BTC', 'userFills']);
});
