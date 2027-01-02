// Run after npm run build: node examples/historical-live-candles.mjs
import { startHyperliquidCandles } from '../dist/index.js';

const controller = new AbortController();
process.once('SIGINT', () => controller.abort());

const stream = await startHyperliquidCandles({
  coins: ['BTC', 'ETH'],
  interval: '1m',
  count: 100,
  signal: controller.signal,
  onCandle(candle) {
    console.log(candle.source, candle.coin, new Date(candle.t).toISOString(), candle.c);
  },
  onError(error) {
    console.error(error);
  },
});

console.error('Loaded candles for', stream.coins.join(', '));
