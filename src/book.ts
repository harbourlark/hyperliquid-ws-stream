import type { OrderBookLevel, WsBook } from '@siebly/hyperliquid-api';

export interface BookSummaryOptions {
  /** Distances from the mid price, in basis points. Default: 1, 2, 5 and 10. */
  depthBps?: readonly number[];
  /** Quote-currency amounts for estimated immediate buy and sell fills. Default: 1000 and 10000. */
  quoteAmounts?: readonly number[];
}

export interface BookDepthBand {
  bps: number;
  bidSize: number;
  askSize: number;
  bidNotional: number;
  askNotional: number;
  /** (Bid notional minus ask notional) divided by their sum, or null if both are zero. */
  imbalance: number | null;
  /** Whether the furthest visible bid is at or beyond this band's lower boundary. */
  bidCoverage: boolean;
  /** Whether the furthest visible ask is at or beyond this band's upper boundary. */
  askCoverage: boolean;
}

export interface BookFillEstimate {
  side: 'buy' | 'sell';
  requestedQuote: number;
  size: number;
  quote: number;
  averagePrice: number | null;
  slippageBps: number | null;
  complete: boolean;
}

export interface BookSummary {
  coin: string;
  time: number;
  bestBid: number | null;
  bestAsk: number | null;
  mid: number | null;
  spread: number | null;
  spreadBps: number | null;
  microprice: number | null;
  bidLevels: number;
  askLevels: number;
  bidNotional: number;
  askNotional: number;
  depth: BookDepthBand[];
  fills: BookFillEstimate[];
}

export function parseBookList(value: string, kind: 'depth' | 'quote'): number[] {
  const entries = value.split(',').map((s) => s.trim());
  if (entries.length < 1 || entries.length > 20 ||
      entries.some((s) => !/^(?:\d+(?:\.\d+)?|\.\d+)$/.test(s))) {
    throw new TypeError('Expected 1 to 20 comma-separated positive numbers.');
  }
  return validateList(entries.map(Number), kind);
}

function validateList(values: readonly number[], kind: 'depth' | 'quote'): number[] {
  if (values.length < 1 || values.length > 20 ||
      values.some((v) => !Number.isFinite(v) || v <= 0 || (kind === 'depth' && v >= 10_000))) {
    throw new TypeError(kind === 'depth'
      ? 'Depth bands must contain 1 to 20 values greater than 0 and less than 10000 basis points.'
      : 'Quote amounts must contain 1 to 20 positive finite numbers.');
  }
  return [...new Set(values)].sort((a, b) => a - b);
}

interface Level {
  price: number;
  size: number;
}

function validLevel(value: unknown): value is OrderBookLevel {
  if (typeof value !== 'object' || value === null) return false;
  const l = value as Record<string, unknown>;
  if (typeof l.px !== 'string' || typeof l.sz !== 'string' || !l.px.trim() || !l.sz.trim()) return false;
  const px = Number(l.px);
  const sz = Number(l.sz);
  return Number.isFinite(px) && px > 0 && Number.isFinite(sz) && sz >= 0 && Number.isFinite(px * sz);
}

function levels(entries: OrderBookLevel[], side: 'bid' | 'ask'): Level[] {
  return entries
    .map((l) => ({ price: Number(l.px), size: Number(l.sz) }))
    .filter((l) => l.size > 0)
    .sort((a, b) => side === 'bid' ? b.price - a.price : a.price - b.price);
}

function isBook(value: unknown): value is WsBook {
  if (typeof value !== 'object' || value === null) return false;
  const b = value as Record<string, unknown>;
  return typeof b.coin === 'string' &&
    typeof b.time === 'number' && Number.isFinite(b.time) &&
    b.time >= 0 && b.time <= 8.64e15 &&
    Array.isArray(b.levels) && b.levels.length === 2 &&
    b.levels.every((side) => Array.isArray(side) && side.every(validLevel));
}

function total(entries: readonly Level[]): { size: number; notional: number } {
  let size = 0;
  let notional = 0;
  for (const l of entries) {
    size += l.size;
    notional += l.price * l.size;
  }
  if (!Number.isFinite(size) || !Number.isFinite(notional)) {
    throw new TypeError('Order book totals exceed the numeric range.');
  }
  return { size, notional };
}

/** Buy with a quote amount; sell the base quantity worth that amount at the mid price. */
function estimate(
  entries: readonly Level[],
  side: 'buy' | 'sell',
  requestedQuote: number,
  mid: number,
): BookFillEstimate {
  let remaining = side === 'buy' ? requestedQuote : requestedQuote / mid;
  let size = 0;
  let quote = 0;
  for (const l of entries) {
    if (remaining <= 0) break;
    const taken = side === 'buy'
      ? Math.min(l.size, remaining / l.price)
      : Math.min(l.size, remaining);
    size += taken;
    quote += taken * l.price;
    remaining -= side === 'buy' ? taken * l.price : taken;
    const tolerance = 1e-10 * Math.max(1, side === 'buy' ? requestedQuote : requestedQuote / mid);
    if (remaining <= tolerance) remaining = 0;
  }
  if (![size, quote, remaining].every(Number.isFinite)) {
    throw new TypeError('Order book fill estimate exceeds the numeric range.');
  }
  const averagePrice = size > 0 ? quote / size : null;
  const slippageBps = averagePrice === null ? null :
    ((side === 'buy' ? averagePrice - mid : mid - averagePrice) / mid) * 10_000;
  return { side, requestedQuote, size, quote, averagePrice, slippageBps, complete: remaining === 0 };
}

/** Summarise live or recorded Hyperliquid L2 order book snapshots. */
export function createBookSummariser(options: BookSummaryOptions = {}): {
  summarise(event: { channel: string; data: unknown }): BookSummary | null;
} {
  const bands = validateList(options.depthBps ?? [1, 2, 5, 10], 'depth');
  const amounts = validateList(options.quoteAmounts ?? [1000, 10_000], 'quote');
  return {
    summarise(event) {
      if (event.channel !== 'l2Book') return null;
      if (!isBook(event.data)) throw new TypeError('Invalid l2Book event for order book summary.');
      const book = event.data;
      const bids = levels(book.levels[0], 'bid');
      const asks = levels(book.levels[1], 'ask');
      const bestBid = bids[0]?.price ?? null;
      const bestAsk = asks[0]?.price ?? null;
      const bidTotal = total(bids);
      const askTotal = total(asks);
      const result: BookSummary = {
        coin: book.coin,
        time: book.time,
        bestBid,
        bestAsk,
        mid: null,
        spread: null,
        spreadBps: null,
        microprice: null,
        bidLevels: bids.length,
        askLevels: asks.length,
        bidNotional: bidTotal.notional,
        askNotional: askTotal.notional,
        depth: [],
        fills: [],
      };
      if (bestBid === null || bestAsk === null) return result;
      if (bestBid > bestAsk) throw new TypeError('Crossed l2Book event for ' + book.coin + '.');
      const mid = bestBid + (bestAsk - bestBid) / 2;
      const spread = bestAsk - bestBid;
      result.mid = mid;
      result.spread = spread;
      result.spreadBps = (spread / mid) * 10_000;
      const bidSize = bids[0]!.size;
      const askSize = asks[0]!.size;
      const scale = Math.max(bidSize, askSize);
      result.microprice =
        (bestAsk * (bidSize / scale) + bestBid * (askSize / scale)) /
        (bidSize / scale + askSize / scale);
      result.depth = bands.map((bps) => {
        const lower = mid * (1 - bps / 10_000);
        const upper = mid * (1 + bps / 10_000);
        const b = total(bids.filter((l) => l.price >= lower));
        const a = total(asks.filter((l) => l.price <= upper));
        const sum = b.notional + a.notional;
        return {
          bps,
          bidSize: b.size,
          askSize: a.size,
          bidNotional: b.notional,
          askNotional: a.notional,
          imbalance: sum > 0 ? (b.notional - a.notional) / sum : null,
          bidCoverage: bids[bids.length - 1]!.price <= lower,
          askCoverage: asks[asks.length - 1]!.price >= upper,
        };
      });
      for (const amount of amounts) {
        result.fills.push(estimate(asks, 'buy', amount, mid));
        result.fills.push(estimate(bids, 'sell', amount, mid));
      }
      return result;
    },
  };
}
