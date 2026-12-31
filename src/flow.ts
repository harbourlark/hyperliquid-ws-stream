import type { Trade } from '@siebly/hyperliquid-api';

export interface TradeFlowBar {
  coin: string;
  /** Start of the UTC-aligned window, in milliseconds. */
  startTime: number;
  /** Exclusive end of the window, in milliseconds. */
  endTime: number;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  notional: number;
  vwap: number;
  trades: number;
  buyVolume: number;
  sellVolume: number;
  buyNotional: number;
  sellNotional: number;
  /** Taker buy volume minus taker sell volume in this window. */
  deltaVolume: number;
  /** Sum of delta volume for this market since aggregation started. */
  cumulativeDeltaVolume: number;
  /** True when flushed before the window ended or when the trade arrived late. */
  partial: boolean;
  /** True when this window had already been emitted before the trade arrived. */
  late: boolean;
}

export interface TradeAggregator {
  add(event: { channel: string; data: unknown }): TradeFlowBar[];
  /** Emit windows whose end time is at or before the supplied time. */
  expire(now: number): TradeFlowBar[];
  /** Emit all remaining windows. */
  flush(): TradeFlowBar[];
}

export function parseAggregationWindow(value: string): number {
  const match = /^([1-9]\d*)(s|m|h)$/.exec(value);
  const unit = match?.[2] === 'h' ? 3_600_000 : match?.[2] === 'm' ? 60_000 : 1000;
  const ms = match ? Number(match[1]) * unit : NaN;
  if (!Number.isFinite(ms) || ms < 1000 || ms > 86_400_000) {
    throw new TypeError('Aggregation window must be between 1s and 24h, for example 5s, 1m or 1h.');
  }
  return ms;
}

interface Pending {
  bar: TradeFlowBar;
  firstTime: number;
  lastTime: number;
}

function validTrade(value: unknown): value is Trade {
  if (typeof value !== 'object' || value === null) return false;
  const t = value as Record<string, unknown>;
  if (
    typeof t.coin !== 'string' ||
    typeof t.px !== 'string' ||
    typeof t.sz !== 'string' ||
    (t.side !== 'A' && t.side !== 'B') ||
    typeof t.time !== 'number' ||
    !Number.isFinite(t.time) ||
    t.time < 0 ||
    t.time > 8.64e15 ||
    typeof t.tid !== 'number'
  ) return false;
  const px = Number(t.px);
  const sz = Number(t.sz);
  return t.px.trim() !== '' && t.sz.trim() !== '' &&
    Number.isFinite(px) && px > 0 && Number.isFinite(sz) && sz >= 0 &&
    Number.isFinite(px * sz);
}

/** Aggregate public Hyperliquid trades into price, volume and taker order-flow bars. */
export function createTradeAggregator(options: { windowMs: number }): TradeAggregator {
  const { windowMs } = options;
  if (!Number.isInteger(windowMs) || windowMs < 1000 || windowMs > 86_400_000) {
    throw new TypeError('Aggregation window must be an integer between 1000 and 86400000 milliseconds.');
  }
  const active = new Map<string, Pending>();
  const closed = new Map<string, number>();
  const cumulative = new Map<string, number>();
  const seen = new Set<string>();

  function create(t: Trade, startTime: number, late = false): Pending {
    const price = Number(t.px);
    return {
      firstTime: t.time,
      lastTime: t.time,
      bar: {
        coin: t.coin, startTime, endTime: startTime + windowMs,
        open: price, high: price, low: price, close: price,
        volume: 0, notional: 0, vwap: price, trades: 0,
        buyVolume: 0, sellVolume: 0, buyNotional: 0, sellNotional: 0,
        deltaVolume: 0, cumulativeDeltaVolume: 0, partial: false, late,
      },
    };
  }

  function update(p: Pending, t: Trade): void {
    const b = p.bar;
    const price = Number(t.px);
    const size = Number(t.sz);
    const notional = price * size;
    if (t.time < p.firstTime) {
      b.open = price;
      p.firstTime = t.time;
    }
    if (t.time >= p.lastTime) {
      b.close = price;
      p.lastTime = t.time;
    }
    b.high = Math.max(b.high, price);
    b.low = Math.min(b.low, price);
    b.volume += size;
    b.notional += notional;
    b.trades += 1;
    if (t.side === 'B') {
      b.buyVolume += size;
      b.buyNotional += notional;
    } else {
      b.sellVolume += size;
      b.sellNotional += notional;
    }
  }

  function finish(p: Pending, partial = false): TradeFlowBar {
    const b = { ...p.bar };
    b.vwap = b.volume > 0 ? b.notional / b.volume : b.close;
    b.deltaVolume = b.buyVolume - b.sellVolume;
    b.cumulativeDeltaVolume = (cumulative.get(b.coin) ?? 0) + b.deltaVolume;
    b.partial = partial || b.late;
    cumulative.set(b.coin, b.cumulativeDeltaVolume);
    closed.set(b.coin, Math.max(closed.get(b.coin) ?? -Infinity, b.startTime));
    return b;
  }

  function take(coin: string, partial = false): TradeFlowBar[] {
    const p = active.get(coin);
    if (!p) return [];
    active.delete(coin);
    return [finish(p, partial)];
  }

  function expire(now: number): TradeFlowBar[] {
    const out: Pending[] = [];
    for (const p of active.values()) {
      if (p.bar.endTime <= now) out.push(p);
    }
    out.sort((a, b) => a.bar.endTime - b.bar.endTime || a.bar.coin.localeCompare(b.bar.coin));
    return out.flatMap((p) => take(p.bar.coin));
  }

  return {
    add(event) {
      if (event.channel !== 'trades') return [];
      if (!Array.isArray(event.data) || !event.data.every(validTrade)) {
        throw new TypeError('Invalid trades event for aggregation.');
      }
      const out: TradeFlowBar[] = [];
      const trades = [...(event.data as Trade[])].sort((a, b) => a.time - b.time);
      for (const t of trades) {
        const key = JSON.stringify([t.coin, t.time, t.tid]);
        if (seen.has(key)) continue;
        seen.add(key);
        if (seen.size > 20_000) {
          const first = seen.values().next().value;
          if (first !== undefined) seen.delete(first);
        }
        const start = Math.floor(t.time / windowMs) * windowMs;
        let p = active.get(t.coin);
        const lastClosed = closed.get(t.coin);
        if ((p && start < p.bar.startTime) || (lastClosed !== undefined && start <= lastClosed)) {
          const late = create(t, start, true);
          update(late, t);
          out.push(finish(late, true));
          continue;
        }
        if (p && start > p.bar.startTime) {
          out.push(...take(t.coin));
          p = undefined;
        }
        if (!p) {
          p = create(t, start);
          active.set(t.coin, p);
        }
        update(p, t);
      }
      return out;
    },
    expire,
    flush() {
      return [...active.values()]
        .sort((a, b) => a.bar.endTime - b.bar.endTime || a.bar.coin.localeCompare(b.bar.coin))
        .flatMap((p) => take(p.bar.coin, true));
    },
  };
}
