/**
 * Pure functions over candles and trades: merging what the REST endpoints return with what
 * the stream delivers, building the minute that is still open, and laying a series out on a
 * regular time grid without inventing data.
 */
import type { Candle, Interval, SpreadPoint, Trade } from "./schemas";

export const INTERVAL_MS: Record<Interval, number> = { "1s": 1000, "1m": 60_000 };

/** Insert or replace by time, keeping the array sorted and at most `cap` long. In place. */
export function insertCandle(candles: Candle[], candle: Candle, cap: number): void {
  const last = candles[candles.length - 1];
  if (!last || candle.time > last.time) {
    candles.push(candle);
  } else {
    let low = 0;
    let high = candles.length - 1;
    while (low < high) {
      const mid = (low + high) >> 1;
      if (candles[mid].time < candle.time) low = mid + 1;
      else high = mid;
    }
    if (candles[low].time === candle.time) candles[low] = candle;
    else candles.splice(low, 0, candle);
  }
  if (candles.length > cap) candles.splice(0, candles.length - cap);
}

/** Union of two sorted lists by time. On a tie the incoming candle wins. */
export function mergeCandles(known: Candle[], incoming: Candle[], cap: number): Candle[] {
  const byTime = new Map<number, Candle>();
  for (const candle of known) byTime.set(candle.time, candle);
  for (const candle of incoming) byTime.set(candle.time, candle);
  return [...byTime.values()].sort((a, b) => a.time - b.time).slice(-cap);
}

function tradeOrder(a: Trade, b: Trade): number {
  if (a.event_time !== b.event_time) return b.event_time - a.event_time;
  const ia = Number(a.trade_id);
  const ib = Number(b.trade_id);
  if (Number.isFinite(ia) && Number.isFinite(ib) && ia !== ib) return ib - ia;
  return a.trade_id < b.trade_id ? 1 : a.trade_id > b.trade_id ? -1 : 0;
}

/** Newest first, one row per trade id. A row with `ingest_time` wins over one without. */
export function mergeTrades(known: Trade[], incoming: Trade[], cap: number): Trade[] {
  const byId = new Map<string, Trade>();
  for (const trade of known) byId.set(trade.trade_id, trade);
  for (const trade of incoming) {
    const previous = byId.get(trade.trade_id);
    if (!previous || previous.ingest_time === undefined) byId.set(trade.trade_id, trade);
  }
  return [...byId.values()].sort(tradeOrder).slice(0, cap);
}

/**
 * The minutes Flink has not closed yet, assembled from the 1 s candles already emitted,
 * exactly as the gateway does for GET /candles?interval=1m. Marked `closed: false`.
 */
export function openMinutes(closedMinutes: Candle[], seconds: Candle[]): Candle[] {
  const lastClosed = closedMinutes[closedMinutes.length - 1];
  const since = lastClosed ? lastClosed.time + INTERVAL_MS["1m"] : 0;
  const open: Candle[] = [];
  let current: Candle | null = null;
  for (const second of seconds) {
    if (second.time < since) continue;
    const minute = Math.floor(second.time / 60_000) * 60_000;
    if (!current || current.time !== minute) {
      current = { ...second, time: minute, closed: false };
      open.push(current);
      continue;
    }
    current.high = Math.max(current.high, second.high);
    current.low = Math.min(current.low, second.low);
    current.close = second.close;
    current.volume += second.volume;
    current.quote_volume += second.quote_volume;
    current.trade_count += second.trade_count;
    current.buy_volume += second.buy_volume;
    current.sell_volume += second.sell_volume;
    current.vwap = current.volume > 0 ? current.quote_volume / current.volume : current.close;
  }
  // The gateway keeps the 5 newest open minutes; so does this.
  return open.slice(-5);
}

/** Closed 1 min candles followed by the minutes still being built. */
export function minuteSeries(closedMinutes: Candle[], seconds: Candle[]): Candle[] {
  return [...closedMinutes, ...openMinutes(closedMinutes, seconds)];
}

export interface Slot {
  time: number;
  /** Null: no trade in this window, so no candle. Nothing is interpolated. */
  candle: Candle | null;
}

/**
 * One slot per window between the first and the last candle. Windows without a trade stay
 * empty, so a quiet second is a visible hole and not a flat candle. A hole longer than
 * `maxGap` windows is collapsed to a single empty slot (a stopped collector would otherwise
 * push the candles off the screen).
 */
export function slots(candles: Candle[], interval: Interval, maxGap = 120): Slot[] {
  const step = INTERVAL_MS[interval];
  const out: Slot[] = [];
  let previous: Candle | null = null;
  for (const candle of candles) {
    if (previous) {
      const missing = Math.round((candle.time - previous.time) / step) - 1;
      if (missing > maxGap) {
        out.push({ time: candle.time - step, candle: null });
      } else {
        for (let i = 1; i <= missing; i++) {
          out.push({ time: previous.time + i * step, candle: null });
        }
      }
    }
    out.push({ time: candle.time, candle });
    previous = candle;
  }
  return out;
}

/**
 * The minutes that lie whole between two instants. A recording starts and stops inside a
 * minute, and the end of a replay closes that last one early: its candle holds only part of
 * the trades and would read as a drop. Without bounds, every candle is kept.
 */
export function fullMinutes(minutes: Candle[], from?: number, to?: number): Candle[] {
  return minutes.filter(
    (candle) =>
      (from === undefined || candle.time >= from) &&
      (to === undefined || candle.time + 60_000 <= to),
  );
}

export function quantile(sorted: number[], q: number): number | null {
  if (sorted.length === 0) return null;
  const position = (sorted.length - 1) * q;
  const low = Math.floor(position);
  const high = Math.ceil(position);
  return sorted[low] + (sorted[high] - sorted[low]) * (position - low);
}

export function median(values: number[]): number | null {
  return quantile([...values].sort((a, b) => a - b), 0.5);
}

export interface BasisPoint {
  time: number;
  /** (USDT-USD price - 1) * 10 000. */
  bps: number;
}

/** The price of USDT in USD as basis points away from parity, one point per traded second. */
export function basisSeries(usdtUsdSeconds: Candle[]): BasisPoint[] {
  return usdtUsdSeconds.map((c) => ({ time: c.time, bps: (c.vwap - 1) * 10_000 }));
}

export interface GapRow {
  time: number;
  gapBps: number;
  /** Basis at or before this second (the last second USDT-USD traded), null before the first one. */
  basisBps: number | null;
  /** gap - basis: what the stablecoin price does not explain. */
  restBps: number | null;
}

/** As-of join of the gap with the stablecoin basis: each second takes the last known basis. */
export function joinBasis(points: SpreadPoint[], basis: BasisPoint[]): GapRow[] {
  const rows: GapRow[] = [];
  let index = -1;
  for (const point of points) {
    while (index + 1 < basis.length && basis[index + 1].time <= point.time) index += 1;
    const basisBps = index >= 0 ? basis[index].bps : null;
    rows.push({
      time: point.time,
      gapBps: point.gap_bps,
      basisBps,
      restBps: basisBps === null ? null : point.gap_bps - basisBps,
    });
  }
  return rows;
}
