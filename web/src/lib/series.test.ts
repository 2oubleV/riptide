import { describe, expect, it } from "vitest";

import type { Candle, SpreadPoint, Trade } from "./schemas";
import {
  basisSeries,
  fullMinutes,
  insertCandle,
  joinBasis,
  median,
  mergeCandles,
  mergeTrades,
  minuteSeries,
  openMinutes,
  slots,
} from "./series";

function candle(time: number, patch: Partial<Candle> = {}): Candle {
  return {
    time,
    open: 100,
    high: 101,
    low: 99,
    close: 100.5,
    volume: 2,
    quote_volume: 200,
    trade_count: 4,
    vwap: 100,
    buy_volume: 1.5,
    sell_volume: 0.5,
    closed: true,
    ...patch,
  };
}

function trade(id: string, eventTime: number, patch: Partial<Trade> = {}): Trade {
  return {
    trade_id: id,
    price: 100,
    qty: 1,
    side: "buy",
    event_time: eventTime,
    inserted_at: eventTime + 500,
    ...patch,
  };
}

describe("slots", () => {
  it("leaves a window without a trade empty instead of inventing a candle", () => {
    const out = slots([candle(1000), candle(4000)], "1s");
    expect(out.map((slot) => slot.time)).toEqual([1000, 2000, 3000, 4000]);
    expect(out.map((slot) => slot.candle !== null)).toEqual([true, false, false, true]);
  });

  it("collapses a very long hole to a single empty slot", () => {
    const out = slots([candle(0), candle(1_000_000)], "1s");
    expect(out).toHaveLength(3);
    expect(out[1]).toEqual({ time: 999_000, candle: null });
  });

  it("returns nothing for no candle", () => {
    expect(slots([], "1m")).toEqual([]);
  });
});

describe("open minute", () => {
  const closed = [candle(0), candle(60_000)];
  const seconds = [
    candle(119_000, { close: 1 }), // belongs to a closed minute: ignored
    candle(120_000, { open: 10, high: 12, low: 9, close: 11, volume: 1, quote_volume: 10, trade_count: 2, buy_volume: 1, sell_volume: 0 }),
    candle(125_000, { open: 11, high: 15, low: 8, close: 14, volume: 3, quote_volume: 42, trade_count: 5, buy_volume: 1, sell_volume: 2 }),
  ];

  it("is assembled from the 1 s candles after the last closed minute", () => {
    const open = openMinutes(closed, seconds);
    expect(open).toHaveLength(1);
    expect(open[0]).toMatchObject({
      time: 120_000,
      open: 10,
      high: 15,
      low: 8,
      close: 14,
      volume: 4,
      quote_volume: 52,
      trade_count: 7,
      buy_volume: 2,
      sell_volume: 2,
      closed: false,
    });
    expect(open[0].vwap).toBeCloseTo(13, 12);
  });

  it("does not modify the 1 s candles it reads", () => {
    const before = JSON.stringify(seconds);
    openMinutes(closed, seconds);
    expect(JSON.stringify(seconds)).toBe(before);
  });

  it("follows the closed minutes in the series", () => {
    const series = minuteSeries(closed, seconds);
    expect(series.map((c) => [c.time, c.closed])).toEqual([
      [0, true],
      [60_000, true],
      [120_000, false],
    ]);
  });
});

describe("merging", () => {
  it("inserts a candle in order and replaces one with the same time", () => {
    const list = [candle(1000), candle(3000)];
    insertCandle(list, candle(2000), 10);
    insertCandle(list, candle(3000, { close: 7 }), 10);
    insertCandle(list, candle(4000), 10);
    expect(list.map((c) => c.time)).toEqual([1000, 2000, 3000, 4000]);
    expect(list[2].close).toBe(7);
  });

  it("keeps the newest candles when the cap is reached", () => {
    const list = [candle(1000), candle(2000)];
    insertCandle(list, candle(3000), 2);
    expect(list.map((c) => c.time)).toEqual([2000, 3000]);
  });

  it("merges two candle lists, the incoming one winning a tie", () => {
    const merged = mergeCandles([candle(1000), candle(2000)], [candle(2000, { close: 9 }), candle(3000)], 10);
    expect(merged.map((c) => c.time)).toEqual([1000, 2000, 3000]);
    expect(merged[1].close).toBe(9);
  });

  it("orders trades newest first and keeps one row per trade id", () => {
    const known = [trade("2", 2000, { ingest_time: 2100 }), trade("1", 1000, { ingest_time: 1100 })];
    const incoming = [trade("3", 3000), trade("2", 2000)];
    const merged = mergeTrades(known, incoming, 10);
    expect(merged.map((t) => t.trade_id)).toEqual(["3", "2", "1"]);
    // The full row (with ingest_time) is kept over the sampled one.
    expect(merged[1].ingest_time).toBe(2100);
  });
});

describe("basis", () => {
  it("is the distance of USDT-USD from parity in basis points", () => {
    const series = basisSeries([candle(1000, { vwap: 0.9991 })]);
    expect(series[0].time).toBe(1000);
    expect(series[0].bps).toBeCloseTo(-9, 9);
  });

  it("joins the gap with the last known basis, never a later one", () => {
    const point = (time: number, gapBps: number): SpreadPoint => ({
      time,
      exchange_a: "binance",
      symbol_a: "BTC-USDT",
      price_a: 100,
      exchange_b: "coinbase",
      symbol_b: "BTC-USD",
      price_b: 100,
      gap: 0,
      gap_bps: gapBps,
    });
    const rows = joinBasis(
      [point(1000, -5), point(3000, -6), point(6000, -7)],
      [
        { time: 2000, bps: -9 },
        { time: 5000, bps: -8 },
      ],
    );
    expect(rows.map((row) => row.basisBps)).toEqual([null, -9, -8]);
    expect(rows.map((row) => row.restBps)).toEqual([null, 3, 1]);
    expect(rows.map((row) => row.gapBps)).toEqual([-5, -6, -7]);
  });

  it("computes a median", () => {
    expect(median([3, 1, 2])).toBe(2);
    expect(median([4, 1, 2, 3])).toBe(2.5);
    expect(median([])).toBeNull();
  });
});

describe("full minutes", () => {
  const minutes = [0, 60_000, 120_000, 180_000].map((time) => candle(time));

  it("leaves out the minutes a recording starts and stops in", () => {
    expect(fullMinutes(minutes, 37_000, 218_000).map((c) => c.time)).toEqual([60_000, 120_000]);
  });

  it("keeps a minute that ends exactly with the recording", () => {
    expect(fullMinutes(minutes, 60_000, 180_000).map((c) => c.time)).toEqual([60_000, 120_000]);
  });

  it("keeps every closed minute without a recording", () => {
    expect(fullMinutes(minutes)).toEqual(minutes);
  });
});
