import { describe, expect, it } from "vitest";

import { autoRange, FULL_SPACING } from "./chart-range";

const WIDTH = 1000;
/** Pixel of the centre of slot `index` for a range over a plot `width` wide. */
function centre(range: { from: number; to: number }, index: number, width = WIDTH): number {
  return (index - (range.from - 0.5)) * spacing(range, width);
}
/** lightweight-charts shows the slots `from` to `to` in full: `to - from + 1` slots. */
function spacing(range: { from: number; to: number }, width = WIDTH): number {
  return width / (range.to - range.from + 1);
}

describe("autoRange", () => {
  it("shows a few one minute candles across the whole plot", () => {
    for (const count of [2, 3, 8, 20]) {
      const range = autoRange(count, WIDTH, "1m");
      const first = centre(range, 0);
      const last = centre(range, count - 1);
      const slot = spacing(range);
      // Half a slot plus the air on each side: nothing is cut, nothing is left empty.
      expect(first - slot / 2, String(count)).toBeCloseTo(12, 6);
      expect(WIDTH - (last + slot / 2), String(count)).toBeCloseTo(20, 6);
    }
  });

  it("puts a single candle in the middle of its room", () => {
    const range = autoRange(1, WIDTH, "1m");
    expect(centre(range, 0)).toBeCloseTo(12 + (WIDTH - 32) / 2, 6);
  });

  it("behaves the same for 3 candles as for 300 once the plot is full: 8 px, newest on the right", () => {
    const few = autoRange(3, WIDTH, "1m");
    expect(spacing(few)).toBeGreaterThan(300);
    const many = autoRange(300, WIDTH, "1m");
    expect(spacing(many)).toBeCloseTo(FULL_SPACING, 6);
    expect(WIDTH - centre(many, 299)).toBeCloseTo(20 + FULL_SPACING / 2, 6);
    expect(many.from).toBeGreaterThan(0);
  });

  it("keeps one second candles at 28 px at most, from the left", () => {
    const range = autoRange(5, WIDTH, "1s");
    expect(spacing(range)).toBeCloseTo(28, 6);
    expect(centre(range, 0) - 14).toBeCloseTo(12, 6);
    expect(centre(range, 4)).toBeLessThan(WIDTH / 2);
  });

  it("then fits the one second candles, then follows the newest", () => {
    const fitted = autoRange(60, WIDTH, "1s");
    expect(spacing(fitted)).toBeCloseTo((WIDTH - 32) / 60, 6);
    expect(WIDTH - (centre(fitted, 59) + spacing(fitted) / 2)).toBeCloseTo(20, 6);
    const full = autoRange(600, WIDTH, "1s");
    expect(spacing(full)).toBeCloseTo(FULL_SPACING, 6);
    expect(WIDTH - centre(full, 599)).toBeCloseTo(20 + FULL_SPACING / 2, 6);
  });

  it("moves without a jump from one case to the next", () => {
    for (const interval of ["1s", "1m"] as const) {
      let previous = autoRange(1, WIDTH, interval);
      for (let count = 2; count <= 200; count++) {
        const range = autoRange(count, WIDTH, interval);
        // The newest candle never moves left by more than one slot of the previous view.
        const before = centre(previous, count - 2);
        const after = centre(range, count - 1);
        expect(after - before, `${interval} ${count}`).toBeLessThanOrEqual(spacing(previous) + 1e-6);
        expect(after, `${interval} ${count}`).toBeLessThanOrEqual(WIDTH - 20);
        previous = range;
      }
    }
  });

  it("never asks for a slot wider than half the plot, whatever the width", () => {
    // The library fails an assertion when one slot is wider than the plot: `to - from` of
    // 1 at least means two slots across the plot at least.
    for (const interval of ["1s", "1m"] as const) {
      for (const width of [0.5, 1, 2, 3, 7, 15, 16, 17, 31, 33, 60, 99, 100, 234, 250, 1092, 4000]) {
        for (const count of [0, 1, 2, 3, 4, 5, 8, 30, 60, 137, 500, 5000]) {
          const range = autoRange(count, width, interval);
          const where = `${interval}, ${count} slots, ${width} px`;
          expect(Number.isFinite(range.from) && Number.isFinite(range.to), where).toBe(true);
          expect(range.to - range.from, where).toBeGreaterThanOrEqual(1 - 1e-9);
          expect(spacing(range, width), where).toBeLessThanOrEqual(width / 2 + 1e-9);
          // The newest candle is in the plot, at least its centre.
          if (count > 0) {
            const newest = centre(range, count - 1, width);
            expect(newest, where).toBeGreaterThanOrEqual(-1e-9);
            expect(newest, where).toBeLessThanOrEqual(width + 1e-9);
          }
        }
      }
    }
  });

  it("fits again when the plot becomes narrower than one slot of the view before", () => {
    // Three one minute candles on a desktop: slots of 353 px. The window then shrinks at
    // once to a phone (a plot of 234 px), to a collapsed column (58 px), to almost nothing.
    const desktop = autoRange(3, 1092, "1m");
    expect(spacing(desktop, 1092)).toBeCloseTo(1060 / 3, 6);
    for (const width of [234, 58, 20, 6]) {
      expect(spacing(desktop, 1092), String(width)).toBeGreaterThan(width);
      const range = autoRange(3, width, "1m");
      const slot = spacing(range, width);
      expect(slot, String(width)).toBeLessThanOrEqual(width / 2);
      // Every candle is still in the plot when it has room for three slots of 8 px.
      if (width >= 58) {
        expect(centre(range, 0, width) - slot / 2, String(width)).toBeGreaterThanOrEqual(0);
        expect(centre(range, 2, width) + slot / 2, String(width)).toBeLessThanOrEqual(width);
      }
    }
    // A phone keeps the usual air: 12 px on the left, 20 px on the right.
    const phone = autoRange(3, 234, "1m");
    expect(centre(phone, 0, 234) - spacing(phone, 234) / 2).toBeCloseTo(12, 6);
    expect(234 - (centre(phone, 2, 234) + spacing(phone, 234) / 2)).toBeCloseTo(20, 6);
  });

  it("holds a single candle to half the plot and keeps it in the middle", () => {
    for (const width of [1000, 234, 40]) {
      const range = autoRange(1, width, "1m");
      expect(spacing(range, width), String(width)).toBeCloseTo(width / 2, 6);
      const air = Math.min(12, width / 8) - Math.min(20, width / 5);
      expect(centre(range, 0, width), String(width)).toBeCloseTo(width / 2 + air / 2, 6);
    }
  });

  it("answers with a valid range for a plot without a width", () => {
    for (const width of [0, -76, Number.NaN, Number.POSITIVE_INFINITY]) {
      const range = autoRange(4, width, "1m");
      expect(Number.isFinite(range.from) && Number.isFinite(range.to), String(width)).toBe(true);
      expect(range.to - range.from, String(width)).toBeGreaterThanOrEqual(1);
    }
  });

  it("works on a phone and before the width is known", () => {
    const phone = autoRange(8, 290, "1m");
    expect(spacing(phone, 290)).toBeCloseTo((290 - 32) / 8, 6);
    expect(Number.isFinite(autoRange(8, 0, "1m").to)).toBe(true);
    expect(Number.isFinite(autoRange(0, 0, "1s").from)).toBe(true);
  });
});
