import { describe, expect, it } from "vitest";

import {
  fmtAge,
  fmtBps,
  fmtBytes,
  fmtDateTime,
  fmtDuration,
  fmtFixed,
  fmtInt,
  fmtMs,
  fmtPercent,
  fmtPrice,
  fmtQty,
  fmtRate,
  fmtTime,
  MISSING,
  THIN,
} from "./format";

describe("numbers", () => {
  it("groups thousands with a narrow no-break space", () => {
    expect(fmtFixed(49727.1, 2)).toBe(`49${THIN}727.10`);
    expect(fmtInt(79194)).toBe(`79${THIN}194`);
    expect(fmtInt(999)).toBe("999");
  });

  it("uses a real minus sign and never shows a negative zero", () => {
    expect(fmtBps(-9.8459)).toBe("\u22129.85");
    expect(fmtBps(-0.001)).toBe("0.00");
  });

  it("picks price decimals from the price level", () => {
    expect(fmtPrice(49772.16)).toBe(`49${THIN}772.16`);
    expect(fmtPrice(0.8161)).toBe("0.81610");
    expect(fmtPrice(1.2345)).toBe("1.2345");
  });

  it("formats quantities, rates, milliseconds and bytes", () => {
    expect(fmtQty(0.00112)).toBe("0.00112");
    expect(fmtQty(1.92)).toBe("1.920");
    expect(fmtRate(140.15)).toBe("140");
    expect(fmtRate(22.23)).toBe("22.2");
    expect(fmtMs(7787)).toBe(`7${THIN}787 ms`);
    expect(fmtBytes(208788)).toBe("203.9 KiB");
  });

  it("renders a missing value as n/a, not as zero", () => {
    expect(fmtInt(null)).toBe(MISSING);
    expect(fmtMs(null)).toBe(MISSING);
    expect(fmtBps(undefined)).toBe(MISSING);
    expect(fmtDuration(null)).toBe(MISSING);
  });
});

describe("times", () => {
  const t = Date.UTC(2026, 11, 24, 18, 53, 7, 12);

  it("always prints UTC", () => {
    expect(fmtTime(t)).toBe("18:53:07");
    expect(fmtTime(t, { millis: true })).toBe("18:53:07.012");
    expect(fmtTime(t, { seconds: false })).toBe("18:53");
    expect(fmtDateTime(t)).toBe("24 Dec 2026, 18:53 UTC");
  });

  it("prints ages and durations a person reads at a glance", () => {
    expect(fmtAge(400)).toBe("0.4 s");
    expect(fmtAge(42_000)).toBe("42 s");
    expect(fmtAge(200_000)).toBe("3 min 20 s");
    expect(fmtDuration(756)).toBe("756 ms");
    expect(fmtDuration(3525)).toBe("3.5 s");
  });

  it("writes a percentage with the sign against the number, units with a space", () => {
    expect(fmtPercent(0.493, 1)).toBe("49.3%");
    expect(fmtPercent(0.4)).toBe("40%");
    expect(fmtPercent(null)).toBe(MISSING);
    expect(fmtDuration(756)).toBe("756 ms");
  });

  it("keeps the sign of a negative duration, never shows it as zero", () => {
    expect(fmtDuration(-500)).toBe("\u2212500 ms");
    expect(fmtDuration(-80_068)).toBe("\u22121 min 20 s");
  });
});
