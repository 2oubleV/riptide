import { describe, expect, it } from "vitest";

import { newestInsert, whileArriving } from "./session-samples.mjs";

const END = 1_000_000;
/** A sample generated `at` ms after the last trade (negative: before), as the gateway would answer. */
function sample(at, lastInsertBefore = 250, watermarkDelay = 2800) {
  const generated = END + at;
  const newest = at < 0 ? generated - lastInsertBefore : END;
  return {
    generated_at: generated,
    freshness_ms: generated - newest,
    flink: { watermark_delay_ms: watermarkDelay },
  };
}

describe("whileArriving", () => {
  it("reads the time of the last insert from an answer", () => {
    expect(newestInsert(sample(7900))).toBe(END);
    expect(newestInsert({ generated_at: 5, freshness_ms: null })).toBeNull();
  });

  it("drops the samples taken after the last trade", () => {
    const history = [sample(-12100), sample(-7100), sample(-2100), sample(2900, 0, -91000)];
    const kept = whileArriving(history, sample(7900, 0, -86000));
    expect(kept.map((s) => s.generated_at - END)).toEqual([-12100, -7100, -2100]);
  });

  it("drops a sample taken less than a second before the end", () => {
    const history = [sample(-5400), sample(-400)];
    expect(whileArriving(history, sample(4600)).map((s) => s.generated_at - END)).toEqual([-5400]);
  });

  it("drops a sample whose watermark is ahead of the clock, whenever it was taken", () => {
    const history = [sample(-9000), sample(-4000, 250, -80000)];
    expect(whileArriving(history, null)).toHaveLength(1);
  });

  it("keeps everything when the sampling stopped while the feed was running", () => {
    const history = [sample(-9000), sample(-4000)];
    expect(whileArriving(history, null)).toHaveLength(2);
  });

  it("keeps a sample without a Flink watermark yet", () => {
    const early = { generated_at: END - 60000, freshness_ms: 300, flink: { watermark_delay_ms: null } };
    expect(whileArriving([early], sample(7900))).toEqual([early]);
  });
});
