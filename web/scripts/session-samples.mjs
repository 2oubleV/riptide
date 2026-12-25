/**
 * Which samples of GET /pipeline/metrics a recorded session keeps (see record-session.mjs).
 */

// A sample counts as taken while trades were arriving when the last trade of the session
// reached the store at least this long after it.
const BEFORE_END_MS = 1000;

/** When the newest row of the store was inserted, as the answer itself says. */
export function newestInsert(metrics) {
  return metrics.freshness_ms === null ? null : metrics.generated_at - metrics.freshness_ms;
}

/**
 * The samples taken while trades were still arriving: those generated at least one second
 * before the last trade reached the store, with a watermark behind the clock. `after` is
 * the first answer taken once the data had stopped (it tells when the last trade arrived),
 * or null when the sampling was cut short while the feed was still running.
 */
export function whileArriving(samples, after) {
  const end = after ? newestInsert(after) : null;
  return samples.filter((sample) => {
    if (end !== null && sample.generated_at + BEFORE_END_MS > end) return false;
    const delay = sample.flink?.watermark_delay_ms;
    return delay === null || delay === undefined || delay >= 0;
  });
}
