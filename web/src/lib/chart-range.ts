/**
 * Which part of the time scale the candle chart shows when it is left to itself. Pure
 * arithmetic on a number of time slots and a plot width, in the "logical" units of the
 * chart library: slot i is centred on i and one unit wide.
 */
import type { Interval } from "./schemas";

/** A full plot: one candle every 8 px, the newest on the right. */
export const FULL_SPACING = 8;
/**
 * Air kept between the plot edges and the first and the newest candle, in pixels. On a very
 * narrow plot it shrinks with the plot (an eighth and a fifth of it at most).
 */
const AIR_LEFT = 12;
const AIR_RIGHT = 20;
/**
 * Widest time slot. One second candles arrive fast: they keep 28 px and fill the plot from
 * the left. One minute candles have no limit of their own: the few that exist share the
 * whole plot.
 */
const WIDEST_SLOT: Record<Interval, number> = { "1s": 28, "1m": Infinity };
/**
 * No slot is ever wider than half the plot, at any width. This is the limit the chart
 * library keeps by itself (its time scale fails an internal assertion as soon as one slot
 * is wider than the plot, for instance when a window shrinks at once from a desktop to a
 * phone width with three candles on screen). Staying inside it means the library applies
 * exactly what this rule asks for, and corrects itself during a resize before this rule
 * runs again.
 */
export const WIDEST_SHARE = 0.5;
/** Widest candle body and volume bar, whatever the room a slot has. */
export const WIDEST_MARK = 24;

/**
 * The view the chart keeps by itself, in every state, until the reader pans or zooms.
 * Fewer candles than the plot can hold: the visible range is the data, every candle in
 * view, the slots as wide as the plot allows. More: the newest candles at 8 px each, and
 * the view follows the newest one. The cases meet without a jump. A single one minute
 * candle, which the half plot limit keeps from filling the plot, sits in the middle.
 *
 * The answer is a logical range as lightweight-charts reads it: `{from, to}` shows the
 * slots `from` to `to` in full, so the plot runs from `from - 0.5` to `to + 0.5` and a
 * slot is `width / (to - from + 1)` wide. `to - from` is 1 at least, for every count and
 * every width, a plot of a few pixels included: the range is always one the library accepts.
 */
export function autoRange(count: number, plotWidth: number, interval: Interval) {
  // A plot without a width has nothing to show: the caller skips it. The rule still answers.
  const width = Number.isFinite(plotWidth) && plotWidth > 0 ? plotWidth : 800;
  const slots = Math.max(count, 1);
  const airLeft = Math.min(AIR_LEFT, width / 8);
  const airRight = Math.min(AIR_RIGHT, width / 5);
  const room = width - airLeft - airRight;
  const fit = room / slots;
  const spacing = Math.min(
    Math.max(Math.min(fit, WIDEST_SLOT[interval]), FULL_SPACING),
    width * WIDEST_SHARE,
  );
  const span = width / spacing;
  if (fit < FULL_SPACING) {
    // Right edge of the plot: the end of the newest slot, plus the air.
    const to = count - 1 + airRight / spacing;
    return { from: to - span + 1, to };
  }
  // Left edge of the plot: the start of the first slot, minus the air. One minute candles
  // that cannot use the whole room (a single one, held to half the plot) are centred in it;
  // one second candles fill it from the left by design.
  const unused = Math.max(room - slots * spacing, 0);
  const from = -(airLeft + (interval === "1m" ? unused / 2 : 0)) / spacing;
  return { from, to: from + span - 1 };
}
