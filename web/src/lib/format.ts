/**
 * Number and time formatting. Deterministic on purpose (no locale API, always UTC), so the
 * server render and the browser agree and a figure on screen can be compared with the
 * gateway answer character for character.
 */

/** Narrow no-break space: the thousands separator used everywhere on this site. */
export const THIN = "\u202f";
/** Shown where the gateway returned null or nothing yet. */
export const MISSING = "n/a";

const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

function group(digits: string): string {
  return digits.replace(/\B(?=(\d{3})+(?!\d))/g, THIN);
}

/** Fixed decimals with grouped thousands: 49727.1 -> "49 727.10". */
export function fmtFixed(value: number, decimals: number): string {
  if (!Number.isFinite(value)) return MISSING;
  const fixed = Math.abs(value).toFixed(decimals);
  const [whole, fraction] = fixed.split(".");
  const sign = value < 0 && Number(fixed) !== 0 ? "\u2212" : "";
  return sign + group(whole) + (fraction ? "." + fraction : "");
}

export function fmtInt(value: number | null | undefined): string {
  return value === null || value === undefined ? MISSING : fmtFixed(Math.round(value), 0);
}

/** Decimals that keep every tick of a market visible, chosen from the price level. */
export function priceDecimals(price: number): number {
  const p = Math.abs(price);
  if (p >= 10) return 2;
  if (p >= 1) return 4;
  return 5;
}

export function fmtPrice(value: number | null | undefined, decimals?: number): string {
  if (value === null || value === undefined) return MISSING;
  return fmtFixed(value, decimals ?? priceDecimals(value));
}

/** Quantities in base units: small trades of BTC need five decimals, DOGE needs none. */
export function fmtQty(value: number | null | undefined): string {
  if (value === null || value === undefined) return MISSING;
  const v = Math.abs(value);
  return fmtFixed(value, v >= 1000 ? 0 : v >= 1 ? 3 : 5);
}

/** Signed basis points with two decimals: -9.8459 -> "−9.85". */
export function fmtBps(value: number | null | undefined): string {
  if (value === null || value === undefined) return MISSING;
  return fmtFixed(value, 2);
}

export function fmtSigned(value: number, decimals: number): string {
  const text = fmtFixed(value, decimals);
  return value > 0 && Number(value.toFixed(decimals)) !== 0 ? "+" + text : text;
}

/** Milliseconds as the gateway gives them: 7787 -> "7 787 ms". */
export function fmtMs(value: number | null | undefined): string {
  return value === null || value === undefined ? MISSING : fmtInt(value) + " ms";
}

export function fmtRate(value: number | null | undefined): string {
  if (value === null || value === undefined) return MISSING;
  return fmtFixed(value, value >= 100 ? 0 : 1);
}

export function fmtPercent(ratio: number | null | undefined, decimals = 0): string {
  if (ratio === null || ratio === undefined || !Number.isFinite(ratio)) return MISSING;
  // Family rule: the percent sign follows the number directly; units keep their space.
  return fmtFixed(ratio * 100, decimals) + "%";
}

export function fmtBytes(value: number | null | undefined): string {
  if (value === null || value === undefined) return MISSING;
  if (value < 1024) return fmtInt(value) + " B";
  if (value < 1024 * 1024) return fmtFixed(value / 1024, 1) + " KiB";
  return fmtFixed(value / (1024 * 1024), 1) + " MiB";
}

function two(n: number): string {
  return n < 10 ? "0" + n : String(n);
}

/** "18:53:27" (UTC). With `millis`, "18:53:27.512". Without `seconds`, "18:53". */
export function fmtTime(
  epochMs: number | null | undefined,
  options: { seconds?: boolean; millis?: boolean } = {},
): string {
  if (epochMs === null || epochMs === undefined) return MISSING;
  const d = new Date(epochMs);
  let text = two(d.getUTCHours()) + ":" + two(d.getUTCMinutes());
  if (options.seconds !== false) text += ":" + two(d.getUTCSeconds());
  if (options.millis) text += "." + String(d.getUTCMilliseconds()).padStart(3, "0");
  return text;
}

/** "24 Dec 2026" (UTC). */
export function fmtDate(epochMs: number | null | undefined): string {
  if (epochMs === null || epochMs === undefined) return MISSING;
  const d = new Date(epochMs);
  return d.getUTCDate() + " " + MONTHS[d.getUTCMonth()] + " " + d.getUTCFullYear();
}

/** "24 Dec 2026, 18:53 UTC". */
export function fmtDateTime(epochMs: number | null | undefined): string {
  if (epochMs === null || epochMs === undefined) return MISSING;
  return fmtDate(epochMs) + ", " + fmtTime(epochMs, { seconds: false }) + " UTC";
}

/** A duration a person reads at a glance: "0.4 s", "42 s", "3 min 20 s", "2 h 05 min", "3 days". */
export function fmtAge(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || !Number.isFinite(ms)) return MISSING;
  const value = Math.max(ms, 0);
  if (value < 10_000) return fmtFixed(value / 1000, 1) + " s";
  const seconds = Math.floor(value / 1000);
  if (seconds < 60) return seconds + " s";
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return minutes + " min " + two(seconds % 60) + " s";
  const hours = Math.floor(minutes / 60);
  if (hours < 48) return hours + " h " + two(minutes % 60) + " min";
  return Math.floor(hours / 24) + " days";
}

/** Durations of the pipeline itself: "3.5 s" above a second, "756 ms" below. */
export function fmtDuration(ms: number | null | undefined): string {
  if (ms === null || ms === undefined) return MISSING;
  if (Math.abs(ms) < 1000) return fmtInt(ms) + " ms";
  if (Math.abs(ms) < 60_000) return fmtFixed(ms / 1000, 1) + " s";
  // fmtAge has no sign: a long negative duration keeps its minus instead of reading as zero.
  return (ms < 0 ? "\u2212" : "") + fmtAge(Math.abs(ms));
}
