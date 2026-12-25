#!/usr/bin/env node
/**
 * Records a session: real answers of the gateway, saved under web/public/recorded/ so the
 * dashboard has something true to show when the gateway cannot be reached. The site names
 * it a recorded session everywhere and never presents it as live.
 *
 * Usual run, from the repository root:
 *
 *   make up                 # start the pipeline (about one minute)
 *   make web-record         # in one terminal: waits for trades, then samples the metrics
 *   make replay             # in another: replays the capture at recorded speed (7 minutes)
 *
 * While trades arrive the script keeps one answer of GET /pipeline/metrics every 5 s (the
 * Pipeline page draws them). When the data stops arriving, it saves GET /symbols, and for
 * every market GET /candles in 1 min and in 1 s and GET /trades/recent, then GET /spread for
 * the four shared assets and GET /anomalies. It reads only: nothing is written to the
 * pipeline.
 *
 * The metrics that are saved describe the pipeline at work: metrics.json is the last sample
 * taken while trades were still arriving, and the history ends there. The samples taken
 * after the last trade are dropped, because they show an artefact of a finite replay (a
 * store that ages, a rate that decays, and a watermark that the sentinel of the replayer
 * moved past the clock). Candles, trades, gaps and flags are saved after the end, when
 * they are complete.
 *
 *   node scripts/record-session.mjs [--gateway URL] [--out DIR] [--wait S] [--max S]
 *                                   [--source "text"]
 *
 * --wait: how long to wait for the first trades before saving what the store already holds
 *         (default 180 s). --max: the longest it samples (default 900 s).
 * It stays far below the gateway's rate limit: 12 requests per minute, then about 40 at once.
 */
import { mkdir, readdir, rename, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { whileArriving } from "./session-samples.mjs";

const here = path.dirname(fileURLToPath(import.meta.url));

function option(name, fallback) {
  const index = process.argv.indexOf("--" + name);
  return index === -1 ? fallback : process.argv[index + 1];
}

const GATEWAY = option(
  "gateway",
  process.env.NEXT_PUBLIC_API_BASE_URL || "http://127.0.0.1:9280",
).replace(/\/+$/, "");
const OUT = path.resolve(here, "..", option("out", "public/recorded"));
const WAIT_S = Number(option("wait", "180"));
const MAX_S = Number(option("max", "900"));
const SOURCE = option("source", "");

const SAMPLE_MS = 5000;
// The newest row is older than one sampling period plus a second: the feed has ended (during
// the live runs the newest row was never older than 0.9 s).
const ENDED_AFTER_MS = SAMPLE_MS + 1000;
const SHARED_BASES = ["BTC", "ETH", "SOL", "XRP"];
const LIMITS = { "1m": 300, "1s": 600, trades: 60, spread: 900, anomalies: 200 };

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const clock = () => new Date().toISOString().slice(11, 19);
const log = (text) => console.log(`[${clock()} UTC] ${text}`);

async function get(pathname, params = {}) {
  const url = new URL(GATEWAY + pathname);
  for (const [key, value] of Object.entries(params)) url.searchParams.set(key, String(value));
  for (let attempt = 1; ; attempt += 1) {
    const response = await fetch(url, { signal: AbortSignal.timeout(10000) });
    if (response.status === 429 && attempt <= 3) {
      const retry = Number(response.headers.get("retry-after") ?? "5");
      log(`rate limited on ${pathname}, waiting ${retry} s`);
      await sleep((retry + 1) * 1000);
      continue;
    }
    if (!response.ok) throw new Error(`${url.pathname}${url.search}: HTTP ${response.status}`);
    return response.json();
  }
}

const isFresh = (metrics) =>
  metrics.freshness_ms !== null && metrics.freshness_ms <= ENDED_AFTER_MS;

let stop = false;
process.on("SIGINT", () => {
  if (stop) process.exit(130);
  stop = true;
  log("interrupted: saving what was sampled so far (interrupt again to abort)");
});

// ---------------------------------------------------------------- 1. sample the metrics
let first;
try {
  first = await get("/pipeline/metrics");
} catch (error) {
  console.error(`The gateway at ${GATEWAY} cannot be reached: ${error.message}`);
  console.error("Start the pipeline first: make up, then make replay.");
  process.exit(1);
}

let history = [];
let ended = null;
let current = first;
const started = Date.now();
log(`gateway ${GATEWAY} answers; sampling GET /pipeline/metrics every ${SAMPLE_MS / 1000} s`);
if (!isFresh(first)) log(`no trade is arriving yet: run "make replay" now (waiting up to ${WAIT_S} s)`);

while (!stop) {
  const elapsed = (Date.now() - started) / 1000;
  if (isFresh(current)) {
    if (history.length === 0) log("trades are arriving: recording");
    history.push(current);
    if (history.length % 12 === 0) {
      log(
        `${history.length} samples, ${current.throughput.events_per_second} trades per second, ` +
          `p50 ${current.latency_ms.end_to_end.p50} ms end to end`,
      );
    }
  } else if (history.length > 0) {
    log("the data stopped arriving: the replay has ended");
    ended = current;
    break;
  } else if (elapsed > WAIT_S) {
    log(`no trade arrived in ${WAIT_S} s: saving what the store already holds`);
    break;
  }
  if (elapsed > MAX_S) {
    log(`sampled for ${MAX_S} s: stopping here`);
    break;
  }
  await sleep(SAMPLE_MS);
  try {
    current = await get("/pipeline/metrics");
  } catch (error) {
    log(`a sample failed (${error.message}): keeping the previous ones`);
  }
}

// Keep the pipeline at work: drop the samples taken after the last trade.
if (history.length > 0) {
  const kept = whileArriving(history, ended);
  if (kept.length === 0) {
    log("warning: no sample was taken while trades were arriving, keeping the first one");
    history = history.slice(0, 1);
  } else {
    if (kept.length < history.length) {
      log(`${history.length - kept.length} samples taken after the last trade are left out`);
    }
    history = kept;
  }
}

// Give the last windows the time to close and reach ClickHouse (watermark, then flush).
if (history.length > 0) await sleep(8000);

// ---------------------------------------------------------------- 2. save the answers
const symbols = await get("/symbols");
if (!Array.isArray(symbols) || symbols.length === 0) {
  console.error("GET /symbols is empty: the store holds no closed 1 min candle. Nothing saved.");
  console.error("Run make replay and wait at least two minutes before recording.");
  process.exit(1);
}

const files = new Map();
const put = (name, value) => files.set(name, JSON.stringify(value));

const metrics = history.length > 0 ? history[history.length - 1] : current;
put("symbols.json", symbols);
put("metrics.json", metrics);
put("metrics-history.json", history.length > 0 ? history : [metrics]);

let dataFrom = Infinity;
let dataTo = 0;
let seconds = 0;
for (const market of symbols) {
  const query = { exchange: market.exchange, symbol: market.symbol };
  const id = `${market.exchange}-${market.symbol}`;
  const minute = await get("/candles", { ...query, interval: "1m", limit: LIMITS["1m"] });
  const second = await get("/candles", { ...query, interval: "1s", limit: LIMITS["1s"] });
  const trades = await get("/trades/recent", { ...query, limit: LIMITS.trades });
  put(`candles-1m-${id}.json`, minute);
  put(`candles-1s-${id}.json`, second);
  put(`trades-${id}.json`, trades);
  for (const candle of second.candles) {
    dataFrom = Math.min(dataFrom, candle.time);
    dataTo = Math.max(dataTo, candle.time + 1000);
  }
  seconds += second.candles.length;
  log(`${id}: ${minute.candles.length} candles of 1 min, ${second.candles.length} of 1 s, ${trades.trades.length} trades`);
}

let points = 0;
for (const base of SHARED_BASES) {
  const spread = await get("/spread", { base, limit: LIMITS.spread });
  put(`spread-${base}.json`, spread);
  points += spread.points.length;
}
const anomalies = await get("/anomalies", { limit: LIMITS.anomalies });
put("anomalies.json", anomalies);

const replayed = metrics.collector.length === 0;
const session = {
  kind: "riptide-recorded-session",
  version: 1,
  recorded_at: Date.now(),
  gateway: GATEWAY,
  source:
    SOURCE ||
    (replayed
      ? "a capture of real public trades of Binance and Coinbase (captures/sample.jsonl.gz), replayed through the whole pipeline at recorded speed with make replay"
      : "the live collector reading the public trade feeds of Binance and Coinbase"),
  data_from: Number.isFinite(dataFrom) ? dataFrom : 0,
  data_to: dataTo,
  trades: symbols.reduce((total, market) => total + market.trades, 0),
  metrics_note: replayed
    ? "Pipeline metrics sampled every 5 s while the capture was being replayed, up to the last sample taken while trades were still arriving. Exchange to collector latency is the delay recorded on the day of the capture; collector to ClickHouse latency was measured during this replay."
    : "Pipeline metrics sampled every 5 s while the collector was running.",
  markets: symbols.map((market) => ({ exchange: market.exchange, symbol: market.symbol })),
  bases: SHARED_BASES,
};
put("session.json", session);

// Write next to the target, then swap: a failed run never leaves half a session behind.
const staging = OUT + ".tmp-" + process.pid;
await rm(staging, { recursive: true, force: true });
await mkdir(staging, { recursive: true });
let bytes = 0;
for (const [name, text] of files) {
  await writeFile(path.join(staging, name), text + "\n");
  bytes += text.length + 1;
}
await rm(OUT, { recursive: true, force: true });
await rename(staging, OUT);

const written = await readdir(OUT);
log(
  `recorded session saved: ${written.length} files, ${(bytes / 1024).toFixed(0)} KiB, in ${OUT}`,
);
log(
  `${session.trades} trades in ${symbols.length} markets, ${seconds} candles of 1 s, ` +
    `${points} gap points, ${anomalies.anomalies.length} anomaly flags, ` +
    `${files.get("metrics-history.json") ? JSON.parse(files.get("metrics-history.json")).length : 0} metric samples`,
);
if (history.length === 0) {
  log("warning: no live sample was taken, the Pipeline page will show one stale answer only");
}
