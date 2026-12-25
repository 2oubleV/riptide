#!/usr/bin/env node
/**
 * Two checks of the running site, with headless Chromium (Playwright).
 *
 *   node scripts/verify.mjs numbers
 *     Figures on screen against their source: the gateway when it answers, the files of the
 *     recorded session when it does not. A closed 1 min candle (open, high, low, close,
 *     trade count), latency p50 and p99, one gap in basis points, and more. Equality is
 *     checked at the precision the page displays.
 *
 *   node scripts/verify.mjs live [--minutes 5]
 *     Needs a running replay or the live collector. Proves that the candle chart receives
 *     new candles over 30 s, that the whole visit of the four pages uses exactly one
 *     EventSource connection, and that the gateway never answers 429.
 *
 *   node scripts/verify.mjs layout
 *     No page scrolls sideways, at eight widths from 320 to 1920 px, in whatever state
 *     the site is in; navigation, provenance strip, main and footer share one centred
 *     column; and the browser contacts nothing but the site and the gateway.
 *
 *   node scripts/verify.mjs focus
 *     Tab through every page at 375 and 1000 px, light and dark: every element that takes
 *     focus shows a ring, and no ring is cut by a scrolling row, a panel or the edge of the
 *     page. Saves pictures of the first and the last page link with focus.
 *
 *   node scripts/verify.mjs spacing
 *     Labels and numbers that sit side by side (chart axes and legends, the candle readout,
 *     headline figures, the provenance strip, table cells) keep at least 8 px between them
 *     at nine widths from 375 to 1600 px.
 *
 *   node scripts/verify.mjs chart
 *     The candle chart shows its data and nothing else, in whichever state the site is.
 *     Fewer candles than the plot can hold: they span the plot (1 min) or fill it from the
 *     left at 28 px each (1 s), and no mark is wider than 24 px. A full plot: 8 px per
 *     candle, the newest on the right. Checked at 1440 and 390 px, on opening, after
 *     switching the interval by click, after a new candle (live), and after a pan (the
 *     view then stays where the reader put it until the axis is double clicked).
 *     Then the window changes size at once, in both intervals and both directions: from
 *     1440 px to a phone (375 px), to a collapsed column (200 px, a plot narrower than one
 *     slot of the view before), to 141 px (a plot of 3 px) and to 120 px (no plot left),
 *     and back each time; and the chart is hidden behind its table and shown again. Any uncaught exception or console
 *     error during the whole command fails it.
 *
 *   node scripts/verify.mjs hosts [--expect gateway|none] [--stay 35]
 *     A deployed site never calls the visitor's own machine. Opens every page under a
 *     host name that is not a development host (riptide.example, mapped to this machine
 *     inside Chromium only) and checks: recorded state, no request to anything but the
 *     site, no console message, even after staying longer than the 30 s probe period.
 *     Then opens http://localhost:3102: a default build must still call the gateway
 *     (--expect gateway, the default), a build made with NEXT_PUBLIC_API_BASE_URL=none
 *     must call nothing there either (--expect none).
 *
 * The site must already be running (pnpm build && pnpm start). Against a running gateway,
 * add --pace 1500 to layout, focus and spacing: they open many pages, and the gateway
 * allows 240 requests a minute.
 */
import { mkdir, readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { chromium } from "playwright";

const here = path.dirname(fileURLToPath(import.meta.url));

function option(name, fallback) {
  const index = process.argv.indexOf("--" + name);
  return index === -1 ? fallback : process.argv[index + 1];
}

const COMMAND = process.argv[2];
const SITE = option("site", "http://localhost:3102");
const GATEWAY = option(
  "gateway",
  process.env.NEXT_PUBLIC_API_BASE_URL || "http://127.0.0.1:9280",
).replace(/\/+$/, "");
const RECORDED = path.resolve(here, "../public/recorded");

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const clock = () => new Date().toISOString().slice(11, 19);
const log = (text) => console.log(`[${clock()} UTC] ${text}`);

async function gateway(pathname, params = {}) {
  const url = new URL(GATEWAY + pathname);
  for (const [key, value] of Object.entries(params)) url.searchParams.set(key, String(value));
  const response = await fetch(url, { signal: AbortSignal.timeout(8000) });
  if (!response.ok) throw new Error(`${pathname}: HTTP ${response.status}`);
  return response.json();
}

const recorded = async (file) => JSON.parse(await readFile(path.join(RECORDED, file), "utf8"));

/** The number a figure on screen stands for, and how many decimals it shows. */
function shown(text) {
  const clean = text.replace(/\u202f/g, "").replace(/\u2212/g, "-");
  const match = clean.match(/-?\d+(?:\.\d+)?/);
  if (!match) return { value: null, decimals: 0 };
  return { value: Number(match[0]), decimals: (match[0].split(".")[1] ?? "").length };
}

async function waitForMode(page) {
  await page.waitForSelector("[data-mode]:not([data-mode='connecting'])", { timeout: 25000 });
  return page.getAttribute("[data-mode]", "data-mode");
}

// ------------------------------------------------------------------------------ numbers
async function numbers() {
  const browser = await chromium.launch({ headless: true });
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
  const results = [];

  async function compare(name, selector, expected, source) {
    const text = ((await page.textContent(selector)) ?? "").trim();
    let ok;
    if (expected === null) {
      ok = text === "n/a";
    } else {
      const { value, decimals } = shown(text);
      ok = value !== null && Math.abs(value - Number(expected.toFixed(decimals))) < 1e-9;
    }
    results.push({ name, text, expected, source, ok });
  }

  try {
    await page.goto(SITE + "/?interval=1m", { waitUntil: "load" });
    const mode = await waitForMode(page);
    const live = mode === "live";
    const fromGateway = mode !== "recorded";
    log(`state of the site: ${mode}; figures are compared with ${fromGateway ? "the gateway at " + GATEWAY : "the recorded session in " + RECORDED}`);

    // 1. A closed 1 min candle of Binance BTC-USDT, in the table view of the chart.
    const market = { exchange: "binance", symbol: "BTC-USDT" };
    const minutes = fromGateway
      ? await gateway("/candles", { ...market, interval: "1m", limit: 6 })
      : await recorded("candles-1m-binance-BTC-USDT.json");
    const closed = minutes.candles.filter((candle) => candle.closed);
    const candle = closed[closed.length - 1];
    if (!candle) throw new Error("the source has no closed 1 min candle");
    await page.waitForSelector("[data-candles]:not([data-candles='0'])", { timeout: 20000 });
    await page.click("figure button:has-text('Table')");
    const row = `[data-candle-table='1m'] tr[data-time='${candle.time}']`;
    await page.waitForSelector(row, { timeout: 15000 });
    const minute = new Date(candle.time).toISOString().slice(11, 16);
    // The stream delivers a candle Flink has just closed 0.3 to 1.3 s after the store has
    // it. Until then the page shows that minute as the open one, assembled from 1 s candles
    // and labelled "open, not final": fewer trades, another close. A closed candle is
    // compared with a closed row, so the check gives the stream 5 s to deliver it; a row
    // that stays open is then reported as different.
    const asked = Date.now();
    await page
      .waitForFunction(
        (selector) => document.querySelector(selector)?.textContent.trim() === "closed",
        `${row} [data-field='closed']`,
        { timeout: 5000 },
      )
      .catch(() => {});
    if (Date.now() - asked > 150) {
      log(`minute of ${minute}: the gateway had just closed it and the page still showed it open; compared ${Date.now() - asked} ms later, once the stream had delivered the closed candle`);
    }
    const candleSource = `${fromGateway ? "GET /candles" : "candles-1m-binance-BTC-USDT.json"}, BTC-USDT, minute of ${minute} UTC`;
    for (const field of ["open", "high", "low", "close", "trade_count"]) {
      await compare(`1 min candle, ${field}`, `${row} [data-field='${field}']`, candle[field], candleSource);
    }
    const state = ((await page.textContent(`${row} [data-field='closed']`)) ?? "").trim();
    results.push({ name: "1 min candle, state", text: state, expected: "closed", source: candleSource, ok: state === "closed" });

    // 2. An anomaly flag, on the market it was raised on.
    const anomalies = fromGateway
      ? await gateway("/anomalies", { limit: 200 })
      : await recorded("anomalies.json");
    const flag = anomalies.anomalies[0];
    if (flag) {
      await page.goto(`${SITE}/?market=${flag.exchange}:${flag.symbol}`, { waitUntil: "load" });
      const flagRow = `[data-anomaly-table] tr[data-time='${flag.time}']`;
      await page.waitForSelector(flagRow, { timeout: 20000 });
      await compare(
        "anomaly flag, z score",
        `${flagRow} [data-field='z_score']`,
        flag.z_score,
        `${fromGateway ? "GET /anomalies" : "anomalies.json"}, ${flag.symbol} at ${new Date(flag.time).toISOString().slice(11, 19)} UTC`,
      );
      const formula = ((await page.textContent("[data-figure='anomaly-formula']")) ?? "").trim();
      results.push({
        name: "anomaly formula",
        text: formula.slice(0, 40) + "...",
        expected: anomalies.formula.slice(0, 40) + "...",
        source: "formula of the same answer",
        ok: formula === anomalies.formula,
      });
    } else {
      log("no anomaly flag in the source: that figure is skipped");
    }

    // 3. The pipeline metrics: the answer the page itself received, or the recorded file.
    let metrics;
    if (fromGateway) {
      await page.goto(SITE + "/pipeline", { waitUntil: "load" });
      await page.waitForSelector("[data-pipeline-ready='true']", { timeout: 20000 });
      const response = await page.waitForResponse(
        (r) => r.url().startsWith(GATEWAY + "/pipeline/metrics") && r.status() === 200,
        { timeout: 15000 },
      );
      metrics = await response.json();
      await sleep(400);
    } else {
      metrics = await recorded("metrics.json");
      await page.goto(SITE + "/pipeline", { waitUntil: "load" });
      await page.waitForSelector("[data-pipeline-ready='true']", { timeout: 20000 });
    }
    const metricsSource = fromGateway
      ? `GET /pipeline/metrics, answer generated at ${new Date(metrics.generated_at).toISOString().slice(11, 19)} UTC`
      : "metrics.json";
    const lat = metrics.latency_ms;
    await compare("latency end to end, p50 (ms)", "[data-figure='latency-e2e-p50']", lat.end_to_end.p50, metricsSource);
    await compare("latency end to end, p99 (ms)", "[data-figure='latency-e2e-p99']", lat.end_to_end.p99, metricsSource);
    await compare("latency collector to ClickHouse, p50 (ms)", "[data-figure='latency-own-p50']", lat.collector_to_clickhouse.p50, metricsSource);
    await compare("latency collector to ClickHouse, p99 (ms)", "[data-figure='latency-own-p99']", lat.collector_to_clickhouse.p99, metricsSource);
    await compare("latency exchange to collector, p50 (ms)", "[data-figure='latency-before-p50']", lat.exchange_to_collector.p50, metricsSource);
    await compare("trades measured", "[data-figure='latency-samples']", lat.samples, metricsSource);
    await compare("trades per second, 60 s", "[data-figure='throughput-eps']", metrics.throughput.events_per_second, metricsSource);
    await compare("trades in 5 min", "[data-figure='trades-5m']", metrics.throughput.trades_5m, metricsSource);
    await compare("late trades, 5 min", "[data-figure='late-trades']", metrics.late_trades_5m, metricsSource);
    await compare("checkpoints completed", "[data-figure='checkpoints-completed']", metrics.flink.checkpoints_completed, metricsSource);
    await compare("strip, trades per second", "[data-figure='strip-exchanges']", metrics.throughput.events_per_second, metricsSource);

    // 4. One gap in basis points, in the table view of the BTC chart.
    await page.goto(SITE + "/spread", { waitUntil: "load" });
    await page.waitForSelector("[data-spread-ready='true']", { timeout: 20000 });
    const spread = fromGateway
      ? await gateway("/spread", { base: "BTC", limit: 900 })
      : await recorded("spread-BTC.json");
    // Not the very newest point: while live, the page may not have polled it yet.
    const point = spread.points[spread.points.length - (live ? 4 : 1)];
    if (!point) throw new Error("the source has no gap point for BTC");
    await page.click("figure:has-text('BTC: Coinbase') button:has-text('Table')");
    const gapRow = `[data-spread-table='BTC'] tr[data-time='${point.time}']`;
    await page.waitForSelector(gapRow, { timeout: 15000 });
    await compare(
      "gap BTC (bps)",
      `${gapRow} [data-field='gap_bps']`,
      point.gap_bps,
      `${fromGateway ? "GET /spread?base=BTC" : "spread-BTC.json"}, second of ${new Date(point.time).toISOString().slice(11, 19)} UTC`,
    );
    if (!live) {
      const eth = fromGateway
        ? await gateway("/spread", { base: "ETH", limit: 900 })
        : await recorded("spread-ETH.json");
      const newest = eth.points[eth.points.length - 1];
      await compare(
        "gap ETH, newest (bps)",
        "[data-spread-summary] tr[data-base='ETH'] [data-field='gap_bps']",
        newest.gap_bps,
        `${fromGateway ? "GET /spread?base=ETH" : "spread-ETH.json"}, newest point`,
      );
      await compare(
        "seconds compared, ETH",
        "[data-spread-summary] tr[data-base='ETH'] [data-field='points']",
        eth.points.length,
        "number of points of the same answer",
      );
    }
  } finally {
    await browser.close();
  }

  let failed = 0;
  for (const result of results) {
    if (!result.ok) failed += 1;
    console.log(
      `${result.ok ? "equal   " : "DIFFERENT"} ${result.name}: on screen "${result.text}", source ${JSON.stringify(result.expected)} (${result.source})`,
    );
  }
  console.log(`${results.length - failed} of ${results.length} figures on screen equal their source`);
  if (failed > 0 || results.length < 8) process.exit(1);
}

// --------------------------------------------------------------------------------- live
async function live() {
  const minutes = Number(option("minutes", "5"));
  const browser = await chromium.launch({ headless: true });
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  const page = await context.newPage();
  const cdp = await context.newCDPSession(page);
  await cdp.send("Network.enable");

  const events = { candle: 0, trade: 0, hello: 0, other: 0 };
  const streams = new Map(); // requestId -> open?
  let streamsOpened = 0;
  let maxOpen = 0;
  const gatewayRequests = [];
  const refused = [];
  const problems = [];

  cdp.on("Network.eventSourceMessageReceived", (event) => {
    if (event.eventName in events) events[event.eventName] += 1;
    else events.other += 1;
  });
  cdp.on("Network.requestWillBeSent", (event) => {
    const url = event.request.url;
    if (!url.startsWith(GATEWAY)) return;
    gatewayRequests.push(Date.now());
    if (new URL(url).pathname === "/stream") {
      streams.set(event.requestId, true);
      streamsOpened += 1;
      maxOpen = Math.max(maxOpen, [...streams.values()].filter(Boolean).length);
    }
  });
  const closed = (event) => {
    if (streams.has(event.requestId)) streams.set(event.requestId, false);
  };
  cdp.on("Network.loadingFinished", closed);
  cdp.on("Network.loadingFailed", closed);
  page.on("response", (response) => {
    if (response.status() === 429) refused.push(response.url());
    else if (response.status() >= 400) problems.push(`HTTP ${response.status()} ${response.url()}`);
  });
  page.on("pageerror", (error) => problems.push("page error: " + error.message));
  page.on("console", (message) => {
    if (message.type() === "error") problems.push("console error: " + message.text());
  });

  const chart = async () => ({
    candles: Number(await page.getAttribute("[data-candles]", "data-candles")),
    last: Number(await page.getAttribute("[data-candles]", "data-last-time")),
    counter: shown((await page.textContent("[data-figure='stream-candles']")) ?? "").value,
  });

  try {
    await page.goto(SITE + "/", { waitUntil: "load" });
    const mode = await waitForMode(page);
    if (mode !== "live") {
      throw new Error(`the site is in the ${mode} state: start "make replay" (or make live) first`);
    }
    await page.waitForSelector("[data-candles]:not([data-candles='0'])", { timeout: 20000 });
    await page.waitForSelector("[data-figure='stream-candles']", { timeout: 20000 });

    // 1. The chart receives candles through the stream for 30 s.
    const before = await chart();
    const eventsBefore = events.candle;
    await sleep(30000);
    const after = await chart();
    const received = events.candle - eventsBefore;
    const iso = (t) => new Date(t).toISOString().slice(11, 19);
    log(`candle events received on the stream in 30 s: ${received}`);
    log(`chart of BTC-USDT, 1 s: newest candle ${iso(before.last)} then ${iso(after.last)} UTC (${(after.last - before.last) / 1000} s later), ${before.candles} then ${after.candles} candles drawn`);
    log(`candles counted by the page from the stream: ${before.counter} then ${after.counter}`);
    if (received <= 0) problems.push("no candle event in 30 s");
    if (!(after.last > before.last)) problems.push("the newest candle of the chart did not advance in 30 s");
    if (!(after.counter > before.counter)) problems.push("the page's own stream counter did not advance");

    // 2. A visit of the four pages, through the navigation, for `minutes` minutes.
    const pages = [
      { label: "Cross exchange gap", ready: "[data-spread-ready='true']" },
      { label: "Pipeline", ready: "[data-pipeline-ready='true']" },
      { label: "Architecture", ready: "[data-diagram]" },
      { label: "Live market", ready: "[data-candles]:not([data-candles='0'])" },
    ];
    const end = Date.now() + minutes * 60_000 - 30_000;
    const stay = Math.max((end - Date.now()) / 8, 5000);
    let visits = 1;
    let lostLive = 0;
    while (Date.now() < end) {
      for (const target of pages) {
        if (Date.now() >= end) break;
        await page.click(`header nav:visible a:has-text("${target.label}")`);
        await page.waitForSelector(target.ready, { timeout: 20000 });
        visits += 1;
        await sleep(stay);
        const now = await page.getAttribute("[data-mode]", "data-mode");
        if (now !== "live") lostLive += 1;
      }
    }

    // Requests per minute, worst sliding window.
    let worst = 0;
    for (let i = 0, j = 0; i < gatewayRequests.length; i += 1) {
      while (gatewayRequests[i] - gatewayRequests[j] > 60_000) j += 1;
      worst = Math.max(worst, i - j + 1);
    }
    const open = [...streams.values()].filter(Boolean).length;
    log(`visit: ${visits} page views over ${minutes} min, ${gatewayRequests.length} requests to the gateway, at most ${worst} in any 60 s (limit 240)`);
    log(`EventSource connections opened during the whole visit: ${streamsOpened}; open at the end: ${open}; most open at once: ${maxOpen}`);
    log(`stream events in total: ${events.candle} candle, ${events.trade} trade, ${events.hello} hello`);
    log(`answers with status 429: ${refused.length}`);
    if (lostLive > 0) log(`note: the state was not "live" at ${lostLive} of the checks (the replay may have ended)`);
    if (streamsOpened !== 1 || open !== 1) problems.push(`expected exactly one EventSource, saw ${streamsOpened} opened and ${open} open`);
    if (refused.length > 0) problems.push(`${refused.length} answers with status 429, first: ${refused[0]}`);
  } finally {
    await browser.close();
  }

  if (problems.length > 0) {
    console.error(`${problems.length} problems:`);
    for (const problem of problems) console.error("  " + problem);
    process.exit(1);
  }
  console.log("live check passed: one stream, new candles on the chart, no 429");
}

const PAGES = [
  { path: "/", ready: "[data-candles]:not([data-candles='0'])" },
  { path: "/?interval=1m", ready: "[data-candles]:not([data-candles='0'])" },
  { path: "/spread", ready: "[data-spread-ready='true']" },
  { path: "/pipeline", ready: "[data-pipeline-ready='true']" },
  { path: "/architecture", ready: "[data-diagram]" },
];

// Against a running gateway every page view costs requests, and the gateway allows 240 a
// minute for all the clients of this machine together: --pace 1500 waits that many
// milliseconds before each page view. Answers with status 429 are counted and fail the check.
const PACE = Number(option("pace", "0"));
const refused = [];
const seenModes = new Set();

function watchRefusals(page) {
  page.on("response", (response) => {
    if (response.status() === 429) refused.push(response.url());
  });
}

function reportRefusals(problems) {
  if (refused.length > 0) {
    problems.push(`${refused.length} answers with status 429, for example ${refused[0]}`);
  }
}

async function open(context, target) {
  const page = await context.newPage();
  watchRefusals(page);
  if (PACE > 0) await sleep(PACE);
  await page.goto(SITE + target.path, { waitUntil: "load" });
  seenModes.add(await waitForMode(page));
  await page.waitForSelector(target.ready, { timeout: 20000 });
  await page.evaluate(() => document.fonts.ready);
  await sleep(700);
  return page;
}

// ------------------------------------------------------------------------------- layout
async function layout() {
  const pages = PAGES;
  const widths = [320, 375, 390, 768, 1024, 1440, 1600, 1920];
  const edges = new Map();
  const modes = new Set();
  const browser = await chromium.launch({ headless: true });
  const problems = [];
  const origins = new Map();
  let checks = 0;
  try {
    for (const width of widths) {
      const context = await browser.newContext({ viewport: { width, height: 900 } });
      for (const target of pages) {
        const page = await context.newPage();
        page.on("request", (request) => {
          const url = request.url();
          if (!url.startsWith("http")) return; // data: and blob: stay in the page
          const origin = new URL(url).origin;
          origins.set(origin, (origins.get(origin) ?? 0) + 1);
        });
        watchRefusals(page);
        if (PACE > 0) await sleep(PACE);
        await page.goto(SITE + target.path, { waitUntil: "load" });
        modes.add(await waitForMode(page));
        await page.waitForSelector(target.ready, { timeout: 20000 });
        await sleep(600);
        const overflow = await page.evaluate(
          () => document.documentElement.scrollWidth - document.documentElement.clientWidth,
        );
        checks += 1;
        if (overflow > 0) problems.push(`${target.path} at ${width} px scrolls sideways by ${overflow} px`);
        // One centred column: where the content of navigation, strip, main and footer starts.
        const lefts = await page.evaluate(() =>
          [...document.querySelectorAll(".column")]
            .filter((el) => el.getBoundingClientRect().width > 0)
            .map((el) => {
              const box = el.getBoundingClientRect();
              const style = getComputedStyle(el);
              return {
                left: box.left + parseFloat(style.paddingLeft),
                right: box.right - parseFloat(style.paddingRight),
              };
            }),
        );
        const pad = width < 640 ? 16 : 24;
        const left = Math.max((width - 1248) / 2, 0) + pad;
        const right = width - left;
        if (lefts.length < 4) problems.push(`${target.path} at ${width} px: ${lefts.length} columns found, expected at least 4`);
        for (const edge of lefts) {
          if (Math.abs(edge.left - left) > 0.5 || Math.abs(edge.right - right) > 0.5) {
            problems.push(`${target.path} at ${width} px: a column spans ${edge.left} to ${edge.right} px, expected ${left} to ${right}`);
          }
        }
        edges.set(width, `${left} to ${right}`);
        await page.close();
      }
      await context.close();
    }
  } finally {
    await browser.close();
  }
  reportRefusals(problems);
  log(`state of the site during the check: ${[...modes].join(", ")}`);
  const allowed = new Set([new URL(SITE).origin, new URL(GATEWAY).origin]);
  for (const [origin, count] of origins) {
    log(`${count} requests to ${origin}`);
    if (!allowed.has(origin)) problems.push(`the browser contacted ${origin}`);
  }
  if (problems.length > 0) {
    console.error(`${problems.length} problems:`);
    for (const problem of problems) console.error("  " + problem);
    process.exit(1);
  }
  log(`content of navigation, strip, main and footer, in px from the left: ${[...edges].map(([width, span]) => `${width}: ${span}`).join("; ")}`);
  console.log(`layout check passed: ${checks} page views at ${widths.join(", ")} px, none scrolls sideways, one centred column, no request outside the site and the gateway`);
}

// -------------------------------------------------------------------------------- focus
/** Runs in the page: the element that has focus, and what cuts its ring, if anything. */
function focusedRing() {
  const el = document.activeElement;
  if (!el || el === document.body || el === document.documentElement) return null;
  const style = getComputedStyle(el);
  const width = style.outlineStyle === "none" ? 0 : parseFloat(style.outlineWidth) || 0;
  const reach = Math.max(width + (parseFloat(style.outlineOffset) || 0), 0);
  const box = el.getBoundingClientRect();
  const ring = {
    left: box.left - reach,
    top: box.top - reach,
    right: box.right + reach,
    bottom: box.bottom + reach,
  };
  const cut = [];
  if (width === 0) cut.push("no focus ring");
  if (box.width === 0 || box.height === 0) cut.push("has no size");
  const over = (side, by, what) => {
    if (by > 0.5) cut.push(`${side} side cut by ${what} (${by.toFixed(1)} px)`);
  };
  for (let parent = el.parentElement; parent; parent = parent.parentElement) {
    if (parent === document.body || parent === document.documentElement) break;
    const overflow = getComputedStyle(parent);
    if (overflow.overflowX === "visible" && overflow.overflowY === "visible") continue;
    const outer = parent.getBoundingClientRect();
    const left = outer.left + parent.clientLeft;
    const top = outer.top + parent.clientTop;
    const what =
      parent.tagName.toLowerCase() + "." + String(parent.className).split(" ").slice(0, 3).join(".");
    if (overflow.overflowX !== "visible") {
      over("left", left - ring.left, what);
      over("right", ring.right - (left + parent.clientWidth), what);
    }
    if (overflow.overflowY !== "visible") {
      over("top", top - ring.top, what);
      over("bottom", ring.bottom - (top + parent.clientHeight), what);
    }
  }
  over("left", -ring.left, "the edge of the page");
  over("right", ring.right - document.documentElement.clientWidth, "the edge of the page");
  over("top", -ring.top, "the top of the window");
  over("bottom", ring.bottom - window.innerHeight, "the bottom of the window");
  const nav = el.closest("header nav");
  const text = (el.getAttribute("aria-label") || el.textContent || "").trim().replace(/\s+/g, " ");
  return {
    name: `${el.tagName.toLowerCase()} "${text.slice(0, 40)}"`,
    key: `${el.tagName}|${text}|${Math.round(box.left + window.scrollX)}|${Math.round(box.top + window.scrollY)}`,
    navLink: nav ? text : null,
    cut,
  };
}

async function focus() {
  const out = path.resolve(here, "..", option("out", ".screenshots"));
  await mkdir(out, { recursive: true });
  const browser = await chromium.launch({ headless: true });
  const problems = [];
  let stops = 0;
  let pictures = 0;
  try {
    for (const theme of ["light", "dark"]) {
      for (const width of [375, 1000]) {
        const context = await browser.newContext({
          viewport: { width, height: 900 },
          colorScheme: theme,
          reducedMotion: "reduce",
        });
        for (const target of PAGES) {
          const page = await open(context, target);
          const seen = new Set();
          for (let presses = 0; presses < 400; presses += 1) {
            await page.keyboard.press("Tab");
            const ring = await page.evaluate(focusedRing);
            if (!ring || seen.has(ring.key)) break;
            seen.add(ring.key);
            stops += 1;
            for (const cut of ring.cut) {
              problems.push(`${target.path} at ${width} px, ${theme}: ${ring.name}: ${cut}`);
            }
            if (target.path === "/" && (ring.navLink === "Live market" || ring.navLink === "Architecture")) {
              const which = ring.navLink === "Live market" ? "first" : "last";
              await page.screenshot({
                path: path.join(out, `focus-${width}-${theme}-${which}.png`),
                clip: { x: 0, y: 0, width, height: 130 },
              });
              pictures += 1;
            }
          }
          await page.close();
        }
        await context.close();
      }
    }
  } finally {
    await browser.close();
  }
  log(`${stops} focus stops checked, ${pictures} pictures of the navigation in ${out}`);
  log(`state of the site during the check: ${[...seenModes].join(", ")}`);
  reportRefusals(problems);
  if (problems.length > 0) {
    const unique = [...new Set(problems)];
    console.error(`${unique.length} problems:`);
    for (const problem of unique) console.error("  " + problem);
    process.exit(1);
  }
  console.log("focus check passed: every element that takes focus shows a whole ring, at 375 and 1000 px, light and dark");
}

// ------------------------------------------------------------------------------ spacing
/** Runs in the page: neighbours on one row that are closer than `min` px, or that overlap. */
function closeNeighbours(min) {
  const GROUPS = [
    ["header nav", "a"],
    ["section[aria-label='Where the numbers come from'] ol", "li > p, li a"],
    ["section[aria-label='Where the numbers come from'] [data-mode]", "p"],
    ["ul[data-legend]", ":scope > li"],
    ["p[data-readout]", ":scope > span"],
    ["figure > div:first-child", "h3, button"],
    ["[role='radiogroup'] > div", "p, button"],
    // The site's own tables: the candle chart library lays its canvases out in a table too.
    ["table.data-table tr", ":scope > th, :scope > td"],
    ["svg", "text"],
  ];
  const extent = (el) => {
    if (el.checkVisibility && !el.checkVisibility()) return null;
    let rects;
    if (el instanceof SVGElement) rects = [el.getBoundingClientRect()];
    else {
      const range = document.createRange();
      range.selectNodeContents(el);
      rects = [...range.getClientRects()];
    }
    rects = rects.filter((r) => r.width > 0.5 && r.height > 0.5);
    if (rects.length === 0) return null;
    return {
      left: Math.min(...rects.map((r) => r.left)),
      right: Math.max(...rects.map((r) => r.right)),
      top: Math.min(...rects.map((r) => r.top)),
      bottom: Math.max(...rects.map((r) => r.bottom)),
    };
  };
  const label = (el) => (el.textContent || "").trim().replace(/\s+/g, " ").slice(0, 28);
  const sets = [];
  for (const [groupSelector, itemSelector] of GROUPS) {
    for (const group of document.querySelectorAll(groupSelector)) {
      sets.push({ name: groupSelector, items: [...group.querySelectorAll(itemSelector)] });
    }
  }
  // Headline figures: every block that shares a row with one.
  const rows = new Set([...document.querySelectorAll("[data-tile]")].map((tile) => tile.parentElement));
  for (const row of rows) sets.push({ name: "headline figures", items: [...row.children] });

  const found = [];
  let measured = 0;
  for (const set of sets) {
    const items = set.items
      .map((el) => ({ el, box: extent(el) }))
      .filter((item) => item.box !== null);
    measured += items.length;
    for (let i = 0; i < items.length; i += 1) {
      for (let j = i + 1; j < items.length; j += 1) {
        const a = items[i];
        const b = items[j];
        if (a.el.contains(b.el) || b.el.contains(a.el)) continue;
        const shared = Math.min(a.box.bottom, b.box.bottom) - Math.max(a.box.top, b.box.top);
        const lower = Math.min(a.box.bottom - a.box.top, b.box.bottom - b.box.top);
        if (shared <= lower * 0.5) continue; // not on the same row
        const gap = Math.max(a.box.left - b.box.right, b.box.left - a.box.right);
        if (gap < min - 0.05) {
          const how = gap < 0 ? "overlap by " + (-gap).toFixed(1) + " px" : "are " + gap.toFixed(1) + " px apart";
          found.push(`${set.name}: "${label(a.el)}" and "${label(b.el)}" ${how}`);
        }
      }
    }
  }
  const strip = document.querySelector("section[aria-label='Where the numbers come from'] ol");
  // Rows and tables that scroll sideways: fine on a narrow screen, a cut table on a wide one.
  const scrollers = [...document.querySelectorAll(".scroll-x")]
    .filter((el) => el !== strip && (!el.checkVisibility || el.checkVisibility()))
    .filter((el) => el.scrollWidth - el.clientWidth > 1)
    .map((el) => `"${label(el)}" scrolls sideways by ${el.scrollWidth - el.clientWidth} px`);
  return {
    measured,
    found: [...new Set(found)],
    stripScrolls: strip ? strip.scrollWidth - strip.clientWidth : 0,
    scrollers,
  };
}

async function spacing() {
  const widths = [375, 600, 768, 900, 1000, 1100, 1200, 1440, 1600];
  const browser = await chromium.launch({ headless: true });
  const problems = [];
  let measured = 0;
  const scrolling = new Set();
  const narrow = new Set();
  try {
    for (const width of widths) {
      const context = await browser.newContext({ viewport: { width, height: 900 } });
      for (const target of PAGES) {
        const page = await open(context, target);
        const result = await page.evaluate(closeNeighbours, 8);
        measured += result.measured;
        if (result.stripScrolls > 1) {
          scrolling.add(width);
          // From 1280 px the six stages are meant to fit beside the state.
          if (width >= 1280) {
            problems.push(`${target.path} at ${width} px: the provenance strip is cut by ${result.stripScrolls} px`);
          }
        }
        // From 1100 px nothing is meant to scroll sideways: every table shows whole.
        for (const line of result.scrollers) {
          if (width >= 1100) problems.push(`${target.path} at ${width} px: ${line}`);
          else narrow.add(`${target.path} at ${width} px: ${line}`);
        }
        for (const line of result.found.slice(0, 8)) problems.push(`${target.path} at ${width} px: ${line}`);
        if (result.found.length > 8) {
          problems.push(`${target.path} at ${width} px: and ${result.found.length - 8} more`);
        }
        await page.close();
      }
      await context.close();
    }
  } finally {
    await browser.close();
  }
  log(`${measured} labels measured on ${PAGES.length} pages at ${widths.join(", ")} px`);
  log(`state of the site during the check: ${[...seenModes].join(", ")}`);
  reportRefusals(problems);
  log(`the provenance strip scrolls sideways (by design on narrow screens) at: ${[...scrolling].join(", ") || "no width"} px`);
  log(`rows and tables that scroll sideways under 1100 px (by design): ${narrow.size}`);
  if (process.argv.includes("--list")) for (const line of narrow) log("  " + line);
  if (problems.length > 0) {
    console.error(`${problems.length} problems:`);
    for (const problem of problems) console.error("  " + problem);
    process.exit(1);
  }
  console.log("spacing check passed: at least 8 px between neighbours on a row at every width, no table cut from 1100 px");
}

// -------------------------------------------------------------------------------- chart
const CHART = "[aria-roledescription='chart']";

async function readFit(page) {
  await page.waitForFunction(
    (selector) => {
      const node = document.querySelector(selector);
      return node && Number(node.dataset.candles) > 0 && node.dataset.slotWidth !== "";
    },
    CHART,
    { timeout: 20000 },
  );
  // Two frames: the view is fitted, then measured.
  await sleep(400);
  return page.$eval(CHART, (node) => ({
    slots: Number(node.dataset.slots),
    candles: Number(node.dataset.candles),
    plot: Number(node.dataset.plotWidth),
    first: Number(node.dataset.slotFirst),
    last: Number(node.dataset.slotLast),
    slot: Number(node.dataset.slotWidth),
    mark: Number(node.dataset.markWidth),
    lastTime: node.dataset.lastTime,
    labels: [...node.querySelectorAll("svg text[data-time-label]")].map((text) => text.textContent),
  }));
}

/** What the chart must show by itself for this many time slots. Returns the problems. */
function judgeFit(fit, interval) {
  const problems = [];
  const near = (a, b, tolerance = 1.6) => Math.abs(a - b) <= tolerance;
  const left = fit.first - fit.slot / 2;
  const right = fit.plot - (fit.last + fit.slot / 2);
  // At every width: a slot is never wider than half the plot (beyond the plot the chart
  // library throws), the newest candle is in the plot, no mark is wider than 24 px.
  if (fit.slot > fit.plot / 2 + 0.6) problems.push(`a slot of ${fit.slot} px is wider than half the plot (${fit.plot} px)`);
  if (fit.last < -0.6 || fit.last > fit.plot + 0.6) problems.push(`the newest candle is outside the plot (at ${fit.last} of ${fit.plot} px)`);
  if (fit.mark > 24.01) problems.push(`a mark is ${fit.mark} px wide, more than 24`);
  if (fit.plot < 100) return { shape: "narrow plot", problems, left, right };

  const room = fit.plot - 32;
  const widest = interval === "1s" ? 28 : Infinity;
  let shape;
  if (room / fit.slots < 8) {
    shape = "full";
    if (!near(fit.slot, 8, 0.1)) problems.push(`a full plot should use 8 px slots, found ${fit.slot}`);
    if (!near(right, 20)) problems.push(`the newest candle should end 20 px from the right edge, found ${right.toFixed(1)}`);
  } else if (room / fit.slots > widest) {
    shape = "filling from the left";
    if (!near(fit.slot, widest, 0.1)) problems.push(`slots should be ${widest} px, found ${fit.slot}`);
    if (!near(left, 12)) problems.push(`the first candle should start 12 px from the left edge, found ${left.toFixed(1)}`);
  } else if (fit.slots === 1) {
    shape = "one candle, in the middle";
    if (!near(fit.slot, fit.plot / 2, 1)) problems.push(`a single candle should have half the plot, found ${fit.slot}`);
    if (!near(left - 12, right - 20, 3)) problems.push(`a single candle should sit in the middle, found ${left.toFixed(1)} px left and ${right.toFixed(1)} px right`);
  } else {
    shape = "fitted";
    if (!near(left, 12)) problems.push(`the first candle should start 12 px from the left edge, found ${left.toFixed(1)}`);
    if (!near(right, 20)) problems.push(`the newest candle should end 20 px from the right edge, found ${right.toFixed(1)}`);
  }
  return { shape, problems, left, right };
}

/** Sizes the window is set to at once, from 1440 px and back. */
const JUMPS = [
  { width: 375, height: 812, what: "a phone" },
  { width: 200, height: 700, what: "a collapsed column" },
  { width: 141, height: 700, what: "a plot of a few pixels" },
  { width: 120, height: 700, what: "no plot left" },
];

async function chart() {
  const browser = await chromium.launch({ headless: true });
  const problems = [];
  let checks = 0;
  const judge = (where, fit, interval) => {
    const verdict = judgeFit(fit, interval);
    checks += 1;
    log(
      `${where}: ${fit.slots} slots, ${fit.candles} candles, plot ${fit.plot} px, ${verdict.shape}, ` +
        `slot ${fit.slot} px, mark ${fit.mark} px, ${verdict.left.toFixed(1)} px left, ${verdict.right.toFixed(1)} px right` +
        (fit.labels.length > 0 ? `, axis ${fit.labels[0]} to ${fit.labels[fit.labels.length - 1]}` : ""),
    );
    for (const problem of verdict.problems) problems.push(`${where}: ${problem}`);
    return verdict;
  };
  let mode = null;
  // Uncaught exceptions and console errors, with the step during which they happened.
  let step = "start";
  const thrown = [];
  const watchErrors = (page) => {
    page.on("pageerror", (error) => thrown.push(`${step}: uncaught exception: ${error.message ?? error}`));
    page.on("console", (message) => {
      if (message.type() !== "error" && message.type() !== "warning") return;
      // The line the browser itself writes when the gateway is down (recorded state).
      const from = message.location()?.url ?? "";
      if (from.startsWith(GATEWAY) && message.text().includes("Failed to load resource")) return;
      thrown.push(`${step}: console ${message.type()}: ${message.text().slice(0, 200)}`);
    });
  };
  const radio = async (page, label) => {
    await page.click(`[role='radio']:has-text('${label}')`);
    await page.waitForSelector(`[role='radio'][aria-checked='true']:has-text('${label}')`);
  };
  try {
    // 1. The window changes size at once. First, step for step, the case that used to
    // throw inside the chart library: a few 1 min candles on a desktop, then a phone.
    {
      const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
      watchRefusals(page);
      watchErrors(page);
      if (PACE > 0) await sleep(PACE);
      step = "opening / at 1440x900";
      await page.goto(SITE + "/", { waitUntil: "load" });
      mode = await waitForMode(page);
      await sleep(5000);
      for (const [interval, label] of [["1m", "1 min"], ["1s", "1 s"]]) {
        step = `1440x900, ${label} selected by click`;
        await radio(page, label);
        await sleep(2500);
        const before = await readFit(page);
        judge(`1440 px, ${mode}, ${label} before the jumps`, before, interval);
        for (const jump of JUMPS) {
          step = `${label}, 1440x900 to ${jump.width}x${jump.height} at once (${jump.what})`;
          const errorsBefore = thrown.length;
          await page.setViewportSize({ width: jump.width, height: jump.height });
          await sleep(1500);
          // The price scale takes 76 px of the chart: what is left is the plot.
          const plot = (await page.$eval(`${CHART} [data-plot]`, (node) => node.clientWidth)) - 76;
          if (plot >= 40) {
            judge(`${jump.width} px at once, ${mode}, ${label} (slot before ${before.slot} px)`, await readFit(page), interval);
          } else {
            checks += 1;
            log(`${jump.width} px at once, ${mode}, ${label} (slot before ${before.slot} px): ${plot > 0 ? `a plot of ${plot} px` : "no plot left"}, nothing to measure`);
          }
          step = `${label}, ${jump.width}x${jump.height} back to 1440x900 at once`;
          await page.setViewportSize({ width: 1440, height: 900 });
          await sleep(1500);
          judge(`back to 1440 px from ${jump.width}, ${mode}, ${label}`, await readFit(page), interval);
          log(`  uncaught exceptions and console errors during this jump and back: ${thrown.length - errorsBefore}`);
        }
        // Hidden behind its table (display: none, width 0), then shown again. In the live
        // state candles keep arriving meanwhile.
        step = `${label}, chart hidden behind its table`;
        const errorsBefore = thrown.length;
        const table = page.locator("button[aria-pressed]:has-text('Table')").first();
        await table.click();
        await page.waitForSelector("button[aria-pressed='true']:has-text('Table')");
        const hidden = await page.$eval(`${CHART} [data-plot]`, (node) => node.clientWidth);
        await sleep(mode === "live" ? 6000 : 1500);
        step = `${label}, chart shown again`;
        await table.click();
        await page.waitForSelector("button[aria-pressed='false']:has-text('Table')");
        await sleep(1200);
        judge(`1440 px, ${mode}, ${label} shown again after ${hidden} px wide behind its table`, await readFit(page), interval);
        log(`  uncaught exceptions and console errors while hidden and shown again: ${thrown.length - errorsBefore}`);
      }
      await page.close();
    }

    // 2. The view on opening, after a click, after a new candle, after a pan.
    for (const width of [1440, 390]) {
      const page = await browser.newPage({ viewport: { width, height: 900 } });
      watchRefusals(page);
      watchErrors(page);
      step = `${width} px, opening /?interval=1m`;
      if (PACE > 0) await sleep(PACE);
      await page.goto(SITE + "/?interval=1m", { waitUntil: "load" });
      mode = await waitForMode(page);
      judge(`${width} px, ${mode}, 1 min on opening`, await readFit(page), "1m");

      step = `${width} px, 1 s by click`;
      await radio(page, "1 s");
      const seconds = await readFit(page);
      judge(`${width} px, ${mode}, 1 s after a click`, seconds, "1s");

      if (mode === "live" && width === 1440) {
        // A new candle arrives: the view still fits, or still follows.
        await page.waitForFunction(
          ([selector, before]) => document.querySelector(selector)?.dataset.lastTime !== before,
          [CHART, seconds.lastTime],
          { timeout: 20000 },
        );
        judge(`${width} px, live, 1 s after a new candle`, await readFit(page), "1s");
      }

      step = `${width} px, 1 min by click, pan, double click`;
      await radio(page, "1 min");
      const minutes = await readFit(page);
      judge(`${width} px, ${mode}, 1 min after a click`, minutes, "1m");

      if (width === 1440) {
        // The reader pans: the view is theirs, a later candle or redraw does not take it back.
        await page.locator(`${CHART} svg`).last().scrollIntoViewIfNeeded();
        const box = await page.locator(`${CHART} [data-plot]`).boundingBox();
        const y = box.y + box.height / 2;
        await page.mouse.move(box.x + 300, y);
        await page.mouse.down();
        await page.mouse.move(box.x + 420, y, { steps: 6 });
        await page.mouse.up();
        const panned = await readFit(page);
        checks += 1;
        const moved = panned.last - minutes.last;
        log(`${width} px, ${mode}, 1 min after a pan of 120 px: the newest candle moved by ${moved.toFixed(1)} px`);
        // The library starts to scroll after the first moves of the pointer: 60 px is a pan.
        if (moved < 60 || moved > 126) problems.push(`a pan of 120 px moved the newest candle by ${moved.toFixed(1)} px`);
        await sleep(mode === "live" ? 6000 : 1200);
        const kept = await readFit(page);
        checks += 1;
        if (Math.abs(kept.first - panned.first) > 2 && kept.slots === panned.slots) {
          problems.push(`the view moved by itself after a pan (${panned.first} to ${kept.first})`);
        }
        // A double click on the time axis gives the view back to the chart.
        const axis = await page.locator(`${CHART} svg`).last().boundingBox();
        await page.mouse.dblclick(axis.x + 200, axis.y + axis.height / 2);
        judge(`${width} px, ${mode}, 1 min after a double click on the axis`, await readFit(page), "1m");
      }
      await page.close();
    }
  } finally {
    await browser.close();
  }
  reportRefusals(problems);
  log(`uncaught exceptions and console errors during the whole check: ${thrown.length}`);
  for (const line of thrown) problems.push(line);
  if (problems.length > 0) {
    console.error(`${problems.length} problems:`);
    for (const problem of problems) console.error("  " + problem);
    process.exit(1);
  }
  console.log(
    `chart check passed in the ${mode} state: ${checks} views fit their data, the window resized at once ` +
      `${JUMPS.length * 4} times and the chart hidden twice, no uncaught exception, no console error`,
  );
}

// -------------------------------------------------------------------------------- hosts
const PUBLIC_HOST = option("public-host", "riptide.example");

/** Opens pages under `base` and records everything the browser requested and logged. */
async function visit(browser, base, pages, staySeconds) {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  const seen = { requests: new Map(), console: [], errors: [], failed: [], modes: [], notices: [] };
  let first = true;
  for (const target of pages) {
    const page = await context.newPage();
    page.on("request", (request) => {
      const url = request.url();
      if (!url.startsWith("http")) return;
      const origin = new URL(url).origin;
      seen.requests.set(origin, (seen.requests.get(origin) ?? 0) + 1);
    });
    page.on("console", (message) => seen.console.push(`${message.type()}: ${message.text()}`));
    page.on("pageerror", (error) => seen.errors.push(String(error)));
    page.on("requestfailed", (request) => seen.failed.push(request.url()));
    await page.goto(base + target.path, { waitUntil: "load" });
    seen.modes.push(await waitForMode(page));
    await page.waitForSelector(target.ready, { timeout: 20000 });
    const notice = await page.locator("[data-notice]").first().textContent({ timeout: 2000 }).catch(() => null);
    seen.notices.push((notice ?? "").replace(/\s+/g, " ").trim());
    // Longer than the period of the probe a recorded page sends when it has a gateway.
    await sleep(first ? staySeconds * 1000 : 1500);
    first = false;
    await page.close();
  }
  await context.close();
  return seen;
}

async function hosts() {
  const expect = option("expect", "gateway");
  const stay = Number(option("stay", "35"));
  const site = new URL(SITE);
  const publicBase = `${site.protocol}//${PUBLIC_HOST}:${site.port}`;
  const sentence =
    expect === "none"
      ? "This site is published without a gateway."
      : "No gateway is configured for this site.";
  const browser = await chromium.launch({
    headless: true,
    // The name exists inside this browser only: nothing is changed on the machine.
    args: [`--host-resolver-rules=MAP ${PUBLIC_HOST} 127.0.0.1`],
  });
  const problems = [];
  try {
    // 1. Served from a host that is not a development host.
    const deployed = await visit(browser, publicBase, PAGES, stay);
    const origins = [...deployed.requests].map(([origin, count]) => `${count} to ${origin}`);
    log(`${publicBase}: ${PAGES.length} pages, state ${[...new Set(deployed.modes)].join(", ")}, stayed ${stay} s on the first`);
    log(`  requests: ${origins.join("; ")}`);
    log(`  console messages: ${deployed.console.length}; page errors: ${deployed.errors.length}; failed requests: ${deployed.failed.length}`);
    log(`  notice: "${deployed.notices[0].slice(0, 96)}..."`);
    for (const [origin] of deployed.requests) {
      if (origin !== publicBase) problems.push(`under ${PUBLIC_HOST} the browser contacted ${origin}`);
    }
    if (deployed.modes.some((mode) => mode !== "recorded")) problems.push(`under ${PUBLIC_HOST} the state was ${deployed.modes.join(", ")}`);
    for (const line of [...deployed.console, ...deployed.errors]) problems.push(`under ${PUBLIC_HOST}, console: ${line}`);
    for (const url of deployed.failed) problems.push(`under ${PUBLIC_HOST}, failed request: ${url}`);
    // The Architecture page carries no notice (the strip names the state on every page).
    const shown = deployed.notices.filter((notice) => notice !== "");
    if (shown.length < PAGES.length - 1) problems.push(`under ${PUBLIC_HOST} only ${shown.length} pages show the notice`);
    for (const notice of shown) {
      if (!notice.includes(sentence)) problems.push(`under ${PUBLIC_HOST} the notice does not say "${sentence}": "${notice.slice(0, 80)}"`);
      if (notice.includes("cannot be reached")) problems.push(`under ${PUBLIC_HOST} the notice says the gateway cannot be reached`);
    }

    // 2. Served from a development host.
    const local = await visit(browser, SITE, expect === "none" ? PAGES : PAGES.slice(0, 1), expect === "none" ? stay : 6);
    const toGateway = local.requests.get(new URL(GATEWAY).origin) ?? 0;
    log(`${SITE}: state ${[...new Set(local.modes)].join(", ")}, ${toGateway} requests to the gateway at ${GATEWAY}`);
    log(`  requests: ${[...local.requests].map(([origin, count]) => `${count} to ${origin}`).join("; ")}`);
    log(`  console messages: ${local.console.length}; page errors: ${local.errors.length}; failed requests: ${local.failed.length}`);
    if (expect === "none") {
      for (const [origin] of local.requests) {
        if (origin !== site.origin) problems.push(`a build without a gateway contacted ${origin} from ${SITE}`);
      }
      if (local.modes.some((mode) => mode !== "recorded")) problems.push(`a build without a gateway was in state ${local.modes.join(", ")}`);
      for (const line of [...local.console, ...local.errors]) problems.push(`on ${SITE}, console: ${line}`);
      for (const notice of local.notices.filter((text) => text !== "")) {
        if (!notice.includes(sentence)) problems.push(`on ${SITE} the notice does not say "${sentence}"`);
      }
    } else if (toGateway === 0) {
      problems.push(`on ${SITE} the default build did not call the gateway`);
    }
  } finally {
    await browser.close();
  }
  if (problems.length > 0) {
    const unique = [...new Set(problems)];
    console.error(`${unique.length} problems:`);
    for (const problem of unique) console.error("  " + problem);
    process.exit(1);
  }
  console.log(
    expect === "none"
      ? `hosts check passed: a build without a gateway calls nothing, under ${PUBLIC_HOST} and on ${site.host}`
      : `hosts check passed: under ${PUBLIC_HOST} the site calls nothing but itself; on ${site.host} it calls the gateway`,
  );
}

if (COMMAND === "numbers") await numbers();
else if (COMMAND === "live") await live();
else if (COMMAND === "layout") await layout();
else if (COMMAND === "focus") await focus();
else if (COMMAND === "spacing") await spacing();
else if (COMMAND === "hosts") await hosts();
else if (COMMAND === "chart") await chart();
else {
  console.error("usage: node scripts/verify.mjs numbers | live [--minutes 5] | layout | focus | spacing | chart | hosts [--expect gateway|none] [--pace MS] [--site URL] [--gateway URL]");
  process.exit(2);
}
