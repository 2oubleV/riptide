#!/usr/bin/env node
/**
 * Screenshots of every page, at 1440x900 and 390x844, in light and in dark, with headless
 * Chromium (Playwright). Fails on any console error, console warning, page error or failed
 * request, except the one failure that is expected when the stack is down: the gateway
 * itself being unreachable.
 *
 *   pnpm screenshots                      # state detected from the gateway
 *   pnpm screenshots --state recorded     # require the recorded state (stack down)
 *   pnpm screenshots --state live         # require a running replay or live collector
 *   pnpm screenshots --publish            # also copy the light desktop set to docs/screenshots
 *
 * The site must already be running (pnpm build && pnpm start). Images go to
 * web/.screenshots/ (ignored by git).
 */
import { copyFile, mkdir } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { chromium } from "playwright";

const here = path.dirname(fileURLToPath(import.meta.url));

function option(name, fallback) {
  const index = process.argv.indexOf("--" + name);
  return index === -1 ? fallback : process.argv[index + 1];
}
const flag = (name) => process.argv.includes("--" + name);

const SITE = option("site", "http://localhost:3102");
const GATEWAY = option("gateway", process.env.NEXT_PUBLIC_API_BASE_URL || "http://127.0.0.1:9280");
const OUT = path.resolve(here, "..", option("out", ".screenshots"));
const PUBLISH_DIR = path.resolve(here, "../../docs/screenshots");
const WANTED = option("state", "auto");
const ONLY = option("only", "");

const PAGES = [
  { name: "market", path: "/", ready: "[data-candles]:not([data-candles='0'])" },
  { name: "market-1m", path: "/?interval=1m", ready: "[data-candles]:not([data-candles='0'])" },
  { name: "spread", path: "/spread", ready: "[data-spread-ready='true']" },
  // The charts of this page are built from the answers received since the tab opened:
  // against a running pipeline, wait for enough of them to draw lines.
  { name: "pipeline", path: "/pipeline", ready: "[data-pipeline-ready='true']", samples: 8 },
  { name: "architecture", path: "/architecture", ready: "[data-diagram]" },
];
// The light desktop set is the one published in docs/screenshots: taken last, so that a
// replay has had time to fill the charts.
const VIEWPORTS = [
  { name: "390", width: 390, height: 844, scale: 2 },
  { name: "1440", width: 1440, height: 900, scale: 1 },
];
const THEMES = ["dark", "light"];

async function gatewayState() {
  try {
    const response = await fetch(GATEWAY + "/pipeline/metrics", {
      signal: AbortSignal.timeout(4000),
    });
    if (!response.ok) return "recorded";
    const metrics = await response.json();
    return metrics.freshness_ms !== null && metrics.freshness_ms <= 15000 ? "live" : "stale";
  } catch {
    return "recorded";
  }
}

const state = await gatewayState();
if (WANTED !== "auto" && WANTED !== state) {
  console.error(`expected the ${WANTED} state, but the gateway says: ${state}`);
  process.exit(2);
}
console.log(`site ${SITE}, gateway ${GATEWAY}, state ${state}`);
await mkdir(OUT, { recursive: true });

const problems = [];
const expected = [];
const isGateway = (url) => url.startsWith(GATEWAY);

const browser = await chromium.launch({ headless: true });
let shots = 0;
try {
  for (const viewport of VIEWPORTS) {
    for (const theme of THEMES) {
      const context = await browser.newContext({
        viewport: { width: viewport.width, height: viewport.height },
        deviceScaleFactor: viewport.scale,
        colorScheme: theme,
        reducedMotion: "reduce",
      });
      for (const target of PAGES) {
        if (ONLY && !target.name.includes(ONLY)) continue;
        const page = await context.newPage();
        const where = `${target.name} ${viewport.name} ${theme}`;
        page.on("console", (message) => {
          if (message.type() !== "error" && message.type() !== "warning") return;
          const url = message.location().url ?? "";
          const text = message.text();
          // Chromium logs a refused connection as a console error: expected, and only
          // accepted, when the gateway is down and the address is the gateway's.
          if (state === "recorded" && isGateway(url) && /ERR_CONNECTION_REFUSED/.test(text)) {
            expected.push(`${where}: ${text} (${url})`);
            return;
          }
          problems.push(`${where}: console ${message.type()}: ${text} (${url})`);
        });
        page.on("pageerror", (error) => problems.push(`${where}: page error: ${error.message}`));
        page.on("requestfailed", (request) => {
          const failure = request.failure()?.errorText ?? "";
          if (state === "recorded" && isGateway(request.url())) {
            expected.push(`${where}: ${request.url()} ${failure}`);
            return;
          }
          // Closing the page aborts the open event stream: not a failure of the site.
          if (isGateway(request.url()) && request.url().endsWith("/stream")) return;
          if (failure === "net::ERR_ABORTED" && page.isClosed()) return;
          problems.push(`${where}: request failed: ${request.url()} ${failure}`);
        });
        page.on("response", (response) => {
          if (response.status() >= 400) {
            problems.push(`${where}: HTTP ${response.status()} ${response.url()}`);
          }
        });

        await page.goto(SITE + target.path, { waitUntil: "load" });
        await page.waitForSelector(`[data-mode='${state}']`, { timeout: 20000 });
        await page.waitForSelector(target.ready, { timeout: 20000 });
        await page.evaluate(() => document.fonts.ready);
        if (state === "live" && target.samples) {
          await page.waitForFunction(
            (wanted) =>
              Number(document.querySelector("[data-samples]")?.getAttribute("data-samples")) >=
              wanted,
            target.samples,
            { timeout: 60000 },
          );
        }
        // Let the charts settle: the canvas redraws with the web font, live data arrives.
        await page.waitForTimeout(state === "live" ? 3500 : 1500);
        const overflow = await page.evaluate(
          () => document.documentElement.scrollWidth - document.documentElement.clientWidth,
        );
        if (overflow > 0) problems.push(`${where}: the page scrolls horizontally by ${overflow} px`);
        const file = path.join(OUT, `${state}-${viewport.name}-${theme}-${target.name}.png`);
        await page.screenshot({ path: file, fullPage: true });
        shots += 1;
        if (flag("publish") && viewport.name === "1440" && theme === "light") {
          await mkdir(PUBLISH_DIR, { recursive: true });
          await copyFile(file, path.join(PUBLISH_DIR, `${state}-${target.name}.png`));
        }
        await page.close();
      }
      await context.close();
    }
  }
} finally {
  await browser.close();
}

console.log(`${shots} screenshots in ${OUT}`);
if (expected.length > 0) {
  console.log(`${expected.length} expected failures (gateway unreachable), for example:`);
  console.log("  " + expected[0]);
}
if (problems.length > 0) {
  console.error(`${problems.length} problems:`);
  for (const problem of problems) console.error("  " + problem);
  process.exit(1);
}
console.log("no console error, no console warning, no failed request");
