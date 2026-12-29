"use client";

import { LINKS, WAITING } from "@/lib/env";
import { fmtDateTime } from "@/lib/format";

import { useStatus } from "./data-provider";

/** When the newest data was written: the recording's end, or the metrics answer minus its age. */
function lastRun(mode: string, asOf: number | null, ageMs: number | null): string {
  if (asOf === null) return mode === "connecting" ? WAITING.toLowerCase() : "unknown";
  if (mode === "recorded") return fmtDateTime(asOf) + " (recorded session)";
  if (ageMs === null) return "none in the store";
  if (mode === "stale") {
    return fmtDateTime(asOf - ageMs) + " (gateway reachable, nothing newer)";
  }
  return fmtDateTime(asOf - ageMs) + " (live)";
}

export function SiteFooter() {
  const status = useStatus();
  const sisters = [
    { name: "Strata", href: LINKS.strata },
    { name: "Pierre", href: LINKS.pierre },
  ].filter((s): s is { name: string; href: string } => s.href !== null);
  return (
    <footer className="mt-14 border-t border-hairline">
      <div className="column grid gap-x-12 gap-y-4 py-8 text-caption text-ink-2 md:grid-cols-2">
        <div className="space-y-2">
          <p className="prose-line">
            Data: public trades of Binance and Coinbase Exchange, read from their public WebSocket
            feeds without an account or an API key. The market data belongs to the exchanges and
            is shown here to demonstrate the pipeline.
          </p>
          <p className="prose-line">
            Riptide only reads public market data. It never places an order, and nothing on this
            site is a trading signal or advice.
          </p>
        </div>
        <div className="space-y-2 [&>p]:max-w-[58ch]">
          <p>
            Last pipeline data:{" "}
            <span className="num text-ink" data-figure="footer-last-run">
              {lastRun(status.mode, status.asOf, status.ageMs)}
            </span>
          </p>
          <p>
            Candlestick chart drawn with{" "}
            <a href="https://www.tradingview.com/" rel="noopener noreferrer">
              TradingView Lightweight Charts
            </a>{" "}
            (Apache 2.0, copyright TradingView, Inc.). Every other chart is drawn by this site.
          </p>
          {LINKS.repository || LINKS.portfolio || sisters.length > 0 ? (
            <p className="flex flex-wrap gap-x-4 gap-y-1">
              {LINKS.repository ? <a href={LINKS.repository}>Repository</a> : null}
              {LINKS.portfolio ? <a href={LINKS.portfolio}>Portfolio</a> : null}
              {sisters.map((sister) => (
                <a key={sister.name} href={sister.href}>
                  {sister.name}, a sister project
                </a>
              ))}
            </p>
          ) : null}
        </div>
      </div>
    </footer>
  );
}
