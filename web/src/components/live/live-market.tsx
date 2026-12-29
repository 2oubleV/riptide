"use client";

import { useEffect, useMemo } from "react";

import { WAITING } from "@/lib/env";
import {
  fmtBps,
  fmtDateTime,
  fmtFixed,
  fmtInt,
  fmtPercent,
  fmtPrice,
  fmtQty,
  fmtTime,
  MISSING,
  priceDecimals,
} from "@/lib/format";
import {
  baseOf,
  exchangeName,
  KNOWN_MARKETS,
  orderMarkets,
  parseMarketId,
  quoteOf,
} from "@/lib/markets";
import type { Candle, Interval } from "@/lib/schemas";
import { fullMinutes, median, minuteSeries, slots as toSlots } from "@/lib/series";

import { ChartFrame, Legend, TableView, type LegendItem } from "../charts/chart-frame";
import { MarketChart } from "../charts/market-chart";
import {
  useAnomalies,
  useMarket,
  usePrices,
  useSelection,
  useStatus,
  useStore,
  useStreamCounts,
  useSymbols,
} from "../data-provider";
import { Figure } from "../figure";
import { Section } from "../page-header";
import { MarketPicker } from "./market-picker";
import { Tape } from "./tape";

const TAPE_ROWS = 14;
const OTHER_FLAGS = 6;
const TABLE_ROWS = 300;

const INTERVALS: { id: Interval; label: string; name: string }[] = [
  { id: "1s", label: "1 s", name: "1 second candles" },
  { id: "1m", label: "1 min", name: "1 minute candles" },
];

export function LiveMarket() {
  const store = useStore();
  const status = useStatus();
  const selection = useSelection();
  const symbols = useSymbols();
  const prices = usePrices();
  const counts = useStreamCounts();
  const anomalies = useAnomalies(15_000);
  const data = useMarket(selection.market);

  // Coming back to this page: put the current choice back in the address.
  useEffect(() => store.writeSelection(), [store]);

  const market = parseMarketId(selection.market) ?? KNOWN_MARKETS[0];
  const interval = selection.interval;
  const base = baseOf(market.symbol);
  const quote = quoteOf(market.symbol);
  const venue = exchangeName(market.exchange);
  const markets = useMemo(() => orderMarkets(symbols), [symbols]);

  const candles = useMemo(
    () => (interval === "1s" ? data.s1 : minuteSeries(data.m1, data.s1)),
    [interval, data.s1, data.m1],
  );
  const slots = useMemo(() => toSlots(candles, interval), [candles, interval]);
  const flags = useMemo(
    () =>
      anomalies.anomalies.filter(
        (a) => a.exchange === market.exchange && a.symbol === market.symbol,
      ),
    [anomalies.anomalies, market.exchange, market.symbol],
  );
  const elsewhere = useMemo(
    () =>
      anomalies.anomalies
        .filter((a) => a.exchange !== market.exchange || a.symbol !== market.symbol)
        .sort((a, b) => b.time - a.time || Math.abs(b.z_score) - Math.abs(a.z_score))
        .slice(0, OTHER_FLAGS),
    [anomalies.anomalies, market.exchange, market.symbol],
  );

  const lastSecond: Candle | undefined = data.s1[data.s1.length - 1];
  // A recording starts and stops inside a minute: those two candles hold part of their trades.
  const whole = useMemo(
    () => fullMinutes(data.m1, status.session?.data_from, status.session?.data_to),
    [data.m1, status.session],
  );
  const lastMinute: Candle | undefined = whole[whole.length - 1];
  const before = whole.slice(0, -1);
  const usualTrades = median(before.map((candle) => candle.trade_count));
  const reference = lastSecond?.close ?? prices[selection.market]?.price ?? null;
  const decimals = reference === null ? 2 : priceDecimals(reference);
  const recorded = status.mode === "recorded";
  const first = candles[0];
  const last = candles[candles.length - 1];
  const table = interval === "1s" ? "candles_1s" : "candles_1m";

  const legend: LegendItem[] = [
    { label: "Rising candle: hollow", color: "var(--s1)", mark: "hollow" },
    { label: "Falling candle: filled", color: "var(--s8)", mark: "bar" },
    ...(interval === "1m"
      ? [{ label: "Open minute, not final: faded", color: "var(--s8)", mark: "faded" } as const]
      : []),
    { label: "Volume the taker bought", color: "var(--s1)", mark: "bar" },
    { label: "Volume the taker sold", color: "var(--s8)", mark: "bar" },
    { label: "Anomaly flag, with its z score", color: "var(--ink)", mark: "dot" },
  ];

  /** Why a part of the page is empty, or null once it has loaded and is simply empty. */
  function missing(what: string, loaded: boolean, error: string | null): string | null {
    if (status.mode === "connecting") return WAITING + ".";
    if (status.nothingToShow) return "No data source: see the note at the top of the page.";
    if (!loaded) return `Loading the ${what}.`;
    if (error) return `The ${what} could not be loaded: ${error}.`;
    return null;
  }
  const overlay =
    slots.length > 0
      ? null
      : (missing("candles", data.loaded, data.error) ??
        "No candle yet for this market: no trade has been aggregated.");

  return (
    <>
      <div className="mt-8">
        <MarketPicker
          markets={markets}
          selected={selection.market}
          prices={prices}
          known={data.loaded && data.error === null}
          onSelect={(id) => store.select({ market: id })}
        />
      </div>

      <div className="mt-8 grid grid-cols-[minmax(0,1fr)] gap-x-12 gap-y-6 md:grid-cols-[auto_auto_minmax(0,1fr)]">
        <Figure
          size="headline"
          name="last-close"
          label={`${market.symbol} on ${venue}, ${recorded ? "last close of the recording" : "last close"}`}
          value={lastSecond ? fmtPrice(lastSecond.close, decimals) : MISSING}
          unit={quote}
          source={
            lastSecond ? (
              <>
                <code>candles_1s</code>, second of {fmtTime(lastSecond.time)} UTC
              </>
            ) : (
              <>
                <code>candles_1s</code>, no candle
              </>
            )
          }
        />
        <Figure
          name="minute-trades"
          label={recorded ? "Trades in the last full minute" : "Trades in the last closed minute"}
          value={lastMinute ? fmtInt(lastMinute.trade_count) : MISSING}
          note={
            before.length >= 3
              ? `${fmtInt(usualTrades)} is the median of the ${fmtInt(before.length)} candles before`
              : undefined
          }
          source={
            <>
              <code>candles_1m</code>
              {lastMinute ? `, minute of ${fmtTime(lastMinute.time, { seconds: false })} UTC` : ""}
            </>
          }
        />
        <Figure
          name="minute-bought"
          label="Share the taker bought, same minute"
          value={
            lastMinute && lastMinute.volume > 0
              ? fmtPercent(lastMinute.buy_volume / lastMinute.volume, 1)
              : MISSING
          }
          note={
            lastMinute
              ? `${fmtQty(lastMinute.buy_volume)} of ${fmtQty(lastMinute.volume)} ${base}`
              : undefined
          }
          source={
            <>
              <code>buy_volume / volume</code> of that candle
            </>
          }
        />
      </div>

      <div className="mt-8">
        <ChartFrame
          id="chart"
          title={`${market.symbol} on ${venue}, ${interval === "1s" ? "1 second" : "1 minute"} candles`}
          subtitle={
            interval === "1s"
              ? "One candle per second of event time, emitted by Flink once its watermark has passed that second. A second without a trade has no candle: the hole stays empty."
              : "One candle per minute of event time. A minute that is still open is assembled from the 1 second candles already emitted and drawn faded until Flink closes it."
          }
          controls={
            <div role="radiogroup" aria-label="Candle interval" className="flex gap-1">
              {INTERVALS.map((option) => (
                <button
                  key={option.id}
                  type="button"
                  role="radio"
                  aria-checked={interval === option.id}
                  aria-label={option.name}
                  className="control"
                  onClick={() => store.select({ interval: option.id })}
                >
                  {option.label}
                </button>
              ))}
            </div>
          }
          legend={<Legend items={legend} />}
          table={
            <TableView label={`Candles of ${market.symbol}, newest first`}>
              <table className="data-table" data-candle-table={interval}>
                <thead className="sticky top-0 bg-surface">
                  <tr>
                    <th scope="col">Time (UTC)</th>
                    <th scope="col">Open</th>
                    <th scope="col">High</th>
                    <th scope="col">Low</th>
                    <th scope="col">Close</th>
                    <th scope="col">Trades</th>
                    <th scope="col">Volume ({base})</th>
                    <th scope="col">Bought</th>
                    <th scope="col">Sold</th>
                    <th scope="col" className="left">
                      State
                    </th>
                  </tr>
                </thead>
                <tbody>
                  {candles
                    .slice(-TABLE_ROWS)
                    .reverse()
                    .map((candle) => (
                      <tr key={candle.time} data-time={candle.time}>
                        <td>{fmtTime(candle.time, { seconds: interval === "1s" })}</td>
                        <td data-field="open">{fmtPrice(candle.open, decimals)}</td>
                        <td data-field="high">{fmtPrice(candle.high, decimals)}</td>
                        <td data-field="low">{fmtPrice(candle.low, decimals)}</td>
                        <td data-field="close">{fmtPrice(candle.close, decimals)}</td>
                        <td data-field="trade_count">{fmtInt(candle.trade_count)}</td>
                        <td>{fmtQty(candle.volume)}</td>
                        <td>{fmtQty(candle.buy_volume)}</td>
                        <td>{fmtQty(candle.sell_volume)}</td>
                        <td className="left" data-field="closed">
                          {candle.closed ? "closed" : "open, not final"}
                        </td>
                      </tr>
                    ))}
                </tbody>
              </table>
            </TableView>
          }
          source={
            <>
              <code>{table}</code> in ClickHouse, written by Flink from <code>trades.raw.v1</code>
              {recorded ? (
                <>
                  ; recorded answer of <code>GET /candles?interval={interval}</code>
                </>
              ) : (
                <>
                  ; read with <code>GET /candles?interval={interval}</code>, then{" "}
                  <code>GET /stream</code>
                </>
              )}
              . {fmtInt(candles.length)} candles
              {first && last
                ? `, ${fmtTime(first.time, { seconds: interval === "1s" })} to ${fmtTime(last.time, { seconds: interval === "1s" })} UTC on ${fmtDateTime(last.time).split(",")[0]}`
                : ""}
              .
              {!recorded && counts.since !== null ? (
                <>
                  {" "}
                  One stream for the whole site:{" "}
                  <span className="num" data-figure="stream-candles">
                    {fmtInt(counts.candles)}
                  </span>{" "}
                  candles and <span className="num">{fmtInt(counts.trades)}</span> trades received
                  since {fmtTime(counts.since)} UTC.
                </>
              ) : null}
            </>
          }
        >
          <div className="relative">
            <MarketChart
              key={selection.market + ":" + interval}
              slots={slots}
              interval={interval}
              decimals={decimals}
              base={base}
              anomalies={flags}
              height={360}
              label={`Candlestick chart of ${market.symbol} on ${venue}, ${interval === "1s" ? "one candle per second" : "one candle per minute"}, with the volume of each candle below.`}
            />
            {overlay ? (
              <p className="pointer-events-none absolute inset-x-0 top-[150px] z-10 px-6 text-center text-body text-ink-2">
                {overlay}
              </p>
            ) : null}
          </div>
        </ChartFrame>
      </div>

      <div className="grid grid-cols-[minmax(0,1fr)] gap-x-10 lg:grid-cols-[minmax(0,5fr)_minmax(0,6fr)]">
        <Section
          title="Trade tape"
          id="tape"
          intro="The newest trades of this market, as the store received them."
        >
          <div className="panel">
            <Tape
              trades={data.trades}
              decimals={decimals}
              rows={TAPE_ROWS}
              empty={
                missing("trades", data.loaded, data.error) ?? "No trade yet on this market."
              }
            />
          </div>
          <p className="source-line mt-2">
            <code>trades</code> through <code>GET /trades/recent</code>
            {recorded
              ? " (recorded answer)."
              : ", then the stream's sample: at most 5 trades per market per second."}{" "}
            Delay is <code>inserted_at</code> minus <code>event_time</code>.
          </p>
        </Section>

        <Section
          title="Anomaly flags on this market"
          id="anomalies"
          intro="A flag says a one second move was unusual against the previous five minutes of the same market. It is a description of the past, not a trading signal."
        >
          <div className="panel">
            {flags.length === 0 ? (
              <p className="px-4 py-6 text-body text-ink-2">
                {missing("flags", anomalies.loaded, anomalies.error) ??
                  `No flag on ${market.symbol} in the stored data. A flag needs at least 30 samples, a z score of 4 or more, and a move of at least 2 basis points.`}
              </p>
            ) : (
              <div className="scroll-x">
                <table className="data-table" data-anomaly-table="">
                  <thead>
                    <tr>
                      <th scope="col">Second (UTC)</th>
                      <th scope="col">Move (bps)</th>
                      <th scope="col">z score</th>
                      <th scope="col">Usual move (bps)</th>
                      <th scope="col">Samples</th>
                      <th scope="col">Close</th>
                    </tr>
                  </thead>
                  <tbody>
                    {flags.slice(0, 8).map((flag) => (
                      <tr key={flag.time} data-time={flag.time}>
                        <td>{fmtTime(flag.time)}</td>
                        <td>{fmtBps(flag.return * 10_000)}</td>
                        <td data-field="z_score">{fmtFixed(flag.z_score, 1)}</td>
                        <td title="standard deviation of the 1 s returns of the previous 5 minutes">
                          {fmtBps(flag.stddev * 10_000)}
                        </td>
                        <td>{fmtInt(flag.samples)}</td>
                        <td>{fmtPrice(flag.close, decimals)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </div>
          {anomalies.formula ? (
            <p className="mt-3 text-caption text-ink">
              The rule, as the gateway states it:{" "}
              <code className="text-ink-2" data-figure="anomaly-formula">
                {anomalies.formula}
              </code>
            </p>
          ) : null}
          <p className="source-line mt-2">
            <code>anomalies</code> through <code>GET /anomalies</code>
            {recorded ? " (recorded answer)" : ""}: {fmtInt(flags.length)} on this market,{" "}
            {fmtInt(anomalies.anomalies.length)} across all markets.
          </p>

          {elsewhere.length > 0 ? (
            <>
              <h3 className="mt-8 text-lead font-semibold">Newest flags on the other markets</h3>
              <div className="panel scroll-x mt-3">
                <table className="data-table" data-other-flags="">
                  <thead>
                    <tr>
                      <th scope="col">Market</th>
                      <th scope="col">Second (UTC)</th>
                      <th scope="col">Move (bps)</th>
                      <th scope="col">z score</th>
                      <th scope="col">Samples</th>
                    </tr>
                  </thead>
                  <tbody>
                    {elsewhere.map((flag) => (
                      <tr key={flag.exchange + flag.symbol + flag.time}>
                        <td>
                          <button
                            type="button"
                            className="underline decoration-axis underline-offset-2 hover:decoration-ink"
                            onClick={() => {
                              store.select({ market: flag.exchange + ":" + flag.symbol });
                              document.getElementById("chart")?.scrollIntoView({ block: "start" });
                            }}
                          >
                            {flag.symbol} on {exchangeName(flag.exchange)}
                          </button>
                        </td>
                        <td>{fmtTime(flag.time)}</td>
                        <td>{fmtBps(flag.return * 10_000)}</td>
                        <td>{fmtFixed(flag.z_score, 1)}</td>
                        <td>{fmtInt(flag.samples)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <p className="source-line mt-2">
                The {fmtInt(elsewhere.length)} newest of the same answer. Choosing a market shows
                its candles above.
              </p>
            </>
          ) : null}
        </Section>
      </div>
    </>
  );
}
