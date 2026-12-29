"use client";

import { useMemo } from "react";

import { fmtBps, fmtDateTime, fmtFixed, fmtInt, fmtPrice, fmtTime, MISSING } from "@/lib/format";
import { BASIS_MARKET, marketId } from "@/lib/markets";
import { basisSeries, joinBasis, median, type BasisPoint, type GapRow } from "@/lib/series";
import type { SpreadData } from "@/lib/store";

import { ChartFrame, Legend, TableView } from "../charts/chart-frame";
import { LineChart, type LineSeries } from "../charts/line-chart";
import { useMarket, useSpread, useStatus } from "../data-provider";
import { Figure } from "../figure";
import { Section } from "../page-header";

const POLL_MS = 5000;
const BASIS_ID = marketId(BASIS_MARKET);
const LEGEND = [
  { label: "Gap between the two exchanges", color: "var(--s1)", mark: "line" as const },
  { label: "Price of USDT in USD, away from 1", color: "var(--s2)", mark: "step" as const },
];

const bps = (value: number) => fmtBps(value);

interface Asset {
  base: string;
  data: SpreadData;
  rows: GapRow[];
  medianGap: number | null;
  medianBasis: number | null;
  medianRest: number | null;
}

function summarise(base: string, data: SpreadData, basis: BasisPoint[]): Asset {
  const rows = joinBasis(data.points, basis);
  const withBasis = rows.filter((row) => row.basisBps !== null);
  return {
    base,
    data,
    rows,
    medianGap: median(rows.map((row) => row.gapBps)),
    medianBasis: median(withBasis.map((row) => row.basisBps as number)),
    medianRest: median(withBasis.map((row) => row.restBps as number)),
  };
}

export function SpreadView() {
  const status = useStatus();
  const usdt = useMarket(BASIS_ID);
  // Four small polls, spread over the 5 s period so they never leave together.
  const btc = useSpread("BTC", POLL_MS, 0);
  const eth = useSpread("ETH", POLL_MS, 600);
  const sol = useSpread("SOL", POLL_MS, 1200);
  const xrp = useSpread("XRP", POLL_MS, 1800);

  const basis = useMemo(() => basisSeries(usdt.s1), [usdt.s1]);
  const assets = useMemo(
    () => [
      summarise("BTC", btc, basis),
      summarise("ETH", eth, basis),
      summarise("SOL", sol, basis),
      summarise("XRP", xrp, basis),
    ],
    [btc, eth, sol, xrp, basis],
  );

  // One y domain for the four charts, so their heights compare.
  const domain = useMemo<[number, number] | undefined>(() => {
    let low = 0;
    let high = 0;
    let any = false;
    for (const asset of assets) {
      for (const row of asset.rows) {
        any = true;
        low = Math.min(low, row.gapBps, row.basisBps ?? 0);
        high = Math.max(high, row.gapBps, row.basisBps ?? 0);
      }
    }
    return any ? [low, high] : undefined;
  }, [assets]);

  const recorded = status.mode === "recorded";
  const lastBasis = basis[basis.length - 1];
  const lastUsdt = usdt.s1[usdt.s1.length - 1];
  const ready =
    status.mode !== "connecting" && usdt.loaded && assets.every((asset) => asset.data.loaded);
  const anyPoint = assets.some((asset) => asset.rows.length > 0);

  return (
    <div data-spread-ready={ready}>
      <div className="mt-8 grid grid-cols-[minmax(0,1fr)] gap-x-12 gap-y-6 md:grid-cols-[auto_minmax(0,1fr)]">
        <Figure
          size="headline"
          name="basis-bps"
          label="Price of one USDT on Coinbase, away from 1 USD"
          value={lastBasis ? fmtBps(lastBasis.bps) : MISSING}
          unit="basis points"
          note={
            lastUsdt
              ? `1 USDT traded at ${fmtPrice(lastUsdt.vwap, 5)} USD at ${fmtTime(lastUsdt.time)} UTC`
              : undefined
          }
          source={
            <>
              <code>candles_1s</code>, Coinbase <code>USDT-USD</code>, <code>(vwap - 1) * 10000</code>
            </>
          }
        />
        <div className="max-w-[58ch] self-end text-body">
          <p>
            <span className="font-semibold">This is not an arbitrage signal.</span> Binance quotes
            these assets in USDT and Coinbase in USD. When one USDT is worth a little less than one
            dollar, the same asset costs a little less in USD: the gap below is mostly that, the
            orange line, and not an opportunity.
          </p>
        </div>
      </div>

      <Section
        title="The four assets quoted on both exchanges"
        id="summary"
        intro="Median over the seconds in which the asset traded on both exchanges. The remainder is the gap minus the price of USDT at that second."
      >
        <div className="panel scroll-x">
          <table className="data-table" data-spread-summary="">
            <thead>
              <tr>
                <th scope="col">Asset</th>
                <th scope="col">Seconds compared</th>
                <th scope="col">Median gap (bps)</th>
                <th scope="col">Median USDT basis (bps)</th>
                <th scope="col">Median remainder (bps)</th>
                <th scope="col">Newest gap (bps)</th>
                <th scope="col">At (UTC)</th>
              </tr>
            </thead>
            <tbody>
              {assets.map((asset) => {
                const newest = asset.rows[asset.rows.length - 1];
                return (
                  <tr key={asset.base} data-base={asset.base}>
                    <th scope="row" className="left font-semibold text-ink">
                      {asset.base}
                    </th>
                    <td data-field="points">{fmtInt(asset.rows.length)}</td>
                    <td>{fmtBps(asset.medianGap)}</td>
                    <td>{fmtBps(asset.medianBasis)}</td>
                    <td>{fmtBps(asset.medianRest)}</td>
                    <td data-field="gap_bps" data-time={newest?.time ?? ""}>
                      {newest ? fmtBps(newest.gapBps) : MISSING}
                    </td>
                    <td>{newest ? fmtTime(newest.time) : MISSING}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
        <p className="source-line mt-2">
          <code>spread_1s</code> through <code>GET /spread</code>
          {recorded ? " (recorded answers)" : ", refreshed every 5 s"}; basis from{" "}
          <code>candles_1s</code> of Coinbase <code>USDT-USD</code>, {fmtInt(usdt.s1.length)}{" "}
          seconds with a trade. <code>gap_bps = (price_b / price_a - 1) * 10000</code>, prices are
          1 s VWAPs, a is Binance.
        </p>
      </Section>

      <Section
        title="Second by second"
        id="charts"
        intro="Each chart uses the same vertical scale. The gap has a point only for a second in which both exchanges traded; the basis holds its last value until USDT-USD trades again."
      >
        <div className="grid grid-cols-[minmax(0,1fr)] gap-6 lg:grid-cols-[minmax(0,1fr)_minmax(0,1fr)]">
          {assets.map((asset) => (
            <GapChart
              key={asset.base}
              asset={asset}
              basisCount={basis.length}
              domain={domain}
              recorded={recorded}
              nothing={status.nothingToShow}
            />
          ))}
        </div>
      </Section>

      <Section title="What is left, and what is not measured" id="reading">
        <div className="space-y-3 text-body">
          <p className="prose-line">
            {anyPoint && lastBasis
              ? `With USDT at ${fmtBps(lastBasis.bps)} basis points from parity, an asset is expected to trade about that much apart between the two exchanges with no opportunity at all.`
              : "The price of USDT in USD sets an expected distance between the two exchanges, with no opportunity at all."}{" "}
            The remainder in the table is what the stablecoin does not explain.
          </p>
          <p className="prose-line">
            That remainder mixes two one second averages that are not taken at the same instant,
            trades of different sizes, and a basis that is only known when USDT-USD trades (about
            once every few seconds here).
          </p>
          <p className="prose-line">
            Fees, the distance between bid and ask, the depth of the order books and the time
            needed to move funds between exchanges are not modelled. This page describes two
            public feeds. It does not say that any trade would have made money.
          </p>
        </div>
      </Section>
    </div>
  );
}

function GapChart({
  asset,
  basisCount,
  domain,
  recorded,
  nothing,
}: {
  asset: Asset;
  basisCount: number;
  domain: [number, number] | undefined;
  recorded: boolean;
  /** No source at all: nothing is loading. */
  nothing: boolean;
}) {
  const { base, rows, data } = asset;
  const series = useMemo<LineSeries[]>(
    () => [
      {
        id: "gap",
        label: "gap",
        color: "var(--s1)",
        points: rows.map((row) => ({ t: row.time, v: row.gapBps })),
      },
      {
        id: "basis",
        label: "USDT basis",
        color: "var(--s2)",
        step: true,
        points: rows.map((row) => ({ t: row.time, v: row.basisBps })),
      },
    ],
    [rows],
  );
  const first = rows[0];
  const last = rows[rows.length - 1];
  const byTime = useMemo(() => new Map(data.points.map((p) => [p.time, p])), [data.points]);
  return (
    <ChartFrame
      title={`${base}: Coinbase in USD against Binance in USDT`}
      legend={<Legend items={LEGEND} />}
      table={
        <TableView label={`Gap of ${base} per second, newest first`}>
          <table className="data-table" data-spread-table={base}>
            <thead className="sticky top-0 bg-surface">
              <tr>
                <th scope="col">Second (UTC)</th>
                <th scope="col">Binance, USDT</th>
                <th scope="col">Coinbase, USD</th>
                <th scope="col">Gap (bps)</th>
                <th scope="col">USDT basis (bps)</th>
                <th scope="col">Remainder (bps)</th>
              </tr>
            </thead>
            <tbody>
              {rows
                .slice(-300)
                .reverse()
                .map((row) => {
                  const point = byTime.get(row.time);
                  return (
                    <tr key={row.time} data-time={row.time}>
                      <td>{fmtTime(row.time)}</td>
                      <td>{point ? fmtFixed(point.price_a, 4) : MISSING}</td>
                      <td>{point ? fmtFixed(point.price_b, 4) : MISSING}</td>
                      <td data-field="gap_bps">{fmtBps(row.gapBps)}</td>
                      <td>{fmtBps(row.basisBps)}</td>
                      <td>{fmtBps(row.restBps)}</td>
                    </tr>
                  );
                })}
            </tbody>
          </table>
        </TableView>
      }
      source={
        <>
          <code>spread_1s</code> through <code>GET /spread?base={base}</code>
          {recorded ? " (recorded answer)" : ""}: {fmtInt(rows.length)} seconds
          {first && last
            ? `, ${fmtTime(first.time)} to ${fmtTime(last.time)} UTC on ${fmtDateTime(last.time).split(",")[0]}`
            : ""}
          . Basis: <code>candles_1s</code>, {fmtInt(basisCount)} seconds.
        </>
      }
    >
      <LineChart
        series={series}
        format={bps}
        unit="bps"
        height={230}
        includeZero
        domain={domain}
        ariaLabel={`Line chart of the price gap of ${base} between Coinbase and Binance in basis points, per second, with the USDT-USD basis.`}
        empty={
          nothing
            ? "No data source: see the note at the top of the page."
            : data.error
              ? `The gap could not be loaded: ${data.error}.`
              : data.loaded
                ? `No second yet in which ${base} traded on both exchanges.`
                : `Loading the gap of ${base}.`
        }
      />
    </ChartFrame>
  );
}
