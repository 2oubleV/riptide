"use client";

import { useMemo, type ReactNode } from "react";

import { WAITING } from "@/lib/env";
import {
  fmtAge,
  fmtBytes,
  fmtDateTime,
  fmtDuration,
  fmtFixed,
  fmtInt,
  fmtMs,
  fmtRate,
  fmtTime,
  MISSING,
} from "@/lib/format";
import { exchangeName } from "@/lib/markets";
import type { PipelineMetrics } from "@/lib/schemas";

import { ChartFrame, Legend, TableView, type LegendItem } from "../charts/chart-frame";
import { LineChart, type LineSeries } from "../charts/line-chart";
import { useDataAge, useHistory, useMetrics, useStatus } from "../data-provider";
import { Figure } from "../figure";
import { Section } from "../page-header";

/** Exchange colours on this page: the entity keeps its colour in every chart. */
const EXCHANGE_COLOR: Record<string, string> = { binance: "var(--s1)", coinbase: "var(--s2)" };
/** Partition of trades.raw.v1 to exchange, as docs/API.md states it. */
const PARTITION_EXCHANGE: Record<string, string> = { "0": "binance", "1": "coinbase" };

const EXCHANGE_LEGEND: LegendItem[] = [
  { label: "Binance", color: "var(--s1)", mark: "line" },
  { label: "Coinbase", color: "var(--s2)", mark: "line" },
];

const perSecond = (value: number) => fmtRate(value);
const seconds = (value: number) => fmtDuration(value);
/**
 * How far a watermark is behind something. When a replay ends, its sentinel record moves the
 * watermark past the clock: the delay is then negative and shown as such, never as zero.
 */
const fmtBehind = (ms: number | null | undefined) => fmtDuration(ms);

/**
 * One unit per axis: whole trades per second (one decimal when the axis stops under 3, where
 * the ticks are fractions); milliseconds under 2 s, seconds above.
 */
const rateTick = (value: number, top: number) => fmtFixed(value, top < 3 ? 1 : 0);
const durationTick = (value: number, top: number) =>
  top < 2000 ? fmtInt(value) + " ms" : fmtFixed(value / 1000, top < 10_000 ? 1 : 0) + " s";

type Quantiles = { p50: number | null; p99: number | null };

function exchangeSeries(
  history: PipelineMetrics[],
  pick: (row: PipelineMetrics["by_exchange"][number], sample: PipelineMetrics) => number | null,
): LineSeries[] {
  return ["binance", "coinbase"].map((exchange) => ({
    id: exchange,
    label: exchangeName(exchange),
    color: EXCHANGE_COLOR[exchange],
    points: history.map((sample) => {
      const row = sample.by_exchange.find((entry) => entry.exchange === exchange);
      return { t: sample.generated_at, v: row ? pick(row, sample) : null };
    }),
  }));
}

function span(history: PipelineMetrics[]): string {
  if (history.length === 0) return "no sample yet";
  const first = history[0].generated_at;
  const last = history[history.length - 1].generated_at;
  if (history.length === 1) return `1 sample, at ${fmtTime(last)} UTC on ${fmtDateTime(last).split(",")[0]}`;
  return `${fmtInt(history.length)} samples, ${fmtTime(first)} to ${fmtTime(last)} UTC on ${fmtDateTime(last).split(",")[0]}`;
}

function Fact({
  name,
  value,
  children,
  field,
}: {
  name: string;
  value: string;
  children: ReactNode;
  field?: string;
}) {
  return (
    <tr>
      <th scope="row" className="left font-medium">
        {name}
      </th>
      <td className="num font-semibold text-ink" data-figure={field}>
        {value}
      </td>
      <td className="wrap">
        <div className="max-w-[58ch]">{children}</div>
      </td>
    </tr>
  );
}

function FactTable({ children, label }: { children: ReactNode; label: string }) {
  return (
    <div className="panel scroll-x">
      <table className="data-table" aria-label={label}>
        <thead>
          <tr>
            <th scope="col">Measure</th>
            <th scope="col">Value</th>
            <th scope="col" className="left">
              What it says
            </th>
          </tr>
        </thead>
        <tbody>{children}</tbody>
      </table>
    </div>
  );
}

function QuantileCells({ q, field, strong }: { q: Quantiles; field?: string; strong?: boolean }) {
  const cls = strong ? "font-semibold text-ink" : undefined;
  return (
    <>
      <td className={cls} data-figure={field ? field + "-p50" : undefined}>
        {fmtMs(q.p50)}
      </td>
      <td className={cls} data-figure={field ? field + "-p99" : undefined}>
        {fmtMs(q.p99)}
      </td>
    </>
  );
}

export function PipelineView() {
  const status = useStatus();
  const metrics = useMetrics();
  const history = useHistory();
  const age = useDataAge();
  const recorded = status.mode === "recorded";
  const ready = metrics !== null || status.nothingToShow;

  const throughput = useMemo<LineSeries[]>(
    () => [
      ...exchangeSeries(history, (row) => row.events_per_second),
      {
        id: "total",
        label: "Both exchanges",
        endLabel: "Both",
        color: "var(--ink-2)",
        points: history.map((sample) => ({
          t: sample.generated_at,
          v: sample.throughput.events_per_second,
        })),
      },
    ],
    [history],
  );
  const before = useMemo(
    () => exchangeSeries(history, (row) => row.exchange_to_collector.p50),
    [history],
  );
  const inside = useMemo(
    () => exchangeSeries(history, (row) => row.collector_to_clickhouse.p50),
    [history],
  );
  const latencyDomain = useMemo<[number, number] | undefined>(() => {
    let high = 0;
    for (const series of [...before, ...inside]) {
      for (const point of series.points) if (point.v !== null) high = Math.max(high, point.v);
    }
    return high > 0 ? [0, high] : undefined;
  }, [before, inside]);
  const watermark = useMemo<LineSeries[]>(
    () =>
      Object.keys(PARTITION_EXCHANGE).map((partition) => ({
        id: "partition-" + partition,
        label: `Partition ${partition}, ${exchangeName(PARTITION_EXCHANGE[partition])}`,
        endLabel: exchangeName(PARTITION_EXCHANGE[partition]),
        color: EXCHANGE_COLOR[PARTITION_EXCHANGE[partition]],
        points: history.map((sample) => {
          const mark = sample.flink.partition_watermarks[partition];
          return {
            t: sample.generated_at,
            // No point when the watermark is ahead of the clock (the end of a replay).
            v: mark === undefined || mark > sample.generated_at ? null : sample.generated_at - mark,
          };
        }),
      })),
    [history],
  );

  if (!metrics) {
    return (
      // The footer waits below the window: it does not jump when the answer arrives.
      <div data-pipeline-ready={ready} className="mt-8 min-h-screen">
        <p className="text-body text-ink-2">
          {status.nothingToShow
            ? "No data source: see the note at the top of the page."
            : status.mode === "connecting"
              ? WAITING + "."
              : "The pipeline metrics could not be read."}
        </p>
      </div>
    );
  }

  const m = metrics;
  const origin = recorded ? "recorded answer of " : "";
  const when = `${fmtTime(m.generated_at)} UTC on ${fmtDateTime(m.generated_at).split(",")[0]}`;
  const sampling = recorded
    ? "one answer every 5 s, saved while the capture was being replayed"
    : "sampled since this site was opened in this tab, every 5 s after a faster start";
  const partitions = Object.keys(m.flink.partition_watermarks).sort();
  const newestTrade = m.by_exchange.reduce<number | null>(
    (newest, row) =>
      row.last_event_time === null ? newest : Math.max(newest ?? 0, row.last_event_time),
    null,
  );
  const noFlink = m.flink.job_state === null;

  return (
    <div data-pipeline-ready={ready} data-samples={history.length}>
      <div className="mt-8 grid grid-cols-[minmax(0,1fr)] gap-x-10 gap-y-6 sm:grid-cols-2 lg:grid-cols-4">
        <Figure
          size="headline"
          name="throughput-eps"
          label="Trades per second, last 60 s"
          value={fmtRate(m.throughput.events_per_second)}
          note={`${fmtRate(m.throughput.events_per_second_5m)} per second over the last 5 minutes`}
          source={
            <>
              <code>throughput.events_per_second</code>, {origin}
              <code>GET /pipeline/metrics</code>
            </>
          }
        />
        <Figure
          name="own-p50"
          label="The pipeline's own latency, median"
          value={fmtMs(m.latency_ms.collector_to_clickhouse.p50)}
          source={
            <>
              <code>collector_to_clickhouse.p50</code>, {fmtInt(m.latency_ms.samples)} trades
            </>
          }
        />
        <Figure
          name="own-p99"
          label="The same, 99th percentile"
          value={fmtMs(m.latency_ms.collector_to_clickhouse.p99)}
          source={
            <>
              <code>collector_to_clickhouse.p99</code>, exact quantile
            </>
          }
        />
        <Figure
          name="freshness"
          label="Newest row in the store"
          value={
            m.freshness_ms === null
              ? age === null
                ? MISSING
                : fmtAge(age) + " old"
              : fmtDuration(m.freshness_ms) + " old"
          }
          source={
            m.freshness_ms === null ? (
              <>
                <code>freshness_ms</code> is null: nothing inserted in the last 5 minutes
              </>
            ) : (
              <>
                <code>freshness_ms</code> at {when}
              </>
            )
          }
        />
      </div>

      <Section
        title="Throughput"
        id="throughput"
        intro="How many trades reach ClickHouse each second. This is the market's activity on 11 markets, not a capacity figure: no load test was done."
      >
        <div className="grid grid-cols-[minmax(0,1fr)] gap-6 xl:grid-cols-[minmax(0,3fr)_minmax(0,2fr)]">
          <ChartFrame
            title="Trades per second, by exchange"
            subtitle="Each point is the mean of the 60 s before it."
            legend={
              <Legend
                items={[
                  ...EXCHANGE_LEGEND,
                  { label: "Both exchanges", color: "var(--ink-2)", mark: "line" },
                ]}
              />
            }
            table={
              <TableView label="Trades per second, newest first">
                <table className="data-table">
                  <thead className="sticky top-0 bg-surface">
                    <tr>
                      <th scope="col">Time (UTC)</th>
                      <th scope="col">Binance</th>
                      <th scope="col">Coinbase</th>
                      <th scope="col">Both</th>
                    </tr>
                  </thead>
                  <tbody>
                    {[...history].reverse().map((sample) => (
                      <tr key={sample.generated_at}>
                        <td>{fmtTime(sample.generated_at)}</td>
                        {["binance", "coinbase"].map((exchange) => (
                          <td key={exchange}>
                            {fmtRate(
                              sample.by_exchange.find((row) => row.exchange === exchange)
                                ?.events_per_second,
                            )}
                          </td>
                        ))}
                        <td>{fmtRate(sample.throughput.events_per_second)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </TableView>
            }
            source={
              <>
                <code>by_exchange[].events_per_second</code> and{" "}
                <code>throughput.events_per_second</code>: {sampling}. {span(history)}.
              </>
            }
          >
            <LineChart
              series={throughput}
              format={perSecond}
              tickFormat={rateTick}
              unit="per second"
              includeZero
              endLabels
              height={240}
              ariaLabel="Line chart of the trades per second reaching ClickHouse, for Binance, Coinbase and both."
              empty="No sample yet."
            />
          </ChartFrame>
          <div>
            <div className="panel scroll-x">
              <table className="data-table" aria-label="Throughput by exchange">
                <thead>
                  <tr>
                    <th scope="col">Exchange</th>
                    <th scope="col">Per second, 60 s</th>
                    <th scope="col">Trades, 5 min</th>
                    <th scope="col">Newest trade (UTC)</th>
                  </tr>
                </thead>
                <tbody>
                  {m.by_exchange.map((row) => (
                    <tr key={row.exchange} data-exchange={row.exchange}>
                      <th scope="row" className="left font-medium">
                        {exchangeName(row.exchange)}
                      </th>
                      <td data-field="events_per_second">{fmtRate(row.events_per_second)}</td>
                      <td data-field="trades_5m">{fmtInt(row.trades_5m)}</td>
                      <td>{fmtTime(row.last_event_time)}</td>
                    </tr>
                  ))}
                  <tr>
                    <th scope="row" className="left font-medium">
                      Both
                    </th>
                    <td>{fmtRate(m.throughput.events_per_second)}</td>
                    <td data-figure="trades-5m">{fmtInt(m.throughput.trades_5m)}</td>
                    <td>{fmtTime(newestTrade)}</td>
                  </tr>
                </tbody>
              </table>
            </div>
            <p className="source-line mt-2">
              {origin}
              <code>GET /pipeline/metrics</code> at {when}. Over the whole 5 minute window the
              mean is {fmtRate(m.throughput.events_per_second_5m)} per second (
              <code>events_per_second_5m</code>).
              {m.by_exchange.length === 0 ? " No trade was inserted in the window." : ""}
            </p>
          </div>
        </div>
      </Section>

      <Section
        title="Latency"
        id="latency"
        intro="Measured for every trade inserted during the last 5 minutes, from the timestamp the exchange gave it to the moment its row can be queried. Exact quantiles, in milliseconds."
      >
        <div className="panel scroll-x">
          <table className="data-table" aria-label="Latency by span and by exchange">
            <thead>
              <tr>
                <th scope="col" rowSpan={2} className="align-bottom">
                  Trades of
                </th>
                <th scope="colgroup" colSpan={2}>
                  End to end
                </th>
                <th scope="colgroup" colSpan={2}>
                  Before the pipeline: exchange to collector
                </th>
                <th scope="colgroup" colSpan={2} className="text-ink">
                  The pipeline: collector to ClickHouse
                </th>
                <th scope="col" rowSpan={2} className="align-bottom">
                  Trades measured
                </th>
              </tr>
              <tr>
                <th scope="col">p50</th>
                <th scope="col">p99</th>
                <th scope="col">p50</th>
                <th scope="col">p99</th>
                <th scope="col">p50</th>
                <th scope="col">p99</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <th scope="row" className="left font-medium">
                  Both exchanges
                </th>
                <QuantileCells q={m.latency_ms.end_to_end} field="latency-e2e" />
                <QuantileCells q={m.latency_ms.exchange_to_collector} field="latency-before" />
                <QuantileCells q={m.latency_ms.collector_to_clickhouse} field="latency-own" strong />
                <td data-figure="latency-samples">{fmtInt(m.latency_ms.samples)}</td>
              </tr>
              {m.by_exchange.map((row) => (
                <tr key={row.exchange}>
                  <th scope="row" className="left font-medium">
                    {exchangeName(row.exchange)}
                  </th>
                  <QuantileCells q={row.end_to_end} />
                  <QuantileCells q={row.exchange_to_collector} />
                  <QuantileCells q={row.collector_to_clickhouse} strong />
                  <td>{fmtInt(row.trades_5m)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <p className="source-line mt-2">
          <code>latency_ms</code> and <code>by_exchange[]</code>, {origin}
          <code>GET /pipeline/metrics</code> at {when}.
          {m.latency_ms.samples === 0
            ? " No trade was inserted during the window: the quantiles are null, shown as n/a."
            : ""}
        </p>

        <div className="mt-6 max-w-[58ch] space-y-3 text-body">
          <p>
            <span className="font-semibold">Which part the pipeline owns.</span> Only the last
            span: from the collector receiving a trade to its row in ClickHouse, through
            Redpanda and the ClickHouse consumer flush. The span before it is the network, the
            exchange&apos;s own batching and the offset between the exchange clock and this
            host, which is not corrected.
          </p>
          <p className="text-ink-2">
            The definition, as the gateway gives it:{" "}
            <span className="text-ink" data-figure="latency-definition">
              {m.latency_ms.definition}
            </span>
          </p>
          {m.collector.length === 0 ? (
            <p className="text-ink-2">
              During a replay the first span is the delay recorded on the day of the capture,
              replayed as it was; the second span is measured{" "}
              {recorded ? "during the replay itself" : "now, on this run"}.
            </p>
          ) : null}
        </div>

        <div className="mt-6 grid grid-cols-[minmax(0,1fr)] gap-6 lg:grid-cols-[minmax(0,1fr)_minmax(0,1fr)]">
          <LatencyChart
            title="Before the pipeline: exchange to collector, median"
            field="exchange_to_collector"
            series={before}
            domain={latencyDomain}
            history={history}
            sampling={sampling}
          />
          <LatencyChart
            title="The pipeline: collector to ClickHouse, median"
            field="collector_to_clickhouse"
            series={inside}
            domain={latencyDomain}
            history={history}
            sampling={sampling}
          />
        </div>
      </Section>

      <Section
        title="Watermark"
        id="watermark"
        intro="Flink closes a window when its event time watermark passes the end of that window. The watermark of the job is the lowest of the partitions, so a lagging exchange holds every candle back instead of having its trades declared late."
      >
        <div className="grid grid-cols-[minmax(0,1fr)] gap-6 xl:grid-cols-[minmax(0,3fr)_minmax(0,2fr)]">
          <ChartFrame
            title="Watermark delay per partition"
            subtitle="Wall clock minus the watermark of each partition of trades.raw.v1. The floor is the 2 s out of orderness bound."
            legend={<Legend items={EXCHANGE_LEGEND.map((item, index) => ({ ...item, label: `Partition ${index}, ${item.label}` }))} />}
            table={
              <TableView label="Watermark delay per partition, newest first">
                <table className="data-table">
                  <thead className="sticky top-0 bg-surface">
                    <tr>
                      <th scope="col">Time (UTC)</th>
                      <th scope="col">Partition 0, Binance</th>
                      <th scope="col">Partition 1, Coinbase</th>
                      <th scope="col">Job</th>
                    </tr>
                  </thead>
                  <tbody>
                    {[...history].reverse().map((sample) => (
                      <tr key={sample.generated_at}>
                        <td>{fmtTime(sample.generated_at)}</td>
                        {["0", "1"].map((partition) => {
                          const mark = sample.flink.partition_watermarks[partition];
                          return (
                            <td key={partition}>
                              {mark === undefined
                                ? MISSING
                                : fmtBehind(sample.generated_at - mark)}
                            </td>
                          );
                        })}
                        <td>{fmtBehind(sample.flink.watermark_delay_ms)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </TableView>
            }
            source={
              <>
                <code>generated_at</code> minus <code>flink.partition_watermarks</code>:{" "}
                {sampling}. {span(history)}.
              </>
            }
          >
            <LineChart
              series={watermark}
              format={seconds}
              tickFormat={durationTick}
              unit=""
              includeZero
              endLabels
              height={240}
              ariaLabel="Line chart of the watermark delay of each partition of the raw trades topic."
              empty="Flink has not reported a watermark yet."
            />
          </ChartFrame>
          <div>
            <div className="panel scroll-x">
              <table className="data-table" aria-label="Watermark per partition">
                <thead>
                  <tr>
                    <th scope="col">Partition</th>
                    <th scope="col">Watermark (UTC)</th>
                    <th scope="col" className="wrap">
                      Behind the clock
                    </th>
                    <th scope="col" className="wrap">
                      Behind its newest trade
                    </th>
                  </tr>
                </thead>
                <tbody>
                  {partitions.length === 0 ? (
                    <tr>
                      <td colSpan={4} className="wrap">
                        {noFlink
                          ? "Flink did not answer: no watermark to show."
                          : "Flink has not reported a watermark for any partition yet."}
                      </td>
                    </tr>
                  ) : (
                    partitions.map((partition) => {
                      const mark = m.flink.partition_watermarks[partition];
                      const exchange = PARTITION_EXCHANGE[partition];
                      const newest = m.by_exchange.find((row) => row.exchange === exchange)
                        ?.last_event_time;
                      return (
                        <tr key={partition} data-partition={partition}>
                          <th scope="row" className="left font-medium">
                            {partition}
                            {exchange ? ", " + exchangeName(exchange) : ""}
                          </th>
                          <td>{fmtTime(mark, { millis: true })}</td>
                          <td data-field="behind-clock">
                            {fmtBehind(m.generated_at - mark)}
                          </td>
                          <td>
                            {newest === null || newest === undefined
                              ? MISSING
                              : fmtBehind(newest - mark)}
                          </td>
                        </tr>
                      );
                    })
                  )}
                  <tr>
                    <th scope="row" className="left font-medium">
                      Job (the lowest)
                    </th>
                    <td>{fmtTime(m.flink.watermark, { millis: true })}</td>
                    <td data-figure="watermark-delay">{fmtBehind(m.flink.watermark_delay_ms)}</td>
                    <td>{MISSING}</td>
                  </tr>
                </tbody>
              </table>
            </div>
            <p className="source-line mt-2">
              <code>flink.watermark</code>, <code>flink.partition_watermarks</code> and{" "}
              <code>by_exchange[].last_event_time</code>, {origin}
              <code>GET /pipeline/metrics</code> at {when}. Partition 0 carries Binance,
              partition 1 Coinbase.
              {m.flink.watermark_delay_ms !== null && m.flink.watermark_delay_ms < 0
                ? " A negative delay: the watermark is ahead of the clock because the replay has ended. Its last record per partition is a sentinel that only moves the watermark, so that the last window closes."
                : ""}
            </p>
          </div>
        </div>
      </Section>

      <Section
        title="Flink job, checkpoints and late trades"
        id="flink"
        intro="One job reads the raw trades once and writes the candles, the gap, the anomaly flags and the late trades."
      >
        <FactTable label="Flink job">
          <Fact name="Job state" value={m.flink.job_state ?? "no answer"} field="job-state">
            {noFlink
              ? "Flink did not answer the gateway: every Flink figure below is unknown, not zero."
              : `Job ${m.flink.job_id ?? MISSING}, running for ${fmtAge(m.flink.uptime_ms)}.`}
          </Fact>
          <Fact
            name="Checkpoints completed"
            value={fmtInt(m.flink.checkpoints_completed)}
            field="checkpoints-completed"
          >
            One every 10 s. A restart resumes from the newest: state and source offsets are
            restored together.
          </Fact>
          <Fact name="Checkpoints failed" value={fmtInt(m.flink.checkpoints_failed)}>
            Should stay at 0.
          </Fact>
          <Fact
            name="Last checkpoint"
            value={
              m.flink.last_checkpoint_duration_ms === null
                ? MISSING
                : `${fmtDuration(m.flink.last_checkpoint_duration_ms)}, ${fmtBytes(m.flink.last_checkpoint_size_bytes)}`
            }
          >
            Duration and size of the state written: the open windows and the 5 minute history
            behind the anomaly rule.
          </Fact>
          <Fact name="Late trades, 5 min" value={fmtInt(m.late_trades_5m)} field="late-trades">
            Trades that arrived at or behind the watermark. They are written to{" "}
            <code>trades.late.v1</code> and to the table <code>trades_late</code>, and left out
            of every candle: routed, not dropped.
          </Fact>
        </FactTable>
        <p className="source-line mt-2">
          <code>flink</code> and <code>late_trades_5m</code>, {origin}
          <code>GET /pipeline/metrics</code> at {when}. The gateway reads Flink&apos;s metrics
          twice, 350 ms apart, because Flink refreshes them only when asked.
        </p>
      </Section>

      <Section
        title="Consumer lag"
        id="lag"
        intro="Records written to Redpanda that a consumer has not taken yet."
      >
        <FactTable label="Consumer lag">
          <Fact
            name="Flink, not read yet"
            value={fmtInt(m.consumer_lag.flink_pending_records)}
            field="lag-pending"
          >
            What the Kafka source of Flink reports as pending. The real backlog.
          </Fact>
          <Fact
            name="Flink, not committed yet"
            value={fmtInt(m.consumer_lag.flink_committed_lag)}
            field="lag-committed"
          >
            Log end minus the offsets Flink committed. Flink commits only at checkpoints, every
            10 s, so this is an upper bound: a few hundred records is normal.
          </Fact>
          <Fact
            name="ClickHouse, raw trades"
            value={fmtInt(m.consumer_lag.clickhouse_lag)}
            field="lag-clickhouse"
          >
            The same computation for the ClickHouse consumer that stores every trade.
          </Fact>
        </FactTable>
        <p className="source-line mt-2">
          <code>consumer_lag</code>, {origin}
          <code>GET /pipeline/metrics</code> at {when}. A value shown as n/a means the broker or
          Flink did not answer: unknown, not zero.
        </p>
      </Section>

      <Section
        title="Collector"
        id="collector"
        intro="One WebSocket connection per exchange, public feeds, no key. The counters run since the collector started."
      >
        {m.collector.length === 0 ? (
          <div className="panel w-fit max-w-full px-4 py-4 text-body [&>p]:max-w-[58ch]">
            <p>
              <span className="font-semibold">No report from the collector in the last 24 hours.</span>{" "}
              {recorded
                ? "Expected here: this session was recorded during a replay, and a replay writes the recorded trades to Redpanda without the collector."
                : "Expected during a replay: the replayer writes the recorded trades to Redpanda and the collector does not run. Otherwise the collector is stopped."}
            </p>
            <p className="mt-2 text-ink-2">
              With <code>make live</code> this table lists, for each exchange, whether it is
              connected, the reconnections, the gaps found in the sequential trade ids and the
              trades missed in them. Missed trades are counted, not backfilled.
            </p>
          </div>
        ) : (
          <div className="panel scroll-x">
            <table className="data-table" aria-label="Collector counters by exchange">
              <thead>
                <tr>
                  <th scope="col">Exchange</th>
                  <th scope="col" className="left">
                    Connection
                  </th>
                  <th scope="col">Trades sent</th>
                  <th scope="col">Reconnections</th>
                  <th scope="col">Gaps</th>
                  <th scope="col">Trades missed</th>
                  <th scope="col">Duplicates</th>
                  <th scope="col">Parse errors</th>
                  <th scope="col">Produce errors</th>
                  <th scope="col">Reported (UTC)</th>
                </tr>
              </thead>
              <tbody>
                {m.collector.map((row) => (
                  <tr key={row.exchange} data-exchange={row.exchange}>
                    <th scope="row" className="left font-medium">
                      {exchangeName(row.exchange)}
                    </th>
                    <td className="left">{row.connected ? "connected" : "disconnected"}</td>
                    <td data-field="trades_total">{fmtInt(row.trades_total)}</td>
                    <td data-field="reconnects_total">{fmtInt(row.reconnects_total)}</td>
                    <td>{fmtInt(row.gaps_total)}</td>
                    <td>{fmtInt(row.missed_trades_total)}</td>
                    <td>{fmtInt(row.duplicates_total)}</td>
                    <td>{fmtInt(row.parse_errors_total)}</td>
                    <td>{fmtInt(row.produce_errors_total)}</td>
                    <td>{fmtTime(row.reported_at)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        <p className="source-line mt-2">
          <code>collector</code>, {origin}
          <code>GET /pipeline/metrics</code> at {when}: the newest record of each exchange on{" "}
          <code>collector.status.v1</code>, published every 5 s.
        </p>
      </Section>
    </div>
  );
}

function LatencyChart({
  title,
  field,
  series,
  domain,
  history,
  sampling,
}: {
  title: string;
  field: "exchange_to_collector" | "collector_to_clickhouse";
  series: LineSeries[];
  domain: [number, number] | undefined;
  history: PipelineMetrics[];
  sampling: string;
}) {
  return (
    <ChartFrame
      title={title}
      legend={<Legend items={EXCHANGE_LEGEND} />}
      table={
        <TableView label={title + ", newest first"}>
          <table className="data-table">
            <thead className="sticky top-0 bg-surface">
              <tr>
                <th scope="col">Time (UTC)</th>
                <th scope="col">Binance p50</th>
                <th scope="col">Binance p99</th>
                <th scope="col">Coinbase p50</th>
                <th scope="col">Coinbase p99</th>
              </tr>
            </thead>
            <tbody>
              {[...history].reverse().map((sample) => (
                <tr key={sample.generated_at}>
                  <td>{fmtTime(sample.generated_at)}</td>
                  {["binance", "coinbase"].flatMap((exchange) => {
                    const row = sample.by_exchange.find((entry) => entry.exchange === exchange);
                    return [
                      <td key={exchange + "50"}>{fmtMs(row?.[field].p50)}</td>,
                      <td key={exchange + "99"}>{fmtMs(row?.[field].p99)}</td>,
                    ];
                  })}
                </tr>
              ))}
            </tbody>
          </table>
        </TableView>
      }
      source={
        <>
          <code>by_exchange[].{field}.p50</code>, each over the 5 minutes before it: {sampling}.{" "}
          {span(history)}. Both charts share one vertical scale.
        </>
      }
    >
      <LineChart
        series={series}
        format={seconds}
        tickFormat={durationTick}
        unit=""
        includeZero
        endLabels
        domain={domain}
        height={220}
        ariaLabel={`Line chart: ${title}, for Binance and Coinbase.`}
        empty="No trade in the window yet."
      />
    </ChartFrame>
  );
}
