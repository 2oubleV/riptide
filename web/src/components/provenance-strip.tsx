"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";

import { WAITING } from "@/lib/env";
import { fmtAge, fmtDateTime, fmtDuration, fmtInt, fmtRate, fmtTime, MISSING } from "@/lib/format";
import type { PipelineMetrics } from "@/lib/schemas";
import type { Status } from "@/lib/store";

import { useDataAge, useMetrics, useStatus } from "./data-provider";
import { MODE_WORD, StatusMark } from "./status-mark";

interface Stage {
  id: string;
  name: string;
  href: string;
  figure: string;
  unit: string;
  title: string;
}

function sum(values: number[]): number {
  return values.reduce((total, value) => total + value, 0);
}

/** One real figure per stage, read from GET /pipeline/metrics (or from the recorded answer). */
function stages(metrics: PipelineMetrics | null, status: Status): Stage[] {
  const m = metrics;
  const collector = m && m.collector.length > 0 ? m.collector : null;
  // Trades arrive (or were recorded) while the collector reports nothing: the feed is the
  // replayer. When nothing arrives either, only the missing report is stated.
  const replayed =
    m !== null && !collector && (status.mode === "recorded" || status.mode === "live");
  const ahead = m !== null && m.flink.watermark_delay_ms !== null && m.flink.watermark_delay_ms < 0;
  return [
    {
      id: "exchanges",
      name: "Exchanges",
      href: "/architecture#exchanges",
      figure: m ? fmtRate(m.throughput.events_per_second) : MISSING,
      unit: "trades per second",
      title: "throughput.events_per_second: trades inserted during the last 60 s, per second",
    },
    {
      id: "collector",
      name: "Collector",
      href: "/pipeline#collector",
      figure: collector
        ? fmtInt(sum(collector.map((c) => c.trades_total)))
        : replayed
          ? "replay"
          : m
            ? "no report"
            : MISSING,
      unit: collector ? "trades sent" : replayed ? "of a real capture" : "in the last 24 h",
      title: collector
        ? "collector[].trades_total: trades produced since the collector started"
        : replayed
          ? "collector is empty while trades arrive: the feed is the replayer, which runs the same normalisers"
          : "collector is empty: no status record of the collector in the last 24 h",
    },
    {
      id: "redpanda",
      name: "Redpanda",
      href: "/pipeline#lag",
      figure: m ? fmtInt(m.consumer_lag.flink_committed_lag) : MISSING,
      unit: "records of lag",
      title:
        "consumer_lag.flink_committed_lag: log end minus the offsets Flink committed (an upper bound, Flink commits at checkpoints)",
    },
    {
      id: "flink",
      name: "Flink SQL",
      href: "/pipeline#watermark",
      // After the sentinel that ends a replay the watermark is ahead of the clock: said so.
      figure: !m
        ? MISSING
        : ahead
          ? fmtAge(-(m.flink.watermark_delay_ms as number))
          : fmtDuration(m.flink.watermark_delay_ms),
      unit: ahead ? "watermark ahead" : "watermark delay",
      title: ahead
        ? "flink.watermark_delay_ms is negative: the sentinel that ends a replay moved the watermark past the clock"
        : "flink.watermark_delay_ms: wall clock minus the event time watermark",
    },
    {
      id: "clickhouse",
      name: "ClickHouse",
      href: "/pipeline#throughput",
      figure: m ? fmtInt(m.throughput.trades_5m) : MISSING,
      unit: "trades in 5 min",
      title: "throughput.trades_5m: trades inserted during the 5 minute window",
    },
    {
      id: "gateway",
      name: "Gateway",
      href: "/pipeline#latency",
      figure: m ? fmtDuration(m.latency_ms.end_to_end.p50) : MISSING,
      unit: "end to end, p50",
      title: "latency_ms.end_to_end.p50: exchange timestamp to queryable row, median",
    },
  ];
}

function produced(status: Status, age: number | null): { line: string; detail: string } {
  if (status.mode === "connecting") {
    return { line: WAITING, detail: "" };
  }
  if (status.mode === "recorded") {
    if (!status.session) return { line: "No recorded session in this build", detail: "" };
    return {
      line: "Real capture, replayed",
      detail: fmtDateTime(status.session.data_to),
    };
  }
  const asOf = status.asOf === null ? "" : "as of " + fmtTime(status.asOf) + " UTC";
  if (status.mode === "live") {
    return { line: "Data " + fmtAge(age) + " old", detail: asOf };
  }
  return {
    line: age === null ? "No data in the store" : "Last data " + fmtAge(age) + " ago",
    detail: asOf,
  };
}

/**
 * The signature of the dashboard family: under the navigation, on every page, the stages
 * of the pipeline in order, each with a figure read from the data, and when the data was
 * produced. Stages that feed the current page are in ink, the others recede.
 */
export function ProvenanceStrip() {
  const pathname = usePathname();
  const status = useStatus();
  const metrics = useMetrics();
  const age = useDataAge();
  const feeds = pathname !== "/architecture";
  const list = stages(metrics, status);
  const when = produced(status, age);
  const shown = status.nothingToShow ? "none" : status.mode;
  return (
    <section aria-label="Where the numbers come from" className="border-b border-hairline">
      {/* The state sits on the right only from 1280 px, where the column is 1200 px wide
          and the six stages have room beside it; below, it takes its own line on top. */}
      <div className="column flex flex-col xl:flex-row xl:items-stretch">
        <div
          className="order-first flex shrink-0 flex-wrap items-baseline gap-x-3 border-b border-hairline py-2.5 text-caption xl:order-last xl:min-w-[176px] xl:flex-col xl:flex-nowrap xl:items-start xl:justify-center xl:gap-y-0 xl:border-b-0 xl:border-l xl:py-2.5 xl:pl-4"
          data-mode={status.mode}
        >
          <p
            role="status"
            className="flex items-center gap-1.5 whitespace-nowrap font-semibold text-ink"
          >
            <StatusMark mode={shown} />
            {MODE_WORD[shown]}
          </p>
          <p className="num whitespace-nowrap text-ink-2">
            {when.line}
            {when.detail ? (
              <>
                <span className="xl:hidden">, </span>
                <span className="xl:block">{when.detail}</span>
              </>
            ) : (
              // The line of the date is kept: the page does not move when it arrives.
              <span className="hidden xl:block">&nbsp;</span>
            )}
          </p>
        </div>
        {/* 6 px of padding on the left, taken back by the margin: room for the focus ring
            of the first stage inside the row that scrolls. */}
        <ol className="scroll-x -ml-1.5 flex min-w-0 flex-1 items-stretch py-3 pl-1.5">
          {list.map((stage, index) => (
            <li
              key={stage.id}
              className={"flex flex-[1_0_auto] flex-col " + (feeds ? "text-ink" : "text-ink-2")}
            >
              <div className="flex items-center">
                <Link
                  href={stage.href}
                  className="shrink-0 text-caption font-medium no-underline hover:underline"
                >
                  {stage.name}
                </Link>
                <span
                  aria-hidden="true"
                  className={
                    "mx-3 h-px min-w-5 flex-1 " + (index < list.length - 1 ? "bg-axis" : "")
                  }
                />
              </div>
              <p className="num mt-0.5 whitespace-nowrap pr-4 text-caption" title={stage.title}>
                <span className="text-body font-semibold" data-figure={"strip-" + stage.id}>
                  {stage.figure}
                </span>{" "}
                <span className="text-ink-2">{stage.unit}</span>
              </p>
            </li>
          ))}
        </ol>
      </div>
    </section>
  );
}
