import type { Metadata } from "next";
import Link from "next/link";
import type { ReactNode } from "react";

import { PipelineDiagram } from "@/components/architecture/diagram";
import { PageHeader, Section } from "@/components/page-header";

export const metadata: Metadata = {
  title: "Architecture",
  description:
    "How Riptide is built: exchanges, collector, Redpanda, Flink SQL, ClickHouse, gateway, dashboard. The main decisions with their reasons, the measured numbers, the limits, what is online and what never ran.",
};

function Decision({ title, id, children }: { title: string; id?: string; children: ReactNode }) {
  return (
    <div
      id={id}
      className="grid grid-cols-[minmax(0,1fr)] gap-x-10 gap-y-2 border-t border-hairline py-6 md:grid-cols-[minmax(0,260px)_minmax(0,58ch)]"
    >
      <h3 className="text-lead font-semibold">{title}</h3>
      <div className="space-y-3 text-body">{children}</div>
    </div>
  );
}

const RUNS: { label: string; values: [string, string, string, string]; strong?: boolean }[] = [
  { label: "Partition layout", values: ["2 per exchange", "2 per exchange", "1 per exchange", "1 per exchange"] },
  { label: "Trades inserted", values: ["57 680", "55 449", "28 611", "35 511"] },
  { label: "Trades per second, mean", values: ["191.0", "184.4", "94.4", "117.3"] },
  { label: "Busiest second, trades", values: ["3 472", "1 645", "703", "872"] },
  { label: "End to end, p50 / p99 (ms)", values: ["621 / 6 458", "611 / 3 842", "715 / 13 462", "806 / 13 576"] },
  { label: "Exchange to collector, p50 / p99 (ms)", values: ["246 / 5 899", "214 / 3 392", "300 / 13 112", "332 / 13 087"] },
  { label: "Collector to ClickHouse, p50 / p99 (ms)", values: ["305 / 1 009", "301 / 997", "330 / 1 024", "335 / 1 023"], strong: true },
  { label: "Coinbase alone, end to end, p50 / p99 (ms)", values: ["450 / 1 151", "390 / 1 086", "408 / 1 103", "414 / 1 213"] },
  { label: "1 s candle available after its window, p50 / p99 (ms)", values: ["3 497 / 7 778", "3 579 / 6 821", "3 282 / 16 474", "3 415 / 15 707"] },
  { label: "1 min candle available after its window, p50 / p99 (ms)", values: ["3 835 / 5 680", "4 073 / 5 683", "2 884 / 3 479", "3 426 / 16 318"] },
  { label: "Late trades", values: ["0", "0", "0", "0"] },
  { label: "Reconnections, gaps, missed trades", values: ["0, 0, 0", "0, 0, 0", "1, 6, 5 168", "0, 0, 0"] },
  { label: "Peak memory, whole stack (MiB)", values: ["1 245", "1 293", "1 336", "1 339"] },
];

const MEMORY: [string, string, string][] = [
  ["redpanda", "600", "112"],
  ["flink-jobmanager", "500", "386"],
  ["flink-taskmanager", "1 000", "533"],
  ["clickhouse", "800", "240"],
  ["gateway", "150", "66"],
  ["collector", "150", "36"],
];

const thin = (text: string) => text.replace(/(\d) (\d{3})/g, "$1\u202f$2");

export default function Page() {
  return (
    <>
      <PageHeader title="Architecture">
        How public trades from two exchanges become candles, a cross exchange gap and anomaly
        flags within a few seconds, why it is built this way, and what was measured or not.
      </PageHeader>
      <p className="prose-line mt-3 text-body text-ink-2">
        Riptide only reads public market data. It never places an order and never uses an API
        key or an account.
      </p>

      <figure className="panel mt-8" id="exchanges" data-diagram="" aria-labelledby="diagram-title">
        <div className="px-4 pt-4">
          <h2 id="diagram-title" className="text-body font-semibold">
            From the exchange to this page
          </h2>
          <p className="prose-line mt-1 text-caption text-ink-2">
            Redpanda is the hub: the collector writes to it, Flink reads the raw trades and
            writes its results back, ClickHouse stores every topic.
          </p>
        </div>
        <div className="px-4 pb-4 pt-4">
          <PipelineDiagram />
        </div>
        <figcaption className="border-t border-hairline px-4 py-2.5">
          <p className="source-line">
            <code>infra/docker-compose.yml</code>, <code>pipeline/flink/sql/</code>,{" "}
            <code>pipeline/clickhouse/initdb/01_schema.sql</code> and{" "}
            <code>docs/DECISIONS.md</code>. The provenance strip under the navigation follows
            the same stages, with figures read from the gateway.
          </p>
        </figcaption>
      </figure>

      <Section
        title="Decisions, with their reasons"
        id="decisions"
        intro="Each one is argued at length, with the tests that back it, in docs/DECISIONS.md. Nothing here is a claim that is not in that file."
      >
        <Decision title="One partition per exchange" id="partitions">
          <p>
            Flink computes the event time watermark per partition and takes the lowest. With the
            usual hash of the key, a partition mixes exchanges, and an exchange whose feed lags
            has its trades declared late against the clock of the other one. The recorded
            captures contain exactly that: Binance up to 32.3 s behind Coinbase.
          </p>
          <div className="panel scroll-x">
            <table className="data-table" aria-label="Late trades by partition layout">
              <thead>
                <tr>
                  <th scope="col">Layout of trades.raw.v1</th>
                  <th scope="col">Late trades, of 77&#x202f;500</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td className="whitespace-normal">one shared partition</td>
                  <td>9&#x202f;826 (12.7%)</td>
                </tr>
                <tr>
                  <td className="whitespace-normal">hash of the symbol over 4 partitions, 12 random layouts</td>
                  <td>from 0 to more than 9&#x202f;000</td>
                </tr>
                <tr>
                  <td className="whitespace-normal font-semibold">one exchange per partition</td>
                  <td className="font-semibold">0</td>
                </tr>
              </tbody>
            </table>
          </div>
          <p className="source-line">
            Flink&apos;s rule simulated on the <code>incident_reconnect</code> capture with the
            2 s bound (<code>simulate_late</code>, unit tested).
          </p>
          <p>
            With one exchange per partition a lagging exchange holds the watermark back: candles
            come later, but they are complete. Two partitions per exchange were tried first: a
            partition holding quiet markets delayed every candle (a median of 928 ms added on
            the sample capture, against 401 ms with one).
          </p>
        </Decision>

        <Decision title="Event time and watermarks">
          <p>
            Event time is the timestamp the exchange gives the trade. The watermark is that time
            minus 2 s per partition. The bound is the allowed lateness: 2 s is 14 times the worst
            disorder seen inside one exchange (142 ms on Coinbase, 0 ms on Binance).
          </p>
          <p>
            A partition silent for 10 s stops holding the watermark, otherwise one disconnected
            exchange would freeze every candle of the other. The cost is deliberate: trades an
            exchange delivers after a stall of more than 10 s are late.
          </p>
          <p>
            Candles are tumbling windows per market, emitted once, when the watermark passes the
            end of the window. A window without a trade produces no candle.
          </p>
        </Decision>

        <Decision title="Late trades are routed, not dropped">
          <p>
            The same predicate, negated, sends a late trade to <code>trades.late.v1</code> and to
            the table <code>trades_late</code>, with the watermark it was compared to. Late
            trades are left out of every aggregate and counted on the{" "}
            <Link href="/pipeline#flink">Pipeline page</Link>. In four live runs the count was 0.
          </p>
          <p>
            An integration test proves both sides: a trade 500 ms above the watermark lands in
            its candle, a trade 500 ms below it lands in <code>trades_late</code> and changes no
            candle.
          </p>
        </Decision>

        <Decision title="Avro and the schema registry">
          <p>
            One Avro schema per topic, kept in the repository and registered in Redpanda&apos;s
            schema registry. The reviewed file is the contract on every link: the Python
            producer registers it, Flink is given the same text, ClickHouse resolves it by id
            through the registry. A unit test compares the Flink columns with the schema files.
          </p>
          <p>
            Prices and quantities are doubles: every single value round trips exactly, a sum
            depends on the order of addition. This is an analytics pipeline, not a ledger.
          </p>
        </Decision>

        <Decision title="At least once, with ReplacingMergeTree">
          <p>
            An exactly once Kafka sink commits when a checkpoint completes, so readers would see
            candles only at checkpoint boundaries: up to 10 s of added latency on a dashboard
            whose point is to be live.
          </p>
          <p>
            At least once means a restart can emit a window twice. Every stored row has a
            natural key, the tables are <code>ReplacingMergeTree</code> ordered by that key, and
            the gateway reads them with <code>FINAL</code>: a duplicate replaces itself. A test
            sends 2&#x202f;000 trades and 20 candles a second time and checks that nothing
            changes.
          </p>
        </Decision>

        <Decision title="The replay mode">
          <p>
            A recorded capture of both feeds (79&#x202f;194 trades, 419 s) goes through the same
            normalisers as the live collector. It makes the stream testable: every 1 s and 1 min
            candle in ClickHouse is compared with a reference computed in plain Python. Open,
            high, low, close and count must be equal exactly; sums within a relative 1e-9
            (worst measured difference: 7.0e-14).
          </p>
          <p>
            The last window of a finite stream never closes, because nothing moves the watermark
            past it. The replayer ends with one sentinel record per partition, filtered out of
            every result, that only moves the watermark. Tested in both directions.
          </p>
          <p>
            Replayed at recorded speed and dated now, the same capture is the offline demo
            behind this dashboard, and the source of its recorded session.
          </p>
        </Decision>

        <Decision title="A gateway that can only read" id="gateway-decision">
          <p>
            Every query is a constant string with bound parameters, every limit is capped before
            the query, and the ClickHouse account behind it is read only: <code>INSERT</code>,{" "}
            <code>DROP</code> and changing a setting are refused by the server.
          </p>
          <p>
            The 1 min candle that is still open is assembled from the 1 s candles already
            emitted and marked as not final, so the chart moves during the minute without Flink
            emitting early.
          </p>
        </Decision>
      </Section>

      <Section
        title="Measured numbers"
        id="measured"
        intro="Four live runs of 5 minutes on real feeds, on 24 Dec 2026, on the development machine: macOS arm64, Docker Desktop, a home network link shared with other downloads. Each column is a single run."
      >
        <div className="panel scroll-x">
          <table className="data-table" aria-label="Four live runs">
            <thead>
              <tr>
                <th scope="col">Measure</th>
                <th scope="col">Run 1</th>
                <th scope="col">Run 2</th>
                <th scope="col">Run 3</th>
                <th scope="col">Run 4</th>
              </tr>
            </thead>
            <tbody>
              {RUNS.map((row) => (
                <tr key={row.label}>
                  <th scope="row" className={"left " + (row.strong ? "font-semibold" : "font-normal")}>
                    {row.label}
                  </th>
                  {row.values.map((value, index) => (
                    <td key={index} className={row.strong ? "font-semibold" : undefined}>
                      {thin(value)}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <p className="source-line mt-2">
          <code>docs/DECISIONS.md</code>, section &quot;Measured numbers&quot;, produced by{" "}
          <code>make live</code>. Exact quantiles over every trade inserted during the run.
        </p>
        <div className="mt-6 max-w-[58ch] space-y-3 text-body">
          <p>
            <span className="font-semibold">
              The pipeline&apos;s own latency is stable: about 0.3 s at the median and 1.0 s at
              p99
            </span>
            , in every run, whatever happened upstream. It is bounded by two flush intervals.
          </p>
          <p>
            The end to end tail is the Binance feed as received on this network, not the
            pipeline: Coinbase, on the same machine in the same seconds, stays near 1.2 s at
            p99. A server in a data centre should see something else. Measure there before
            quoting a number.
          </p>
          <p>
            Run 3 contains a real incident. The Binance stream went silent 24 s after
            connecting; the collector reconnected by itself and counted 5&#x202f;168 missing
            trades; Coinbase candles kept flowing; no trade was late. The missing trades are
            missing from the candles of that period.
          </p>
          <p>
            Candles arrive about 3.4 s after their window ends at the median: 2 s of watermark
            bound, plus the feed delay and the ClickHouse flush. Throughput is the
            market&apos;s, not a capacity figure.
          </p>
        </div>

        <h3 className="mt-10 text-lead font-semibold">Memory</h3>
        <p className="prose-line mt-2 text-body text-ink-2">
          Every container has a limit. Peak is the highest value seen across the four runs,
          sampled every 15 s.
        </p>
        <div className="panel scroll-x mt-4 max-w-[560px]">
          <table className="data-table" aria-label="Memory by container">
            <thead>
              <tr>
                <th scope="col">Container</th>
                <th scope="col">Limit (MiB)</th>
                <th scope="col">Peak used (MiB)</th>
              </tr>
            </thead>
            <tbody>
              {MEMORY.map(([name, limit, peak]) => (
                <tr key={name}>
                  <td>
                    <code>{name}</code>
                  </td>
                  <td>{thin(limit)}</td>
                  <td>{thin(peak)}</td>
                </tr>
              ))}
              <tr>
                <td className="font-semibold">Total</td>
                <td className="font-semibold">3&#x202f;200</td>
                <td className="font-semibold">1&#x202f;339</td>
              </tr>
            </tbody>
          </table>
        </div>
        <p className="source-line mt-2">
          <code>docs/DECISIONS.md</code>, section &quot;Memory&quot;. Fits a 4 GB server for this
          workload; 5 minutes is not a soak test.
        </p>
      </Section>

      <Section
        title="Limits"
        id="limits"
        intro="Known, and stated rather than hidden."
      >
        <ul className="max-w-[58ch] list-disc space-y-2 pl-5 text-body">
          <li>
            Failure recovery is implemented and was exercised once by hand, not by an automated
            test. Candles being identical after a failure in the middle of a busy stream is not
            verified.
          </li>
          <li>
            No soak test: the longest continuous run is 5 minutes. Memory growth, merges under a
            full retention window and the forced disconnection of Binance after 24 h have not
            been observed.
          </li>
          <li>No load test beyond what the market produced.</li>
          <li>Single node everywhere, replication factor 1.</li>
          <li>Missed trades are counted, not backfilled.</li>
          <li>
            The exchange to collector latency includes the clock offset between the exchange and
            the host. It is not corrected.
          </li>
          <li>Rate limiting in the gateway is per process and in memory.</li>
          <li>
            If the checkpoint directory is lost, windows that were open at that moment are
            recomputed from part of their trades. Raw trades are unaffected.
          </li>
        </ul>
      </Section>

      <Section title="What is online, and what never ran" id="never-ran">
        <ul className="max-w-[58ch] list-disc space-y-2 pl-5 text-body">
          <li>
            This dashboard is online at <code>riptide-streaming.vercel.app</code>, built by
            Vercel from the public repository on every push to <code>main</code>. It is built
            without a gateway: no pipeline is hosted behind that address, and it shows the
            recorded session only. Checked there on 25 Dec 2026: the four pages answer 200; 16
            loads in headless Chromium (4 pages, 375 and 1440 px, light and dark) with no
            horizontal overflow and no console message; the home page looked at in a real
            browser; 119 requests counted over the four pages, all of them to this address,
            none failed. Not checked there: Firefox, Safari, a touch device.
          </li>
          <li>
            The live and stale states have only run on the development machine, against the
            local stack. They have never run on a public host or over https.
          </li>
          <li>
            <code>.github/workflows/ci.yml</code>: the workflow calls the same Makefile targets
            as a developer. It has run twice on GitHub, both on 25 Dec 2026, and that is its
            whole history. The first run failed before any step: the <code>lint</code> and{" "}
            <code>unit</code> jobs could not resolve <code>astral-sh/setup-uv@v10</code>, a
            floating tag that action does not publish. With the action pinned to the commit of
            v10.4.2, the second run passed, all four jobs: lint 9&nbsp;s, unit 13&nbsp;s, web
            38&nbsp;s (<code>make web-check</code>), replay-integration 105&nbsp;s (
            <code>make demo</code> with Docker on <code>ubuntu-latest</code>: the stack, the
            replay of the capture and the comparison with the Python reference, then{" "}
            <code>make down</code>).
          </li>
          <li>
            <code>deploy/</code>: the production compose file, the Caddy configuration and the
            hardening checklist are written. The compose file passes{" "}
            <code>docker compose config</code>. None of it has run on a server: no VPS exists,
            and the gateway has never run on a public host.
          </li>
          <li>No soak test has run: the longest continuous run is 5 minutes.</li>
        </ul>
      </Section>

      <Section title="How this dashboard reads the pipeline" id="gateway">
        <div className="max-w-[58ch] space-y-3 text-body">
          <p>
            <span className="font-semibold">What serves this site at run time.</span> On a
            development machine, two processes. A Next.js server (<code>next start</code>,
            Node) that only hands out files: the four pages are static HTML, prerendered at
            build time, none is rendered on demand, and the server reads no data and calls
            nothing. And the gateway (FastAPI, in Docker), which the browser calls directly
            for every figure. On the public address,{" "}
            <code>riptide-streaming.vercel.app</code>, Vercel hosts the same four pages, built
            with the gateway set to <code>none</code>: no gateway is hosted, and every figure
            comes from the recorded session.
          </p>
          <p>
            With a gateway, the browser talks to it and to nothing else. One server sent
            events connection carries every closed candle and a sample of the trades for the
            whole site; the other pages poll a small answer every 5 s. Each answer is
            validated before anything is drawn. When the gateway cannot be reached, or when
            the site is published without one, the site itself hands out the recorded session
            as static JSON files. A site that is not served from a development machine never
            calls a local address: a build that still points at <code>127.0.0.1</code> shows
            the recorded session and sends nothing.
          </p>
          <p>
            Three states, detected in the browser and named in the strip under the navigation.{" "}
            <span className="font-semibold">Live</span>: the gateway answers and its newest row
            is less than 15 s old. <span className="font-semibold">Stale</span>: it answers, but
            nothing arrived recently; the last data is shown with its age.{" "}
            <span className="font-semibold">Recorded</span>: it cannot be reached, or none is
            configured; the site shows real answers of the gateway saved during a replay, with
            their date, and says so on every page.
          </p>
          <p>
            Every number on the site carries its source underneath: the table and the request
            it came from.
          </p>
        </div>
      </Section>
    </>
  );
}
