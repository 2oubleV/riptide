import type { ReactNode } from "react";

/**
 * The pipeline as a diagram, drawn with the tokens of the design system. Two drawings of the
 * same graph: a wide one with Redpanda as the hub, and a tall one for narrow screens.
 * Everything in it is stated in docs/DECISIONS.md or infra/docker-compose.yml.
 */

const DESCRIPTION =
  "Diagram of the pipeline. Binance and Coinbase public WebSocket feeds are read by a Python collector, which writes Avro records to the Redpanda topics trades.raw.v1 (two partitions, one per exchange) and collector.status.v1. A replayer can write a recorded capture to the same topic instead. One Flink SQL job reads trades.raw.v1 in event time and writes candles.1s.v1, candles.1m.v1, spread.1s.v1, anomalies.v1 and trades.late.v1 back to Redpanda. ClickHouse consumes all seven topics into ReplacingMergeTree tables. A read only FastAPI gateway serves them over REST and server sent events to this dashboard, and also reads the job metrics from Flink.";

const LINE = "var(--ink-2)";

function Box({
  x,
  y,
  w,
  h,
  title,
  lines,
  mono,
  dashed,
  id,
  dot,
}: {
  x: number;
  y: number;
  w: number;
  h: number;
  title: string;
  lines: string[];
  /** Lines set in the mono face (names of tables). */
  mono?: string[];
  dashed?: boolean;
  id?: string;
  /** A series colour: ties the two exchanges to their partition. */
  dot?: string;
}) {
  const all = [...lines.map((text) => ({ text, mono: false })), ...(mono ?? []).map((text) => ({ text, mono: true }))];
  return (
    <g id={id}>
      <rect
        x={x + 0.5}
        y={y + 0.5}
        width={w - 1}
        height={h - 1}
        rx="6"
        fill="var(--page)"
        stroke="var(--axis)"
        strokeDasharray={dashed ? "5 4" : undefined}
      />
      {dot ? <circle cx={x + 19} cy={y + 22} r="4.5" fill={dot} /> : null}
      <text x={x + (dot ? 30 : 14)} y={y + 27} fontSize="15" fontWeight="600" fill="var(--ink)">
        {title}
      </text>
      {all.map((line, index) => (
        <text
          key={line.text}
          x={x + 14}
          y={y + 47 + index * 19}
          fontSize="13"
          fill={line.mono ? "var(--ink)" : "var(--ink-2)"}
          className={line.mono ? "font-mono" : undefined}
        >
          {line.text}
        </text>
      ))}
    </g>
  );
}

function Topic({
  x,
  y,
  w,
  name,
  note,
  partitions,
}: {
  x: number;
  y: number;
  w: number;
  name: string;
  note?: string;
  partitions?: boolean;
}) {
  const h = note ? 48 : 28;
  return (
    <g>
      <rect x={x + 0.5} y={y + 0.5} width={w - 1} height={h - 1} rx="4" fill="var(--page)" stroke="var(--hairline)" />
      <text x={x + 10} y={y + 19} fontSize="13" fill="var(--ink)" className="font-mono">
        {name}
      </text>
      {note ? (
        <text x={x + (partitions ? 40 : 10)} y={y + 38} fontSize="13" fill="var(--ink-2)">
          {note}
        </text>
      ) : null}
      {partitions ? (
        <>
          <rect x={x + 10} y={y + 28} width="11" height="11" rx="2" fill="var(--s1)" />
          <rect x={x + 23} y={y + 28} width="11" height="11" rx="2" fill="var(--s2)" />
        </>
      ) : null}
    </g>
  );
}

function Flow({ d, dashed, marker }: { d: string; dashed?: boolean; marker: string }) {
  return (
    <path
      d={d}
      fill="none"
      stroke={LINE}
      strokeWidth="1.25"
      strokeDasharray={dashed ? "5 4" : undefined}
      markerEnd={`url(#${marker})`}
    />
  );
}

function Marker({ id }: { id: string }) {
  return (
    <defs>
      <marker id={id} viewBox="0 0 8 8" refX="7" refY="4" markerWidth="8" markerHeight="8" orient="auto-start-reverse">
        <path d="M0 0.5 L7.5 4 L0 7.5 z" fill={LINE} />
      </marker>
    </defs>
  );
}

function Note({ x, y, children, anchor }: { x: number; y: number; children: ReactNode; anchor?: "end" | "middle" }) {
  return (
    <text x={x} y={y} fontSize="13" fill="var(--ink-2)" textAnchor={anchor}>
      {children}
    </text>
  );
}

function Wide() {
  const m = "flow-wide";
  return (
    <svg viewBox="0 0 1152 452" role="img" aria-label={DESCRIPTION} className="hidden w-full lg:block">
      <Marker id={m} />

      {/* Exchanges */}
      <Box x={0} y={76} w={132} h={76} title="Binance" lines={["public trades", "6 markets, USDT"]} dot="var(--s1)" />
      <Box x={0} y={164} w={132} h={76} title="Coinbase" lines={["public trades", "5 markets, USD"]} dot="var(--s2)" />

      {/* Collector and replayer */}
      <Box x={168} y={76} w={150} h={164} title="Collector" lines={["Python, WebSocket", "one Trade model", "gaps counted", "reconnects alone", "Avro producer"]} />
      <Box x={168} y={300} w={150} h={76} title="Replayer" lines={["recorded capture", "same normalisers"]} dashed />

      {/* Redpanda, the hub */}
      <rect x="354.5" y="24.5" width="203" height="403" rx="8" fill="none" stroke="var(--axis)" />
      <text x="368" y="51" fontSize="15" fontWeight="600" fill="var(--ink)">
        Redpanda
      </text>
      <Note x={368} y={70}>topics, Avro schema registry</Note>
      <Topic x={366} y={86} w={180} name="collector.status.v1" />
      <Topic x={366} y={126} w={180} name="trades.raw.v1" note="one per exchange" partitions />
      <Note x={368} y={212}>written by Flink</Note>
      <Topic x={366} y={222} w={180} name="candles.1s.v1" />
      <Topic x={366} y={256} w={180} name="candles.1m.v1" />
      <Topic x={366} y={290} w={180} name="spread.1s.v1" />
      <Topic x={366} y={324} w={180} name="anomalies.v1" />
      <Topic x={366} y={358} w={180} name="trades.late.v1" />

      {/* Flink and ClickHouse */}
      <Box x={594} y={24} w={232} h={150} title="Flink SQL, one job" lines={["event time, 2 s watermark", "candles over 1 s and 1 min", "gap: join of the 1 s candles", "anomalies: z score over 5 min", "late trades routed, not dropped"]} />
      <Box x={594} y={246} w={232} h={182} title="ClickHouse" lines={["Kafka engine on all 7 topics", "ReplacingMergeTree + FINAL"]} mono={["trades, trades_late,", "candles_1s, candles_1m,", "spread_1s, anomalies,", "collector_status"]} />

      {/* Gateway and dashboard */}
      <Box x={862} y={276} w={140} h={122} title="Gateway" lines={["FastAPI", "REST and SSE", "read only account", "rate limited"]} />
      <Box x={1038} y={276} w={114} h={122} title="Dashboard" lines={["Next.js", "static pages", "one stream"]} />

      {/* Flows */}
      <Flow marker={m} d="M132 114 H167" />
      <Flow marker={m} d="M132 202 H167" />
      <Flow marker={m} d="M318 100 H365" />
      <Flow marker={m} d="M318 144 H365" />
      <Flow marker={m} d="M318 338 H342 V162 H365" dashed />
      <Flow marker={m} d="M546 140 H593" />
      <path d="M594 160 H576 V372" fill="none" stroke={LINE} strokeWidth="1.25" />
      {[236, 270, 304, 338, 372].map((y) => (
        <Flow key={y} marker={m} d={`M576 ${y} H547`} />
      ))}
      <Flow marker={m} d="M558 404 H593" />
      <Flow marker={m} d="M826 338 H861" />
      <Flow marker={m} d="M1002 338 H1037" />
      <Flow marker={m} d="M826 100 H932 V275" dashed />
      <Note x={944} y={96}>job metrics: watermarks,</Note>
      <Note x={944} y={115}>checkpoints (Flink REST)</Note>
      <Note x={1152} y={420} anchor="end">dashed: a replay, or metrics</Note>
    </svg>
  );
}

function Tall() {
  const m = "flow-tall";
  const gap = 28;
  // Each stage starts where the previous one ended, plus the room of one arrow.
  const collector = 76 + gap;
  const replayer = collector + 104 + 20;
  const raw = replayer + 76 + gap;
  const flink = raw + 152 + gap;
  const derived = flink + 150 + gap;
  const clickhouse = derived + 142 + gap;
  const gateway = clickhouse + 144 + gap;
  const dashboard = gateway + 88 + gap;
  const height = dashboard + 50;
  const down = (from: number) => `M171 ${from} V${from + gap - 1}`;
  return (
    <svg
      viewBox={`0 0 342 ${height}`}
      role="img"
      aria-label={DESCRIPTION}
      className="mx-auto w-full max-w-[420px] lg:hidden"
    >
      <Marker id={m} />
      <Box x={0} y={0} w={165} h={76} title="Binance" lines={["public trades", "6 markets, USDT"]} dot="var(--s1)" />
      <Box x={177} y={0} w={165} h={76} title="Coinbase" lines={["public trades", "5 markets, USD"]} dot="var(--s2)" />
      <Flow marker={m} d={`M82 76 V${collector - 1}`} />
      <Flow marker={m} d={`M260 76 V${collector - 1}`} />
      <Box
        x={0}
        y={collector}
        w={342}
        h={104}
        title="Collector"
        lines={["Python, one WebSocket per exchange", "one Trade model, Avro producer", "gaps counted, reconnects alone"]}
      />
      <Flow marker={m} d={`M82 ${collector + 104} V${raw - 1}`} />
      <Box x={164} y={replayer} w={178} h={76} title="Replayer" lines={["recorded capture", "same normalisers"]} dashed />
      <Flow marker={m} d={`M252 ${replayer + 76} V${raw - 1}`} dashed />

      <rect x="0.5" y={raw + 0.5} width="341" height="151" rx="8" fill="none" stroke="var(--axis)" />
      <text x="14" y={raw + 27} fontSize="15" fontWeight="600" fill="var(--ink)">
        Redpanda
      </text>
      <Note x={14} y={raw + 46}>topics, Avro schema registry</Note>
      <Topic x={12} y={raw + 58} w={318} name="trades.raw.v1" note="one partition per exchange" partitions />
      <Topic x={12} y={raw + 112} w={318} name="collector.status.v1" />
      <Flow marker={m} d={down(raw + 152)} />

      <Box
        x={0}
        y={flink}
        w={342}
        h={150}
        title="Flink SQL, one job"
        lines={[
          "event time, 2 s watermark",
          "candles over 1 s and 1 min",
          "gap: join of the 1 s candles",
          "anomalies: z score over 5 min",
          "late trades routed, not dropped",
        ]}
      />
      <Flow marker={m} d={down(flink + 150)} />

      <rect x="0.5" y={derived + 0.5} width="341" height="141" rx="8" fill="none" stroke="var(--axis)" />
      <text x="14" y={derived + 27} fontSize="15" fontWeight="600" fill="var(--ink)">
        Redpanda, same broker
      </text>
      <Topic x={12} y={derived + 40} w={153} name="candles.1s.v1" />
      <Topic x={177} y={derived + 40} w={153} name="candles.1m.v1" />
      <Topic x={12} y={derived + 72} w={153} name="spread.1s.v1" />
      <Topic x={177} y={derived + 72} w={153} name="anomalies.v1" />
      <Topic x={12} y={derived + 104} w={153} name="trades.late.v1" />
      <Flow marker={m} d={down(derived + 142)} />

      <Box
        x={0}
        y={clickhouse}
        w={342}
        h={144}
        title="ClickHouse"
        lines={["Kafka engine on all 7 topics", "ReplacingMergeTree + FINAL"]}
        mono={["trades, trades_late, candles_1s,", "candles_1m, spread_1s, anomalies,", "collector_status"]}
      />
      <Flow marker={m} d={down(clickhouse + 144)} />
      <Box
        x={0}
        y={gateway}
        w={342}
        h={88}
        title="Gateway"
        lines={["FastAPI, REST and SSE, read only", "also reads the job metrics from Flink"]}
      />
      <Flow marker={m} d={down(gateway + 88)} />
      <Box x={0} y={dashboard} w={342} h={50} title="Dashboard: static pages, one stream" lines={[]} />
    </svg>
  );
}

export function PipelineDiagram() {
  return (
    <>
      <Wide />
      <Tall />
    </>
  );
}
