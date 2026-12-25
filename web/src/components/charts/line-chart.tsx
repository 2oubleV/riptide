"use client";

import { bisector, extent } from "d3-array";
import { scaleLinear, scaleUtc } from "d3-scale";
import { curveStepAfter, line as lineShape } from "d3-shape";
import { useMemo, useState, type KeyboardEvent, type PointerEvent } from "react";

import { fmtTime } from "@/lib/format";

import { useWidth } from "./use-size";

export interface LinePoint {
  /** Epoch milliseconds. */
  t: number;
  /** Null: no value at this time. The line breaks, nothing is interpolated. */
  v: number | null;
}

export interface LineSeries {
  id: string;
  label: string;
  /** A CSS colour, normally a token such as var(--s1). */
  color: string;
  /** Hold each value until the next one (a value that is only known when it changes). */
  step?: boolean;
  /** Short name written at the end of the line when the chart asks for direct labels. */
  endLabel?: string;
  points: LinePoint[];
}

const MARGIN = { top: 10, right: 12, bottom: 26 };
const SECOND = 1000;
const MINUTE = 60 * SECOND;
const HOUR = 60 * MINUTE;
/** Steps a time axis may use. */
const TIME_STEPS_MS = [
  ...[1, 2, 5, 10, 15, 30].map((n) => n * SECOND),
  ...[1, 2, 5, 10, 15, 30].map((n) => n * MINUTE),
  ...[1, 2, 3, 6, 12, 24].map((n) => n * HOUR),
];
const byTime = bisector<LinePoint, number>((point) => point.t);

function valueAt(series: LineSeries, t: number): number | null {
  const index = byTime.right(series.points, t) - 1;
  if (index < 0) return null;
  const point = series.points[index];
  if (series.step) return point.v;
  return point.t === t ? point.v : null;
}

/**
 * A time series chart: 2 px lines on one y axis, hairline horizontal grid, a crosshair that
 * snaps to the nearest time and a tooltip listing every series at that time. Reachable with
 * the keyboard: focus the chart, then use the left and right arrows.
 */
export function LineChart({
  series,
  format,
  unit,
  ariaLabel,
  height = 220,
  includeZero = false,
  domain,
  empty = "No data yet.",
  endLabels = false,
  tickFormat,
}: {
  series: LineSeries[];
  format: (value: number) => string;
  unit: string;
  ariaLabel: string;
  height?: number;
  includeZero?: boolean;
  domain?: [number, number];
  empty?: string;
  /** Axis labels, when they should differ from the values (one unit for the whole axis). */
  tickFormat?: (value: number, top: number) => string;
  /**
   * Name each line at its end, next to the legend. The room for the names is always kept;
   * the names are left out while two of them would collide.
   */
  endLabels?: boolean;
}) {
  const [ref, width] = useWidth<HTMLDivElement>();
  const [hover, setHover] = useState<number | null>(null);

  const times = useMemo(() => {
    const all = new Set<number>();
    for (const s of series) {
      for (const p of s.points) if (p.v !== null) all.add(p.t);
    }
    return [...all].sort((a, b) => a - b);
  }, [series]);

  const layout = useMemo(() => {
    if (width === 0 || times.length === 0) return null;
    const values = series.flatMap((s) =>
      s.points.map((p) => p.v).filter((v): v is number => v !== null),
    );
    let [low, high] = domain ?? (extent(values) as [number, number]);
    if (includeZero) {
      low = Math.min(low, 0);
      high = Math.max(high, 0);
    }
    if (low === high) {
      // A flat series: give the axis some height, upwards from zero when zero is the value.
      const pad = Math.abs(low) > 0 ? Math.abs(low) * 0.1 : 1;
      if (low !== 0 || !includeZero) low -= pad;
      high += pad;
    }
    const y = scaleLinear()
      .domain([low, high])
      .nice(4)
      .range([height - MARGIN.bottom, MARGIN.top]);
    let yTicks = y.ticks(4);
    const top = Math.max(...yTicks.map((tick) => Math.abs(tick)));
    const tickLabel = (tick: number) => (tickFormat ? tickFormat(tick, top) : format(tick));
    // Two ticks must never read the same: when the format is too coarse for the step, only
    // the two ends of the axis are labelled.
    if (new Set(yTicks.map(tickLabel)).size < yTicks.length) {
      yTicks = [yTicks[0], yTicks[yTicks.length - 1]];
    }
    const labelWidth = Math.max(...yTicks.map((tick) => tickLabel(tick).length)) * 7 + 10;
    const left = Math.max(labelWidth, 34);
    let [first, last] = [times[0], times[times.length - 1]];
    if (first === last) {
      first -= 30_000;
      last += 30_000;
    }
    const names = endLabels ? series.map((s) => s.endLabel ?? s.label) : [];
    const room = names.length > 0 ? Math.max(...names.map((name) => name.length)) * 6.6 + 12 : 0;
    const right = width - MARGIN.right - room;
    const x = scaleUtc().domain([first, last]).range([left, right]);
    // Time ticks on round times: the smallest step that keeps the labels apart, so a
    // narrow chart still shows several of them.
    const spanMs = last - first;
    const pxPerMs = (right - left) / spanMs;
    const stepMs =
      TIME_STEPS_MS.find((step) => step * pxPerMs >= (step < 60_000 ? 76 : 58)) ??
      TIME_STEPS_MS[TIME_STEPS_MS.length - 1];
    const half = stepMs < MINUTE ? 28 : 18; // half the width of a time label
    let xTicks: { t: number; x: number; anchor: "middle" | "end" }[] = [];
    for (let t = Math.ceil(first / stepMs) * stepMs; t <= last; t += stepMs) {
      xTicks.push({ t, x: x(t), anchor: "middle" });
    }
    // A label that the right edge would cut is left out, or, when the axis has too few
    // labels to lose one, aligned inwards.
    const fits = xTicks.filter((tick) => tick.x + half <= width);
    if (fits.length >= 2) xTicks = fits;
    else xTicks = xTicks.map((tick) => (tick.x + half > width ? { ...tick, anchor: "end" } : tick));
    // Direct labels: at the last value of each line, only if no two of them collide.
    let ends: { id: string; name: string; x: number; y: number }[] = [];
    if (endLabels) {
      for (const s of series) {
        const lastPoint = [...s.points].reverse().find((p) => p.v !== null);
        if (!lastPoint) continue;
        ends.push({
          id: s.id,
          name: s.endLabel ?? s.label,
          x: x(lastPoint.t) + 8,
          y: y(lastPoint.v as number),
        });
      }
      const sorted = [...ends].sort((a, b) => a.y - b.y);
      if (sorted.some((end, index) => index > 0 && end.y - sorted[index - 1].y < 15)) ends = [];
    }
    return {
      x,
      y,
      yTicks,
      xTicks,
      left,
      right,
      ends,
      tickLabel,
      withSeconds: stepMs < 60_000,
    };
  }, [width, times, series, domain, includeZero, height, format, endLabels, tickFormat]);

  const active = hover !== null && hover < times.length ? times[hover] : null;

  function onPointerMove(event: PointerEvent<HTMLDivElement>) {
    if (!layout) return;
    const bounds = event.currentTarget.getBoundingClientRect();
    const t = layout.x.invert(event.clientX - bounds.left).getTime();
    let index = Math.min(Math.max(byIndex(times, t), 0), times.length - 1);
    if (index > 0 && t - times[index - 1] < times[index] - t) index -= 1;
    setHover(index);
  }

  function onKeyDown(event: KeyboardEvent<HTMLDivElement>) {
    if (times.length === 0) return;
    const current = hover ?? times.length - 1;
    if (event.key === "ArrowLeft") setHover(Math.max(current - 1, 0));
    else if (event.key === "ArrowRight") setHover(Math.min(current + 1, times.length - 1));
    else if (event.key === "Home") setHover(0);
    else if (event.key === "End") setHover(times.length - 1);
    else if (event.key === "Escape") setHover(null);
    else return;
    event.preventDefault();
  }

  return (
    <div
      ref={ref}
      className="relative touch-pan-y select-none"
      style={{ height }}
      role="group"
      aria-roledescription="chart"
      aria-label={ariaLabel + " Use the left and right arrow keys to read the values."}
      tabIndex={0}
      onPointerMove={onPointerMove}
      onPointerLeave={() => setHover(null)}
      onFocus={() => setHover((value) => value ?? Math.max(times.length - 1, 0))}
      onBlur={() => setHover(null)}
      onKeyDown={onKeyDown}
    >
      {layout === null ? (
        <p className="absolute inset-0 flex items-center justify-center text-caption text-ink-2">
          {width === 0 ? "" : empty}
        </p>
      ) : (
        <>
          <svg width={width} height={height} aria-hidden="true" focusable="false">
            {layout.yTicks.map((tick) => (
              <g key={tick}>
                <line
                  x1={layout.left}
                  x2={layout.right}
                  y1={layout.y(tick)}
                  y2={layout.y(tick)}
                  stroke={tick === 0 && includeZero ? "var(--axis)" : "var(--hairline)"}
                  strokeWidth="1"
                />
                <text
                  x={layout.left - 8}
                  y={layout.y(tick)}
                  dy="0.32em"
                  textAnchor="end"
                  fontSize="12"
                  fill="var(--ink-2)"
                  style={{ fontVariantNumeric: "tabular-nums" }}
                >
                  {layout.tickLabel(tick)}
                </text>
              </g>
            ))}
            <line
              x1={layout.left}
              x2={layout.right}
              y1={height - MARGIN.bottom}
              y2={height - MARGIN.bottom}
              stroke="var(--axis)"
              strokeWidth="1"
            />
            {layout.xTicks.map((tick) => (
              <text
                key={tick.t}
                x={tick.x}
                y={height - 8}
                textAnchor={tick.anchor}
                fontSize="12"
                fill="var(--ink-2)"
                style={{ fontVariantNumeric: "tabular-nums" }}
              >
                {fmtTime(tick.t, { seconds: layout.withSeconds })}
              </text>
            ))}
            {series.map((s) => {
              const defined = s.points.filter((p) => p.v !== null);
              if (defined.length === 0) return null;
              if (defined.length === 1) {
                return (
                  <circle
                    key={s.id}
                    cx={layout.x(defined[0].t)}
                    cy={layout.y(defined[0].v as number)}
                    r="4"
                    fill={s.color}
                    stroke="var(--surface)"
                    strokeWidth="2"
                  />
                );
              }
              const path = lineShape<LinePoint>()
                .defined((p) => p.v !== null)
                .x((p) => layout.x(p.t))
                .y((p) => layout.y(p.v as number));
              if (s.step) path.curve(curveStepAfter);
              return (
                <path
                  key={s.id}
                  d={path(s.points) ?? undefined}
                  fill="none"
                  stroke={s.color}
                  strokeWidth="2"
                  strokeLinejoin="round"
                  strokeLinecap="round"
                />
              );
            })}
            {layout.ends.map((end) => (
              <text
                key={end.id}
                x={end.x}
                y={end.y}
                dy="0.32em"
                fontSize="12"
                fill="var(--ink)"
              >
                {end.name}
              </text>
            ))}
            {active !== null ? (
              <g>
                <line
                  x1={layout.x(active)}
                  x2={layout.x(active)}
                  y1={MARGIN.top}
                  y2={height - MARGIN.bottom}
                  stroke="var(--ink-2)"
                  strokeWidth="1"
                />
                {series.map((s) => {
                  const value = valueAt(s, active);
                  return value === null ? null : (
                    <circle
                      key={s.id}
                      cx={layout.x(active)}
                      cy={layout.y(value)}
                      r="4"
                      fill={s.color}
                      stroke="var(--surface)"
                      strokeWidth="2"
                    />
                  );
                })}
              </g>
            ) : null}
          </svg>
          {active !== null ? (
            <div
              className="pointer-events-none absolute top-1 z-10 rounded-control bg-surface px-2.5 py-2 text-caption shadow-[0_0_0_1px_var(--axis)]"
              style={
                layout.x(active) > width / 2
                  ? { right: width - layout.x(active) + 12 }
                  : { left: layout.x(active) + 12 }
              }
            >
              <p className="num mb-1 text-ink-2">{fmtTime(active)} UTC</p>
              {series.map((s) => {
                const value = valueAt(s, active);
                return (
                  <p key={s.id} className="flex items-center gap-2 whitespace-nowrap">
                    <svg width="12" height="8" viewBox="0 0 12 8" aria-hidden="true">
                      <path d="M1 4h10" stroke={s.color} strokeWidth="2" strokeLinecap="round" />
                    </svg>
                    <span className="num font-semibold text-ink">
                      {value === null ? "no value" : format(value) + " " + unit}
                    </span>
                    <span className="text-ink-2">{s.label}</span>
                  </p>
                );
              })}
            </div>
          ) : null}
        </>
      )}
    </div>
  );
}

function byIndex(times: number[], t: number): number {
  let low = 0;
  let high = times.length;
  while (low < high) {
    const mid = (low + high) >> 1;
    if (times[mid] < t) low = mid + 1;
    else high = mid;
  }
  return low;
}
