"use client";

import { useId, useState, type ReactNode } from "react";

/**
 * The surface every chart sits on: a title that says what it shows, an optional line on how
 * to read it, the legend, a "Table" toggle that swaps the drawing for the same data as an
 * accessible table, and the source line that names where the numbers come from.
 */
export function ChartFrame({
  title,
  subtitle,
  legend,
  controls,
  source,
  table,
  children,
  id,
}: {
  title: string;
  subtitle?: ReactNode;
  legend?: ReactNode;
  controls?: ReactNode;
  source: ReactNode;
  table: ReactNode;
  children: ReactNode;
  id?: string;
}) {
  const [showTable, setShowTable] = useState(false);
  const headingId = useId();
  return (
    <figure className="panel min-w-0" aria-labelledby={headingId} id={id}>
      <div className="flex flex-wrap items-start justify-between gap-x-4 gap-y-2 px-4 pt-4">
        <div className="min-w-0 flex-1 basis-64">
          <h3 id={headingId} className="text-body font-semibold">
            {title}
          </h3>
          {subtitle ? <p className="prose-line mt-1 text-caption text-ink-2">{subtitle}</p> : null}
        </div>
        <div className="flex shrink-0 items-center gap-2">
          {controls}
          <button
            type="button"
            className="control"
            aria-pressed={showTable}
            onClick={() => setShowTable((value) => !value)}
          >
            Table
          </button>
        </div>
      </div>
      {legend ? <div className="px-4 pt-3">{legend}</div> : null}
      <div className="px-4 pb-3 pt-3">
        <div hidden={showTable}>{children}</div>
        {showTable ? table : null}
      </div>
      <figcaption className="border-t border-hairline px-4 py-2.5">
        <p className="source-line">{source}</p>
      </figcaption>
    </figure>
  );
}

export interface LegendItem {
  label: string;
  /** A CSS colour, normally a token such as var(--s1). */
  color: string;
  /** How the mark looks in the chart, so the key mirrors it. */
  mark: "line" | "step" | "bar" | "hollow" | "faded" | "dot";
}

export function Legend({ items }: { items: LegendItem[] }) {
  return (
    <ul className="flex flex-wrap gap-x-5 gap-y-1 text-caption text-ink" data-legend="">
      {items.map((item) => (
        <li key={item.label} className="flex items-center gap-2">
          <LegendKey item={item} />
          {item.label}
        </li>
      ))}
    </ul>
  );
}

function LegendKey({ item }: { item: LegendItem }) {
  const common = { "aria-hidden": true, focusable: false, className: "shrink-0" } as const;
  if (item.mark === "line" || item.mark === "step") {
    return (
      <svg width="18" height="10" viewBox="0 0 18 10" {...common}>
        <path
          d={item.mark === "line" ? "M1 5h16" : "M1 7h8V3h8"}
          stroke={item.color}
          strokeWidth="2"
          strokeLinecap="round"
          strokeLinejoin="round"
          fill="none"
        />
      </svg>
    );
  }
  if (item.mark === "dot") {
    return (
      <svg width="10" height="10" viewBox="0 0 10 10" {...common}>
        <circle cx="5" cy="5" r="4" fill={item.color} />
      </svg>
    );
  }
  return (
    <svg width="10" height="12" viewBox="0 0 10 12" {...common}>
      <rect
        x="1"
        y="1"
        width="8"
        height="10"
        rx="1.5"
        fill={item.mark === "hollow" ? "var(--surface)" : item.color}
        fillOpacity={item.mark === "faded" ? 0.4 : 1}
        stroke={item.color}
        strokeOpacity={item.mark === "faded" ? 0.4 : 1}
        strokeWidth="1.5"
      />
    </svg>
  );
}

/** Scrollable table view of a chart: same data, same order as the drawing. */
export function TableView({ children, label }: { children: ReactNode; label: string }) {
  return (
    <div
      className="scroll-x max-h-[420px] overflow-y-auto rounded-control border border-hairline"
      role="region"
      aria-label={label}
      tabIndex={0}
    >
      {children}
    </div>
  );
}
