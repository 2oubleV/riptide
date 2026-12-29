"use client";

import { fmtInt, fmtPrice, fmtQty, fmtTime } from "@/lib/format";
import type { Trade } from "@/lib/schemas";

function SideMark({ side }: { side: "buy" | "sell" }) {
  return (
    <svg width="10" height="10" viewBox="0 0 10 10" aria-hidden="true" className="shrink-0">
      {side === "buy" ? (
        <rect x="1" y="1" width="8" height="8" rx="1.5" fill="none" stroke="var(--s1)" strokeWidth="2" />
      ) : (
        <rect x="0" y="0" width="10" height="10" rx="1.5" fill="var(--s8)" />
      )}
    </svg>
  );
}

/** The newest trades of the market, newest first. Rows that arrive by the stream flash once. */
export function Tape({
  trades,
  decimals,
  rows,
  empty,
}: {
  trades: Trade[];
  decimals: number;
  rows: number;
  /** Said in the first row while there is no trade: loading, failed, or none yet. */
  empty: string;
}) {
  const shown = trades.slice(0, rows);
  return (
    <div className="scroll-x">
      <table className="data-table" data-tape-rows={shown.length}>
        <thead>
          <tr>
            <th scope="col">Time (UTC)</th>
            <th scope="col" className="left">
              Taker
            </th>
            <th scope="col">Price</th>
            <th scope="col">Quantity</th>
            <th scope="col" title="inserted_at minus event_time: exchange timestamp to queryable row">
              Delay (ms)
            </th>
          </tr>
        </thead>
        <tbody>
          {shown.map((trade) => (
            <tr key={trade.trade_id} className={trade.ingest_time === undefined ? "arrive" : ""}>
              <td>{fmtTime(trade.event_time, { millis: true })}</td>
              <td className="left">
                <span className="inline-flex items-center gap-1.5">
                  <SideMark side={trade.side} />
                  {trade.side === "buy" ? "Bought" : "Sold"}
                </span>
              </td>
              <td>{fmtPrice(trade.price, decimals)}</td>
              <td>{fmtQty(trade.qty)}</td>
              <td>{fmtInt(trade.inserted_at - trade.event_time)}</td>
            </tr>
          ))}
          {shown.length === 0 ? (
            <tr>
              <td colSpan={5} className="wrap">
                {empty}
              </td>
            </tr>
          ) : null}
          {Array.from({ length: Math.max(rows - Math.max(shown.length, 1), 0) }, (_, index) => (
            <tr key={"empty-" + index} aria-hidden="true">
              <td colSpan={5}>&nbsp;</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
