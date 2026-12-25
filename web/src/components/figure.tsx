import type { ReactNode } from "react";

/**
 * A headline number: a label, the figure with its unit, and the source line that says where
 * it comes from. Not a card.
 */
export function Figure({
  label,
  value,
  unit,
  source,
  size = "small",
  name,
  note,
}: {
  label: string;
  value: string;
  unit?: string;
  source: ReactNode;
  size?: "headline" | "small";
  /** Stable name for the automated check that compares figures with the gateway. */
  name?: string;
  note?: ReactNode;
}) {
  return (
    <div className="min-w-0" data-tile="">
      <p className="text-caption text-ink-2">{label}</p>
      <p
        className={
          "mt-1 whitespace-nowrap font-semibold tracking-[-0.01em] text-ink " +
          (size === "headline" ? "text-[40px] leading-[1.15] sm:text-figure" : "text-section")
        }
      >
        <span data-figure={name}>{value}</span>
        {unit ? (
          <span
            className={
              "ml-1.5 font-normal text-ink-2 " + (size === "headline" ? "text-lead" : "text-body")
            }
          >
            {unit}
          </span>
        ) : null}
      </p>
      {note ? <p className="mt-1 text-caption text-ink">{note}</p> : null}
      <p className="source-line mt-1">{source}</p>
    </div>
  );
}
