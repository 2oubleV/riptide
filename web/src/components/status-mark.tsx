import type { Mode } from "@/lib/store";

/** What a visitor sees: the mode of the store, or "none" when it has nothing at all to show. */
export type Shown = Mode | "none";

export const MODE_WORD: Record<Shown, string> = {
  connecting: "Connecting",
  live: "Live",
  stale: "Stale",
  recorded: "Recorded session",
  none: "No data",
};

/**
 * A state is always an icon and a word, never a colour alone: a disc for live, a triangle
 * for stale, a tape reel for recorded (not a severity, so it stays in ink), a dashed ring while
 * connecting or when there is no source.
 */
export function StatusMark({ mode, size = 12 }: { mode: Shown; size?: number }) {
  const common = {
    width: size,
    height: size,
    viewBox: "0 0 12 12",
    "aria-hidden": true,
    focusable: false,
    className: "shrink-0",
  } as const;
  if (mode === "live") {
    return (
      <svg {...common}>
        <circle cx="6" cy="6" r="5" fill="var(--good)" />
      </svg>
    );
  }
  if (mode === "stale") {
    return (
      <svg {...common}>
        <path d="M6 1 11.5 11h-11z" fill="var(--warning)" />
        <path d="M6 4.6v3.1M6 9.2v.2" stroke="#0b0b0b" strokeWidth="1.3" strokeLinecap="round" />
      </svg>
    );
  }
  if (mode === "recorded") {
    return (
      <svg {...common}>
        <circle cx="6" cy="6" r="4.75" fill="none" stroke="var(--ink)" strokeWidth="1.5" />
        <circle cx="6" cy="6" r="1.6" fill="var(--ink)" />
      </svg>
    );
  }
  return (
    <svg {...common}>
      <circle
        cx="6"
        cy="6"
        r="4.75"
        fill="none"
        stroke="var(--ink-2)"
        strokeWidth="1.5"
        strokeDasharray="3 2.4"
      />
    </svg>
  );
}
