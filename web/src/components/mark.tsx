/** The project mark: a wave, monochrome, drawn in the current text colour. */
export function Mark({ size = 20 }: { size?: number }) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 20 20"
      fill="none"
      stroke="currentColor"
      strokeWidth="2"
      strokeLinecap="round"
      strokeLinejoin="round"
      aria-hidden="true"
      focusable="false"
    >
      <path d="M2 8.5c2.2-3.6 4.6-3.6 6.8 0s4.6 3.6 6.8 0c.8-1.3 1.6-2.1 2.4-2.5" />
      <path d="M2 14.5c2.2-3.6 4.6-3.6 6.8 0 1.5 2.5 3.1 3.3 4.7 2.3" />
    </svg>
  );
}
