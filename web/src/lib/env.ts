/**
 * Public configuration, inlined at build time. Every variable is documented in
 * web/.env.example. A link whose variable is unset is simply not rendered.
 */

const DEFAULT_API_BASE = "http://127.0.0.1:9280";

function clean(value: string | undefined): string | null {
  const trimmed = (value ?? "").trim();
  return trimmed === "" ? null : trimmed.replace(/\/+$/, "");
}

const rawApiBase = clean(process.env.NEXT_PUBLIC_API_BASE_URL);

/** `none` ships a site that never calls a gateway and always shows the recorded session. */
export const GATEWAY_DISABLED = rawApiBase !== null && rawApiBase.toLowerCase() === "none";

/** Base URL of the Riptide gateway (REST and the SSE stream). */
export const API_BASE = GATEWAY_DISABLED ? "" : (rawApiBase ?? DEFAULT_API_BASE);

/** Said until the source of the data is known: a site built without a gateway looks for none. */
export const WAITING = GATEWAY_DISABLED ? "Loading the recorded session" : "Looking for the gateway";

export const LINKS = {
  portfolio: clean(process.env.NEXT_PUBLIC_PORTFOLIO_URL),
  repository: clean(process.env.NEXT_PUBLIC_REPO_URL),
  strata: clean(process.env.NEXT_PUBLIC_STRATA_URL),
  pierre: clean(process.env.NEXT_PUBLIC_PIERRE_URL),
} as const;
