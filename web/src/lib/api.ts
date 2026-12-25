/**
 * The only place that talks to the gateway or to the recorded session. Every answer goes
 * through its zod schema; nothing here throws.
 */
import type * as z from "zod";

import { API_BASE } from "./env";

export type Failure = {
  ok: false;
  /** network: no answer at all. http: an answer that is not 200. shape: 200 with a body the contract does not describe. */
  kind: "network" | "timeout" | "http" | "shape";
  status?: number;
  retryAfterS?: number;
  message: string;
};
export type Result<T> = { ok: true; data: T } | Failure;

async function request<T>(url: string, schema: z.ZodType<T>, timeoutMs: number): Promise<Result<T>> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  let response: Response;
  try {
    response = await fetch(url, {
      signal: controller.signal,
      headers: { Accept: "application/json" },
      cache: "no-store",
    });
  } catch {
    clearTimeout(timer);
    return controller.signal.aborted
      ? { ok: false, kind: "timeout", message: `no answer within ${timeoutMs / 1000} s` }
      : { ok: false, kind: "network", message: "the request did not reach the server" };
  }
  clearTimeout(timer);
  if (!response.ok) {
    const retry = Number(response.headers.get("Retry-After"));
    return {
      ok: false,
      kind: "http",
      status: response.status,
      retryAfterS: Number.isFinite(retry) && retry > 0 ? retry : undefined,
      message:
        response.status === 429
          ? "the gateway rate limit was reached"
          : response.status === 503
            ? "the gateway answered that its storage is unavailable"
            : `the server answered ${response.status}`,
    };
  }
  let body: unknown;
  try {
    body = await response.json();
  } catch {
    return { ok: false, kind: "shape", message: "the answer is not JSON" };
  }
  const parsed = schema.safeParse(body);
  if (!parsed.success) {
    const issue = parsed.error.issues[0];
    const where = issue ? issue.path.join(".") || "root" : "root";
    return {
      ok: false,
      kind: "shape",
      message: `the answer does not match the documented shape (at ${where})`,
    };
  }
  return { ok: true, data: parsed.data };
}

type Params = Record<string, string | number | undefined>;

function query(params: Params): string {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined) search.set(key, String(value));
  }
  const text = search.toString();
  return text ? "?" + text : "";
}

/** GET on the gateway. `path` starts with a slash. */
export function gatewayGet<T>(
  path: string,
  schema: z.ZodType<T>,
  params: Params = {},
  timeoutMs = 8000,
): Promise<Result<T>> {
  return request(API_BASE + path + query(params), schema, timeoutMs);
}

/** A file of the bundled recorded session (web/public/recorded). */
export function recordedGet<T>(file: string, schema: z.ZodType<T>): Promise<Result<T>> {
  return request("/recorded/" + file, schema, 8000);
}

export function streamUrl(): string {
  return API_BASE + "/stream";
}
