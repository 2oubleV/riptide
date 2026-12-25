/**
 * One store for the whole application, created once by the provider in the root layout.
 *
 * It decides at run time where data comes from and says so:
 * - live: the gateway answers and data is fresh;
 * - stale: the gateway answers but nothing arrived recently;
 * - recorded: the gateway cannot be reached, the bundled recorded session is shown.
 *
 * The gateway allows 240 requests per minute per client address and 4 concurrent streams,
 * shared by every tab on a machine. Hence: ONE EventSource for the whole application,
 * carrying every market, and slow polls (metrics every 5 s, nothing in a tight loop).
 */
import type * as z from "zod";

import { gatewayGet, recordedGet, streamUrl, type Failure, type Result } from "./api";
import { API_BASE, GATEWAY_DISABLED } from "./env";
import { gatewayUse, NO_GATEWAY_REASON } from "./gateway-target";
import {
  DEFAULT_MARKET,
  marketId,
  parseMarketId,
  recordedMarketFile,
  type MarketRef,
} from "./markets";
import {
  AnomaliesSchema,
  CandlesSchema,
  HealthSchema,
  MetricsHistorySchema,
  PipelineMetricsSchema,
  RecordedSessionSchema,
  SpreadSchema,
  StreamCandleSchema,
  StreamTradeSchema,
  SymbolsSchema,
  TradesSchema,
  type Anomalies,
  type Candle,
  type Interval,
  type Market,
  type PipelineMetrics,
  type RecordedSession,
  type SpreadPoint,
  type Trade,
} from "./schemas";
import { insertCandle, mergeCandles, mergeTrades } from "./series";

export type Mode = "connecting" | "live" | "stale" | "recorded";

/** Above this age of the newest stored trade the pipeline is shown as stale. */
export const STALE_AFTER_MS = 15_000;
const METRICS_POLL_MS = 5_000;
/** The first samples come faster, so the Pipeline charts have a line within half a minute. */
const WARMUP_POLL_MS = 2_500;
const WARMUP_SAMPLES = 12;
const SYMBOLS_REFRESH_MS = 60_000;
const RECORDED_PROBE_MS = 30_000;
const FAILURES_BEFORE_RECORDED = 3;
const STREAM_RETRY_MS = 10_000;

const CAP_1S = 900;
const CAP_1M = 300;
const CAP_TRADES = 60;
const CAP_SPREAD = 900;
const CAP_HISTORY = 240;

export interface Status {
  mode: Mode;
  /** Why the gateway is not the source, in words for the visitor. Null when it is. */
  reason: string | null;
  /** Age of the newest data in ms, measured at `ageAt` on the performance.now() clock. */
  ageMs: number | null;
  ageAt: number;
  /** Server time of the last metrics answer (live, stale) or of the recording. */
  asOf: number | null;
  session: RecordedSession | null;
  /** True when the gateway is unreachable and no recorded session is bundled. */
  nothingToShow: boolean;
  stream: "off" | "connecting" | "open" | "waiting";
}

export interface MarketData {
  /** Closed 1 s candles, oldest first. */
  s1: Candle[];
  /** Closed 1 min candles, oldest first. */
  m1: Candle[];
  /** Newest first. */
  trades: Trade[];
  loaded: boolean;
  error: string | null;
}

export interface SpreadData {
  points: SpreadPoint[];
  includesBasis: boolean;
  loaded: boolean;
  error: string | null;
}

export interface AnomalyData extends Anomalies {
  loaded: boolean;
  error: string | null;
}

export interface LastPrice {
  price: number;
  time: number;
}

export interface StreamCounts {
  candles: number;
  trades: number;
  since: number | null;
}

/** The market and interval shown on the live page. Kept here so it survives navigation. */
export interface Selection {
  market: string;
  interval: Interval;
}
export const DEFAULT_SELECTION: Selection = { market: marketId(DEFAULT_MARKET), interval: "1s" };

export const INITIAL_STATUS: Status = {
  mode: "connecting",
  reason: null,
  ageMs: null,
  ageAt: 0,
  asOf: null,
  session: null,
  nothingToShow: false,
  stream: "off",
};
export const EMPTY_MARKET: MarketData = {
  s1: [],
  m1: [],
  trades: [],
  loaded: false,
  error: null,
};
export const EMPTY_SPREAD: SpreadData = {
  points: [],
  includesBasis: true,
  loaded: false,
  error: null,
};
export const EMPTY_ANOMALIES: AnomalyData = {
  formula: "",
  anomalies: [],
  loaded: false,
  error: null,
};
export const EMPTY_SYMBOLS: Market[] = [];
export const EMPTY_HISTORY: PipelineMetrics[] = [];
export const EMPTY_PRICES: Record<string, LastPrice> = {};
export const EMPTY_COUNTS: StreamCounts = { candles: 0, trades: 0, since: null };

interface Buffers {
  s1: Candle[];
  m1: Candle[];
  trades: Trade[];
  loaded: boolean;
  error: string | null;
}

type Listener = () => void;

function describe(failure: Failure): string {
  return failure.message;
}

export class RiptideStore {
  private values = new Map<string, unknown>();
  private listeners = new Map<string, Set<Listener>>();

  private started = false;
  private usingGateway = false;
  /** True when this page must not call any gateway: recorded session only. */
  private gatewayOff = false;
  private epoch = 0;
  private failures = 0;
  private pollTimer: ReturnType<typeof setTimeout> | null = null;
  private streamTimer: ReturnType<typeof setTimeout> | null = null;
  private flushHandle: ReturnType<typeof setTimeout> | null = null;
  private source: EventSource | null = null;
  private streamOpens = 0;
  private pausedUntil = 0;
  private lastSymbolsAt = 0;
  private metricsAt = 0;
  private ticking = false;

  private buffers = new Map<string, Buffers>();
  private dirty = new Set<string>();
  private prices: Record<string, LastPrice> = {};
  private pricesDirty = false;
  private counts: StreamCounts = { ...EMPTY_COUNTS };
  private history: PipelineMetrics[] = [];
  private spreads = new Map<string, SpreadPoint[]>();
  private status: Status = INITIAL_STATUS;
  private selection: Selection = DEFAULT_SELECTION;

  // ------------------------------------------------------------------ topics

  get<T>(key: string, fallback: T): T {
    return this.values.has(key) ? (this.values.get(key) as T) : fallback;
  }

  subscribe(key: string, listener: Listener): () => void {
    let set = this.listeners.get(key);
    if (!set) {
      set = new Set();
      this.listeners.set(key, set);
    }
    set.add(listener);
    return () => {
      set.delete(listener);
    };
  }

  private publish(key: string, value: unknown): void {
    this.values.set(key, value);
    const set = this.listeners.get(key);
    if (set) for (const listener of [...set]) listener();
  }

  private setStatus(patch: Partial<Status>): void {
    this.status = { ...this.status, ...patch };
    this.publish("status", this.status);
  }

  // --------------------------------------------------------------- lifecycle

  start(): void {
    if (this.started) return;
    this.started = true;
    document.addEventListener("visibilitychange", this.onVisibility);
    this.readSelection();
    // Decided here, in the browser, from the host this page is served from: a deployed site
    // never calls a local address (see gateway-target.ts). No request, no stream, no probe.
    const gateway = gatewayUse(window.location.hostname, API_BASE, GATEWAY_DISABLED);
    this.gatewayOff = !gateway.use;
    if (!gateway.use) {
      void this.enterRecorded(NO_GATEWAY_REASON[gateway.why]);
      return;
    }
    // A restart (React runs effects twice in development) finds the stream closed by stop().
    if (this.usingGateway) this.openStream();
    void this.tick();
  }

  stop(): void {
    this.started = false;
    document.removeEventListener("visibilitychange", this.onVisibility);
    if (this.pollTimer) clearTimeout(this.pollTimer);
    if (this.streamTimer) clearTimeout(this.streamTimer);
    if (this.flushHandle) clearTimeout(this.flushHandle);
    this.pollTimer = this.streamTimer = this.flushHandle = null;
    this.closeStream();
  }

  private onVisibility = (): void => {
    if (!document.hidden && this.started && !this.gatewayOff) {
      if (this.pollTimer) clearTimeout(this.pollTimer);
      void this.tick();
    }
  };

  private schedule(delayMs: number): void {
    if (!this.started) return;
    if (this.pollTimer) clearTimeout(this.pollTimer);
    this.pollTimer = setTimeout(() => void this.tick(), delayMs);
  }

  /** One probe of the gateway. Decides the mode, then schedules the next probe. */
  private async tick(): Promise<void> {
    if (!this.started || this.ticking) return;
    if (document.hidden) {
      // A background tab asks nothing. The visibility handler restarts the loop.
      return;
    }
    if (performance.now() < this.pausedUntil) {
      this.schedule(Math.max(this.pausedUntil - performance.now(), 1000));
      return;
    }
    this.ticking = true;
    try {
      if (this.usingGateway || this.status.mode === "connecting") {
        await this.probeMetrics();
      } else {
        // Recorded: GET /health is not rate limited, so the retry costs the gateway nothing.
        const health = await gatewayGet("/health", HealthSchema, {}, 4000);
        if (this.started && health.ok && health.data.clickhouse) await this.probeMetrics();
      }
    } finally {
      this.ticking = false;
    }
    const poll = this.history.length < WARMUP_SAMPLES ? WARMUP_POLL_MS : METRICS_POLL_MS;
    this.schedule(this.usingGateway ? poll : RECORDED_PROBE_MS);
  }

  private async probeMetrics(): Promise<void> {
    const result = await gatewayGet("/pipeline/metrics", PipelineMetricsSchema, {}, 5000);
    if (!this.started) return;
    if (result.ok) {
      this.failures = 0;
      const entering = !this.usingGateway;
      if (entering) {
        this.usingGateway = true;
        this.reset();
        this.lastSymbolsAt = performance.now();
        this.setStatus({ reason: null, session: null, nothingToShow: false });
      }
      this.onMetrics(result.data);
      if (entering) {
        // The mode is known before the pages are told to load their data.
        this.publish("epoch", this.epoch);
        this.openStream();
        void this.refreshSymbols();
      }
      return;
    }
    if (result.kind === "http" && result.status === 429) {
      this.pausedUntil = performance.now() + (result.retryAfterS ?? 10) * 1000;
      return;
    }
    this.failures += 1;
    if (!this.usingGateway || this.failures >= FAILURES_BEFORE_RECORDED) {
      const reason =
        result.kind === "network" || result.kind === "timeout"
          ? "The gateway cannot be reached from this page."
          : "The gateway answered, but not with data: " + describe(result) + ".";
      if (this.status.mode !== "recorded") await this.enterRecorded(reason);
    }
  }

  private reset(): void {
    this.epoch += 1;
    this.buffers.clear();
    this.dirty.clear();
    this.spreads.clear();
    this.prices = {};
    this.history = [];
    this.counts = { ...EMPTY_COUNTS };
    for (const key of [...this.values.keys()]) {
      if (key.startsWith("market:")) this.publish(key, EMPTY_MARKET);
      else if (key.startsWith("spread:")) this.publish(key, EMPTY_SPREAD);
    }
    this.publish("anomalies", EMPTY_ANOMALIES);
    this.publish("symbols", EMPTY_SYMBOLS);
    this.publish("history", EMPTY_HISTORY);
    this.publish("prices", EMPTY_PRICES);
    this.publish("counts", EMPTY_COUNTS);
    this.publish("metrics", null);
  }

  private async enterRecorded(reason: string): Promise<void> {
    this.usingGateway = false;
    this.closeStream();
    this.reset();
    const epoch = this.epoch;
    const [session, metrics, history, symbols] = await Promise.all([
      recordedGet("session.json", RecordedSessionSchema),
      recordedGet("metrics.json", PipelineMetricsSchema),
      recordedGet("metrics-history.json", MetricsHistorySchema),
      recordedGet("symbols.json", SymbolsSchema),
    ]);
    if (epoch !== this.epoch || !this.started) return;
    if (!session.ok) {
      this.setStatus({
        mode: "recorded",
        reason,
        ageMs: null,
        ageAt: performance.now(),
        asOf: null,
        session: null,
        nothingToShow: true,
        stream: "off",
      });
      this.publish("epoch", this.epoch);
      return;
    }
    if (metrics.ok) this.publish("metrics", metrics.data);
    if (history.ok) {
      this.history = history.data;
      this.publish("history", this.history);
    }
    if (symbols.ok) {
      this.publish("symbols", symbols.data);
      for (const market of symbols.data) {
        this.prices[marketId(market)] = {
          price: market.last_price,
          time: market.last_candle_time,
        };
      }
      this.publish("prices", { ...this.prices });
    }
    this.setStatus({
      mode: "recorded",
      reason,
      ageMs: null,
      ageAt: performance.now(),
      asOf: session.data.data_to,
      session: session.data,
      nothingToShow: false,
      stream: "off",
    });
    this.publish("epoch", this.epoch);
  }

  private onMetrics(metrics: PipelineMetrics): void {
    this.publish("metrics", metrics);
    const last = this.history[this.history.length - 1];
    if (!last || last.generated_at !== metrics.generated_at) {
      this.history = [...this.history.slice(-(CAP_HISTORY - 1)), metrics];
      this.publish("history", this.history);
    }
    this.metricsAt = performance.now();
    this.updateAge(metrics);
    if (performance.now() - this.lastSymbolsAt > SYMBOLS_REFRESH_MS) void this.refreshSymbols();
  }

  /** Live or stale, and how old the newest data is, from one metrics answer. */
  private updateAge(metrics: PipelineMetrics): void {
    let ageMs = metrics.freshness_ms;
    if (ageMs === null) {
      // Nothing was inserted during the last 5 minutes: fall back to the end of the newest
      // closed minute, which GET /symbols gives for every market.
      const symbols = this.get<Market[]>("symbols", EMPTY_SYMBOLS);
      const newest = symbols.reduce((max, m) => Math.max(max, m.last_candle_time + 60_000), 0);
      ageMs = newest > 0 ? Math.max(metrics.generated_at - newest, 0) : null;
    }
    const mode: Mode =
      metrics.freshness_ms !== null && metrics.freshness_ms <= STALE_AFTER_MS ? "live" : "stale";
    this.setStatus({ mode, ageMs, ageAt: this.metricsAt, asOf: metrics.generated_at });
  }

  private async refreshSymbols(): Promise<void> {
    this.lastSymbolsAt = performance.now();
    const epoch = this.epoch;
    const result = await gatewayGet("/symbols", SymbolsSchema);
    if (epoch !== this.epoch || !result.ok) return;
    this.publish("symbols", result.data);
    const metrics = this.get<PipelineMetrics | null>("metrics", null);
    if (metrics && metrics.freshness_ms === null) this.updateAge(metrics);
    for (const market of result.data) {
      const id = marketId(market);
      const known = this.prices[id];
      if (!known || known.time < market.last_candle_time) {
        this.prices[id] = { price: market.last_price, time: market.last_candle_time };
        this.pricesDirty = true;
      }
    }
    this.scheduleFlush();
  }

  // --------------------------------------------------------------- selection

  /** A link such as /?market=coinbase:ETH-USD&interval=1m opens on that market. */
  private readSelection(): void {
    if (window.location.pathname !== "/") return;
    const params = new URLSearchParams(window.location.search);
    const market = params.get("market");
    const interval = params.get("interval");
    const next: Selection = {
      market: market && parseMarketId(market) ? market : this.selection.market,
      interval: interval === "1s" || interval === "1m" ? interval : this.selection.interval,
    };
    if (next.market !== this.selection.market || next.interval !== this.selection.interval) {
      this.selection = next;
      this.publish("selection", next);
    }
  }

  select(patch: Partial<Selection>): void {
    this.selection = { ...this.selection, ...patch };
    this.publish("selection", this.selection);
    this.writeSelection();
  }

  /** Keep the address shareable: the live page's choice is mirrored in the query string. */
  writeSelection(): void {
    if (window.location.pathname !== "/") return;
    const { market, interval } = this.selection;
    const isDefault =
      market === DEFAULT_SELECTION.market && interval === DEFAULT_SELECTION.interval;
    const query = isDefault ? "" : `?market=${encodeURIComponent(market)}&interval=${interval}`;
    if (window.location.search !== query) {
      window.history.replaceState(null, "", "/" + query + window.location.hash);
    }
  }

  // ------------------------------------------------------------------ stream

  private openStream(): void {
    if (this.source || !this.usingGateway || !this.started) return;
    this.setStatus({ stream: "connecting" });
    const source = new EventSource(streamUrl());
    this.source = source;
    source.onopen = () => {
      this.streamOpens += 1;
      this.setStatus({ stream: "open" });
      if (this.counts.since === null) this.counts = { ...this.counts, since: Date.now() };
      // Delivery is at most once and nothing is replayed after a reconnection: tell the
      // pages to fetch the candles again, as docs/API.md asks.
      if (this.streamOpens > 1) this.publish("epoch", ++this.epoch);
    };
    source.addEventListener("candle", (event) => this.onCandleEvent(event as MessageEvent<string>));
    source.addEventListener("trade", (event) => this.onTradeEvent(event as MessageEvent<string>));
    source.onerror = () => {
      if (source.readyState === EventSource.CLOSED) {
        // Refused (429, 503) or closed for good: the browser will not retry by itself.
        this.closeStream();
        this.setStatus({ stream: "waiting" });
        this.streamTimer = setTimeout(() => this.openStream(), STREAM_RETRY_MS);
      } else {
        this.setStatus({ stream: "connecting" });
      }
    };
  }

  private closeStream(): void {
    if (this.streamTimer) clearTimeout(this.streamTimer);
    this.streamTimer = null;
    if (this.source) {
      this.source.onopen = null;
      this.source.onerror = null;
      this.source.close();
      this.source = null;
    }
    if (this.status.stream !== "off") this.setStatus({ stream: "off" });
  }

  private parse<T>(event: MessageEvent<string>, schema: z.ZodType<T>): T | null {
    try {
      const parsed = schema.safeParse(JSON.parse(event.data));
      return parsed.success ? parsed.data : null;
    } catch {
      return null;
    }
  }

  private buffer(id: string): Buffers {
    let buffers = this.buffers.get(id);
    if (!buffers) {
      buffers = { s1: [], m1: [], trades: [], loaded: false, error: null };
      this.buffers.set(id, buffers);
    }
    return buffers;
  }

  private onCandleEvent(event: MessageEvent<string>): void {
    const row = this.parse(event, StreamCandleSchema);
    if (!row) return;
    const { interval, exchange, symbol, ...candle } = row;
    const id = marketId({ exchange, symbol });
    const buffers = this.buffer(id);
    if (interval === "1s") {
      insertCandle(buffers.s1, candle, CAP_1S);
      const known = this.prices[id];
      if (!known || known.time <= candle.time) {
        this.prices[id] = { price: candle.close, time: candle.time };
        this.pricesDirty = true;
      }
    } else {
      insertCandle(buffers.m1, candle, CAP_1M);
    }
    this.counts = { ...this.counts, candles: this.counts.candles + 1 };
    this.dirty.add(id);
    this.scheduleFlush();
  }

  private onTradeEvent(event: MessageEvent<string>): void {
    const row = this.parse(event, StreamTradeSchema);
    if (!row) return;
    const { exchange, symbol, ...trade } = row;
    const id = marketId({ exchange, symbol });
    const buffers = this.buffer(id);
    buffers.trades = mergeTrades(buffers.trades, [trade], CAP_TRADES);
    this.counts = { ...this.counts, trades: this.counts.trades + 1 };
    this.dirty.add(id);
    this.scheduleFlush();
  }

  /** The gateway sends a burst once per second: publish once per burst, not per event. */
  private scheduleFlush(): void {
    if (this.flushHandle) return;
    this.flushHandle = setTimeout(() => {
      this.flushHandle = null;
      for (const id of this.dirty) this.publishMarket(id);
      this.dirty.clear();
      if (this.pricesDirty) {
        this.pricesDirty = false;
        this.publish("prices", { ...this.prices });
      }
      this.publish("counts", this.counts);
    }, 60);
  }

  private publishMarket(id: string): void {
    const buffers = this.buffer(id);
    const snapshot: MarketData = {
      s1: buffers.s1.slice(),
      m1: buffers.m1.slice(),
      trades: buffers.trades,
      loaded: buffers.loaded,
      error: buffers.error,
    };
    this.publish("market:" + id, snapshot);
  }

  // ------------------------------------------------------------------- loads

  /** Candles (both intervals) and the newest trades of one market, from the current source. */
  async loadMarket(id: string): Promise<void> {
    const market = parseMarketId(id);
    if (!market || this.status.mode === "connecting" || this.status.nothingToShow) return;
    const epoch = this.epoch;
    const [m1, s1, trades] = await Promise.all([
      this.fetchCandles(market, "1m", CAP_1M),
      this.fetchCandles(market, "1s", 600),
      this.usingGateway
        ? gatewayGet("/trades/recent", TradesSchema, { ...market, limit: CAP_TRADES })
        : recordedGet(recordedMarketFile("trades", market), TradesSchema),
    ]);
    if (epoch !== this.epoch) return;
    const buffers = this.buffer(id);
    const failure = [m1, s1, trades].find((r): r is Failure => !r.ok);
    if (m1.ok) {
      buffers.m1 = mergeCandles(
        buffers.m1,
        m1.data.candles.filter((c) => c.closed),
        CAP_1M,
      );
    }
    if (s1.ok) buffers.s1 = mergeCandles(buffers.s1, s1.data.candles, CAP_1S);
    if (trades.ok) buffers.trades = mergeTrades(buffers.trades, trades.data.trades, CAP_TRADES);
    buffers.loaded = true;
    buffers.error = failure ? describe(failure) : null;
    this.noteRateLimit(failure);
    const newest = buffers.s1[buffers.s1.length - 1];
    if (newest) {
      const known = this.prices[id];
      if (!known || known.time <= newest.time) {
        this.prices[id] = { price: newest.close, time: newest.time };
        this.pricesDirty = true;
      }
    }
    this.dirty.add(id);
    this.scheduleFlush();
  }

  private fetchCandles(market: MarketRef, interval: "1s" | "1m", limit: number) {
    return this.usingGateway
      ? gatewayGet("/candles", CandlesSchema, { ...market, interval, limit })
      : recordedGet(recordedMarketFile("candles-" + interval, market), CandlesSchema);
  }

  /** The whole stored gap of one base asset, then only what is new on later calls. */
  async loadSpread(base: string): Promise<void> {
    if (this.status.mode === "connecting" || this.status.nothingToShow) return;
    const epoch = this.epoch;
    const known = this.spreads.get(base) ?? [];
    const last = known[known.length - 1];
    let result: Result<z.infer<typeof SpreadSchema>>;
    if (this.usingGateway) {
      result = await gatewayGet("/spread", SpreadSchema, {
        base,
        limit: CAP_SPREAD,
        from: last ? last.time + 1000 : undefined,
      });
    } else {
      if (last) return;
      result = await recordedGet(`spread-${base}.json`, SpreadSchema);
    }
    if (epoch !== this.epoch) return;
    const previous = this.get<SpreadData>("spread:" + base, EMPTY_SPREAD);
    if (!result.ok) {
      this.noteRateLimit(result);
      this.publish("spread:" + base, { ...previous, loaded: true, error: describe(result) });
      return;
    }
    const merged = [...known, ...result.data.points.filter((p) => !last || p.time > last.time)];
    const points = merged.slice(-CAP_SPREAD);
    this.spreads.set(base, points);
    if (previous.loaded && result.data.points.length === 0 && previous.error === null) return;
    this.publish("spread:" + base, {
      points,
      includesBasis:
        result.data.points.length > 0
          ? result.data.includes_stablecoin_basis
          : previous.includesBasis,
      loaded: true,
      error: null,
    } satisfies SpreadData);
  }

  async loadAnomalies(): Promise<void> {
    if (this.status.mode === "connecting" || this.status.nothingToShow) return;
    const epoch = this.epoch;
    const result = this.usingGateway
      ? await gatewayGet("/anomalies", AnomaliesSchema, { limit: 200 })
      : await recordedGet("anomalies.json", AnomaliesSchema);
    if (epoch !== this.epoch) return;
    const previous = this.get<AnomalyData>("anomalies", EMPTY_ANOMALIES);
    if (!result.ok) {
      this.noteRateLimit(result);
      this.publish("anomalies", { ...previous, loaded: true, error: describe(result) });
      return;
    }
    const same =
      previous.loaded &&
      previous.error === null &&
      previous.anomalies.length === result.data.anomalies.length &&
      previous.anomalies[0]?.detected_at === result.data.anomalies[0]?.detected_at;
    if (!same) this.publish("anomalies", { ...result.data, loaded: true, error: null });
  }

  private noteRateLimit(failure: Failure | undefined): void {
    if (failure && failure.kind === "http" && failure.status === 429) {
      this.pausedUntil = performance.now() + (failure.retryAfterS ?? 10) * 1000;
    }
  }

  /** True while polls should hold back (the gateway said 429, or the tab is hidden). */
  get holding(): boolean {
    return document.hidden || performance.now() < this.pausedUntil;
  }

  get live(): boolean {
    return this.usingGateway;
  }
}
