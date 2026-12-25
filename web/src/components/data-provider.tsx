"use client";

import {
  createContext,
  startTransition,
  useCallback,
  useContext,
  useEffect,
  useState,
  useSyncExternalStore,
  type ReactNode,
} from "react";

import {
  DEFAULT_SELECTION,
  EMPTY_ANOMALIES,
  EMPTY_COUNTS,
  EMPTY_HISTORY,
  EMPTY_MARKET,
  EMPTY_PRICES,
  EMPTY_SPREAD,
  EMPTY_SYMBOLS,
  INITIAL_STATUS,
  RiptideStore,
  type AnomalyData,
  type LastPrice,
  type MarketData,
  type Selection,
  type SpreadData,
  type Status,
  type StreamCounts,
} from "@/lib/store";
import type { Market, PipelineMetrics } from "@/lib/schemas";

const StoreContext = createContext<RiptideStore | null>(null);

/**
 * Mounted once in the root layout, so the whole application shares one store, one metrics
 * poll and one EventSource, whatever the page.
 */
export function DataProvider({ children }: { children: ReactNode }) {
  const [store] = useState(() => new RiptideStore());
  useEffect(() => {
    store.start();
    return () => store.stop();
  }, [store]);
  return <StoreContext.Provider value={store}>{children}</StoreContext.Provider>;
}

export function useStore(): RiptideStore {
  const store = useContext(StoreContext);
  if (!store) throw new Error("useStore must be used inside DataProvider");
  return store;
}

/** Subscribe to one topic of the store. `fallback` must be a stable reference. */
export function useTopic<T>(key: string, fallback: T): T {
  const store = useStore();
  const subscribe = useCallback(
    (listener: () => void) => store.subscribe(key, listener),
    [store, key],
  );
  const snapshot = useCallback(() => store.get(key, fallback), [store, key, fallback]);
  const serverSnapshot = useCallback(() => fallback, [fallback]);
  return useSyncExternalStore(subscribe, snapshot, serverSnapshot);
}

export const useStatus = (): Status => useTopic("status", INITIAL_STATUS);
export const useMetrics = (): PipelineMetrics | null =>
  useTopic<PipelineMetrics | null>("metrics", null);
export const useHistory = (): PipelineMetrics[] => useTopic("history", EMPTY_HISTORY);
export const useSymbols = (): Market[] => useTopic("symbols", EMPTY_SYMBOLS);
export const usePrices = (): Record<string, LastPrice> => useTopic("prices", EMPTY_PRICES);
export const useStreamCounts = (): StreamCounts => useTopic("counts", EMPTY_COUNTS);
export const useSelection = (): Selection => useTopic("selection", DEFAULT_SELECTION);
const useEpoch = (): number => useTopic("epoch", 0);

/** Candles and tape of one market. Loads them from the current source, again when it changes. */
export function useMarket(id: string): MarketData {
  const store = useStore();
  const epoch = useEpoch();
  useEffect(() => {
    if (epoch > 0) void store.loadMarket(id);
  }, [store, id, epoch]);
  return useTopic("market:" + id, EMPTY_MARKET);
}

/** The gap of one base asset, refreshed every `pollMs` while the gateway is the source. */
export function useSpread(base: string, pollMs: number, offsetMs = 0): SpreadData {
  const store = useStore();
  const epoch = useEpoch();
  useEffect(() => {
    if (epoch === 0) return;
    let interval: ReturnType<typeof setInterval> | null = null;
    const first = setTimeout(() => {
      void store.loadSpread(base);
      interval = setInterval(() => {
        if (store.live && !store.holding) void store.loadSpread(base);
      }, pollMs);
    }, offsetMs);
    return () => {
      clearTimeout(first);
      if (interval) clearInterval(interval);
    };
  }, [store, base, epoch, pollMs, offsetMs]);
  return useTopic("spread:" + base, EMPTY_SPREAD);
}

export function useAnomalies(pollMs: number): AnomalyData {
  const store = useStore();
  const epoch = useEpoch();
  useEffect(() => {
    if (epoch === 0) return;
    void store.loadAnomalies();
    const interval = setInterval(() => {
      if (store.live && !store.holding) void store.loadAnomalies();
    }, pollMs);
    return () => clearInterval(interval);
  }, [store, epoch, pollMs]);
  return useTopic("anomalies", EMPTY_ANOMALIES);
}

/**
 * Age of the newest data, ticking once per second. Null until the browser has measured it:
 * the server render and the first paint never contain a clock reading.
 */
export function useDataAge(): number | null {
  const status = useStatus();
  const [now, setNow] = useState<number | null>(null);
  useEffect(() => {
    const read = () => startTransition(() => setNow(performance.now()));
    read();
    const interval = setInterval(read, 1000);
    return () => clearInterval(interval);
  }, []);
  if (status.ageMs === null) return null;
  if (now === null) return status.ageMs;
  return status.ageMs + Math.max(now - status.ageAt, 0);
}
