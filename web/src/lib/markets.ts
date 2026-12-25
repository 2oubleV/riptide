/**
 * The markets the collector follows (docs/API.md, GET /symbols). The gateway only lists a
 * market once it has a closed 1 min candle, so the selector starts from this list and fills
 * in prices as the gateway reports them.
 */

export interface MarketRef {
  exchange: string;
  symbol: string;
}

export const EXCHANGES: { id: string; name: string; quote: string }[] = [
  { id: "binance", name: "Binance", quote: "USDT" },
  { id: "coinbase", name: "Coinbase", quote: "USD" },
];

export const KNOWN_MARKETS: MarketRef[] = [
  { exchange: "binance", symbol: "BTC-USDT" },
  { exchange: "binance", symbol: "ETH-USDT" },
  { exchange: "binance", symbol: "SOL-USDT" },
  { exchange: "binance", symbol: "XRP-USDT" },
  { exchange: "binance", symbol: "BNB-USDT" },
  { exchange: "binance", symbol: "DOGE-USDT" },
  { exchange: "coinbase", symbol: "BTC-USD" },
  { exchange: "coinbase", symbol: "ETH-USD" },
  { exchange: "coinbase", symbol: "SOL-USD" },
  { exchange: "coinbase", symbol: "XRP-USD" },
  { exchange: "coinbase", symbol: "USDT-USD" },
];

/** Assets quoted on both exchanges: the only ones with a cross exchange gap. */
export const SHARED_BASES = ["BTC", "ETH", "SOL", "XRP"] as const;

export const BASIS_MARKET: MarketRef = { exchange: "coinbase", symbol: "USDT-USD" };
export const DEFAULT_MARKET: MarketRef = KNOWN_MARKETS[0];

export function marketId(market: MarketRef): string {
  return market.exchange + ":" + market.symbol;
}

export function parseMarketId(id: string): MarketRef | null {
  const [exchange, symbol] = id.split(":");
  if (!exchange || !symbol || !/^[A-Z0-9]{2,10}-[A-Z0-9]{2,10}$/.test(symbol)) return null;
  if (!EXCHANGES.some((e) => e.id === exchange)) return null;
  return { exchange, symbol };
}

export function exchangeName(id: string): string {
  return EXCHANGES.find((e) => e.id === id)?.name ?? id;
}

export function baseOf(symbol: string): string {
  return symbol.split("-")[0] ?? symbol;
}

export function quoteOf(symbol: string): string {
  return symbol.split("-")[1] ?? "";
}

const ORDER = ["BTC", "ETH", "SOL", "XRP", "BNB", "DOGE", "USDT"];

/** Known markets first, in a fixed order, then anything else the gateway lists. */
export function orderMarkets(extra: MarketRef[]): MarketRef[] {
  const seen = new Set<string>();
  const all: MarketRef[] = [];
  for (const m of [...KNOWN_MARKETS, ...extra]) {
    const id = marketId(m);
    if (!seen.has(id)) {
      seen.add(id);
      all.push({ exchange: m.exchange, symbol: m.symbol });
    }
  }
  const rank = (m: MarketRef) => {
    const index = ORDER.indexOf(baseOf(m.symbol));
    return index === -1 ? ORDER.length : index;
  };
  return all.sort(
    (a, b) =>
      a.exchange.localeCompare(b.exchange) ||
      rank(a) - rank(b) ||
      a.symbol.localeCompare(b.symbol),
  );
}

/** File name of a recorded answer for one market, shared with scripts/record-session.mjs. */
export function recordedMarketFile(kind: string, market: MarketRef): string {
  return `${kind}-${market.exchange}-${market.symbol}.json`;
}
