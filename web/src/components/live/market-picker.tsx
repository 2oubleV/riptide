"use client";

import { fmtPrice, MISSING } from "@/lib/format";
import { EXCHANGES, marketId, type MarketRef } from "@/lib/markets";
import type { LastPrice } from "@/lib/store";

/**
 * The 11 markets as two rows of radio buttons, one row per exchange, each with its newest
 * close. On narrow screens a row scrolls sideways.
 */
export function MarketPicker({
  markets,
  selected,
  prices,
  known,
  onSelect,
}: {
  markets: MarketRef[];
  selected: string;
  prices: Record<string, LastPrice>;
  /** False while loading or after a failure: a missing price then says nothing about trades. */
  known: boolean;
  onSelect: (id: string) => void;
}) {
  return (
    <div role="radiogroup" aria-label="Market" className="space-y-2">
      {EXCHANGES.map((exchange) => (
        <div key={exchange.id} className="flex items-center gap-3">
          <p className="w-[72px] shrink-0 text-caption text-ink-2">{exchange.name}</p>
          <div className="scroll-x -my-1.5 -ml-1.5 flex min-w-0 gap-2 py-1.5 pl-1.5 pr-1.5">
            {markets
              .filter((market) => market.exchange === exchange.id)
              .map((market) => {
                const id = marketId(market);
                const price = prices[id];
                return (
                  <button
                    key={id}
                    type="button"
                    role="radio"
                    aria-checked={id === selected}
                    onClick={() => onSelect(id)}
                    className="control flex shrink-0 items-baseline gap-2 whitespace-nowrap"
                    data-market={id}
                  >
                    <span>{market.symbol}</span>
                    <span className="num font-normal text-ink-2">
                      {price ? fmtPrice(price.price) : known ? "no trade yet" : MISSING}
                    </span>
                  </button>
                );
              })}
          </div>
        </div>
      ))}
    </div>
  );
}
