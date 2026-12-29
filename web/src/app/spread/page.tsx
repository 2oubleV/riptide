import type { Metadata } from "next";

import { PageHeader } from "@/components/page-header";
import { SpreadView } from "@/components/spread/spread-view";
import { StateNotice } from "@/components/state-notice";

export const metadata: Metadata = {
  title: "Cross exchange gap",
  description:
    "The per second price gap between Binance (USDT quote) and Coinbase (USD quote) for BTC, ETH, SOL and XRP, next to the USDT-USD basis that explains most of it. Not an arbitrage signal.",
};

export default function Page() {
  return (
    <>
      <PageHeader title="Cross exchange gap" notice={<StateNotice />}>
        For the four assets traded on both exchanges, the price gap between Coinbase and Binance
        each second, in basis points, next to the price of USDT in USD that explains most of it.
      </PageHeader>
      <SpreadView />
    </>
  );
}
