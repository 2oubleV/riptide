import type { Metadata } from "next";

import { LiveMarket } from "@/components/live/live-market";
import { PageHeader } from "@/components/page-header";
import { StateNotice } from "@/components/state-notice";

export const metadata: Metadata = {
  title: "Live market",
  description:
    "Candlesticks of 11 crypto markets on Binance and Coinbase, built by Flink SQL from public trades and drawn as each candle closes, with the trade tape and the anomaly flags.",
};

export default function Page() {
  return (
    <>
      <PageHeader title="Live market" notice={<StateNotice />}>
        Candles that Flink builds from the public trades of Binance and Coinbase, drawn as each
        one closes, with the trades and the anomaly flags behind them.
      </PageHeader>
      <LiveMarket />
    </>
  );
}
