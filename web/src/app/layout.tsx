import type { Metadata, Viewport } from "next";
import { IBM_Plex_Mono, IBM_Plex_Sans } from "next/font/google";

import { DataProvider } from "@/components/data-provider";
import { FocusIntoView } from "@/components/focus-into-view";
import { ProvenanceStrip } from "@/components/provenance-strip";
import { SiteFooter } from "@/components/site-footer";
import { SiteNav } from "@/components/site-nav";
import { THEME_SCRIPT } from "@/components/theme-toggle";

import "./globals.css";

const plexSans = IBM_Plex_Sans({
  variable: "--font-plex-sans",
  subsets: ["latin"],
  weight: ["400", "500", "600"],
  display: "swap",
});

const plexMono = IBM_Plex_Mono({
  variable: "--font-plex-mono",
  subsets: ["latin"],
  weight: ["400", "500"],
  display: "swap",
});

export const metadata: Metadata = {
  title: {
    default: "Riptide: live market",
    template: "Riptide: %s",
  },
  description:
    "A real time streaming pipeline over public crypto trades (Redpanda, Flink SQL, ClickHouse), with the candles, the cross exchange gap and the pipeline's own measurements.",
};

export const viewport: Viewport = {
  width: "device-width",
  initialScale: 1,
  themeColor: [
    { media: "(prefers-color-scheme: light)", color: "#f6f6f6" },
    { media: "(prefers-color-scheme: dark)", color: "#121212" },
  ],
};

export default function RootLayout({ children }: LayoutProps<"/">) {
  return (
    <html
      lang="en"
      className={`${plexSans.variable} ${plexMono.variable}`}
      suppressHydrationWarning
    >
      <head>
        <script dangerouslySetInnerHTML={{ __html: THEME_SCRIPT }} />
      </head>
      <body>
        <a href="#main" className="skip-link">
          Skip to the content
        </a>
        <FocusIntoView />
        <DataProvider>
          <SiteNav />
          <ProvenanceStrip />
          <main id="main" className="column pb-4 pt-10">
            {children}
          </main>
          <SiteFooter />
        </DataProvider>
      </body>
    </html>
  );
}
