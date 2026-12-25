"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { useEffect, useRef } from "react";

import { LINKS } from "@/lib/env";

import { Mark } from "./mark";
import { ThemeToggle } from "./theme-toggle";

export const PAGES = [
  { href: "/", label: "Live market" },
  { href: "/spread", label: "Cross exchange gap" },
  { href: "/pipeline", label: "Pipeline" },
  { href: "/architecture", label: "Architecture" },
] as const;

/** Links out of the site, on the right of the bar: padded like the page links. */
const OUTSIDE_LINK = "-mx-2 flex h-14 items-center px-2 text-ink-2 no-underline hover:text-ink";

function PageLinks({ pathname, look }: { pathname: string; look: string }) {
  return (
    <>
      {PAGES.map((page) => {
        const current = pathname === page.href;
        return (
          <Link
            key={page.href}
            href={page.href}
            aria-current={current ? "page" : undefined}
            className={
              `flex ${look} shrink-0 items-stretch no-underline ` +
              (current ? "font-semibold text-ink" : "text-ink-2 hover:text-ink")
            }
          >
            {/* The underline is as wide as the label; the padding around it belongs to the
                link, so the focus ring has room on both sides. */}
            <span
              className={
                "flex items-center border-b-2 " + (current ? "border-ink" : "border-transparent")
              }
            >
              {page.label}
            </span>
          </Link>
        );
      })}
    </>
  );
}

/**
 * One bar, 56 px, hairline below. On narrow screens the page links move to a second row
 * that scrolls sideways: no hamburger menu.
 */
export function SiteNav() {
  const pathname = usePathname();
  const row = useRef<HTMLDivElement>(null);
  // On a narrow screen the row of pages can be wider than the screen: keep the current
  // page in view.
  useEffect(() => {
    const current = row.current?.querySelector<HTMLElement>("[aria-current='page']");
    if (!current || !row.current) return;
    const overflow = current.offsetLeft + current.offsetWidth - row.current.clientWidth;
    row.current.scrollLeft = overflow > 0 ? overflow + 16 : 0;
  }, [pathname]);
  return (
    <header className="border-b border-hairline">
      <div className="column flex h-14 items-center">
        <Link
          href="/"
          className="-ml-2 flex h-14 shrink-0 items-center gap-2 px-2 text-body font-semibold no-underline"
        >
          <Mark />
          Riptide
        </Link>
        <nav aria-label="Pages" className="ml-1.5 hidden md:flex">
          <PageLinks pathname={pathname} look="h-14 px-2.5 text-body" />
        </nav>
        <div className="ml-auto flex items-center gap-4 pl-4 text-body">
          {LINKS.portfolio ? (
            <a href={LINKS.portfolio} className={OUTSIDE_LINK}>
              Portfolio
            </a>
          ) : null}
          {LINKS.repository ? (
            <a href={LINKS.repository} className={OUTSIDE_LINK}>
              GitHub
            </a>
          ) : null}
          <ThemeToggle />
        </div>
      </div>
      <nav aria-label="Pages" className="column border-t border-hairline md:hidden">
        <div ref={row} className="scroll-x relative -mx-[7px] flex">
          <PageLinks pathname={pathname} look="h-11 px-[7px] text-caption" />
        </div>
      </nav>
    </header>
  );
}
