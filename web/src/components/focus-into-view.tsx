"use client";

import { useEffect } from "react";

/**
 * Keyboard focus inside a row that scrolls sideways (page links, provenance strip, market
 * picker, wide tables): the browser only scrolls an element that is entirely out of view,
 * so one that is half visible would keep its focus ring cut. This brings it in whole.
 */
export function FocusIntoView() {
  useEffect(() => {
    const onFocus = (event: FocusEvent) => {
      const target = event.target;
      if (!(target instanceof HTMLElement) || !target.matches(":focus-visible")) return;
      if (!target.closest(".scroll-x")) return;
      target.scrollIntoView({ block: "nearest", inline: "nearest" });
    };
    document.addEventListener("focusin", onFocus);
    return () => document.removeEventListener("focusin", onFocus);
  }, []);
  return null;
}
