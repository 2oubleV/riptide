/**
 * May this page call the configured gateway?
 *
 * A build made without NEXT_PUBLIC_API_BASE_URL points at http://127.0.0.1:9280, the local
 * Docker stack. That is right on a developer's machine and wrong anywhere else: served from
 * a public host, the same address is the visitor's own computer. The browser would log a
 * failed request on every page, and recent Chrome would ask the visitor for access to their
 * local network. So the decision is taken in the browser, from the host the page is served
 * from: a page that is not on a local development host never calls a loopback, localhost or
 * private address. It behaves as a build configured with "none".
 */
export type GatewayUse =
  | { use: true }
  | { use: false; why: "disabled" | "local-target" | "invalid" };

function normalise(hostname: string): string {
  return hostname.trim().toLowerCase().replace(/^\[|\]$/g, "").replace(/\.$/, "");
}

function ipv4(hostname: string): [number, number, number, number] | null {
  const match = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(hostname);
  if (!match) return null;
  const parts = match.slice(1).map(Number) as [number, number, number, number];
  return parts.every((part) => part <= 255) ? parts : null;
}

/** An IPv4 address written inside an IPv6 one (::ffff:127.0.0.1, or ::ffff:7f00:1). */
function mappedIpv4(hostname: string): [number, number, number, number] | null {
  const match = /^::ffff:(.+)$/.exec(hostname);
  if (!match) return null;
  const dotted = ipv4(match[1]);
  if (dotted) return dotted;
  const words = /^([0-9a-f]{1,4}):([0-9a-f]{1,4})$/.exec(match[1]);
  if (!words) return null;
  const high = parseInt(words[1], 16);
  const low = parseInt(words[2], 16);
  return [high >> 8, high & 255, low >> 8, low & 255];
}

function isLoopback(hostname: string): boolean {
  if (hostname === "localhost" || hostname.endsWith(".localhost")) return true;
  if (hostname === "::1") return true;
  const v4 = ipv4(hostname) ?? mappedIpv4(hostname);
  return v4 !== null && v4[0] === 127;
}

/** The hosts a developer serves the site from: localhost, 127.0.0.1, [::1], *.localhost. */
export function isLocalDevHost(pageHostname: string): boolean {
  return isLoopback(normalise(pageHostname));
}

/**
 * An address that only means something on the visitor's own machine or network: loopback,
 * the private and link local ranges, and names that no public resolver knows.
 */
export function isPrivateTarget(targetHostname: string): boolean {
  const hostname = normalise(targetHostname);
  if (hostname === "" || isLoopback(hostname)) return true;
  const v4 = ipv4(hostname) ?? mappedIpv4(hostname);
  if (v4) {
    const [a, b] = v4;
    return (
      a === 0 ||
      a === 10 ||
      (a === 172 && b >= 16 && b <= 31) ||
      (a === 192 && b === 168) ||
      (a === 169 && b === 254) ||
      (a === 100 && b >= 64 && b <= 127)
    );
  }
  if (hostname.includes(":")) {
    // IPv6: unspecified, unique local (fc00::/7), link local (fe80::/10).
    return hostname === "::" || /^f[cd]/.test(hostname) || /^fe[89ab]/.test(hostname);
  }
  // A name without a dot (a Docker service, a machine on the LAN) and the private suffixes.
  if (!hostname.includes(".")) return true;
  return /\.(local|lan|internal|home\.arpa)$/.test(hostname);
}

/**
 * `apiBase` is the configured base URL of the gateway; `disabled` is true for a build
 * configured with "none". A relative base (a path on the site itself) is always allowed.
 */
export function gatewayUse(pageHostname: string, apiBase: string, disabled: boolean): GatewayUse {
  if (disabled) return { use: false, why: "disabled" };
  let target: URL;
  try {
    target = new URL(apiBase, "http://same-origin.invalid");
  } catch {
    return { use: false, why: "invalid" };
  }
  if (target.protocol !== "http:" && target.protocol !== "https:") {
    return { use: false, why: "invalid" };
  }
  if (target.hostname === "same-origin.invalid") return { use: true };
  if (isLocalDevHost(pageHostname)) return { use: true };
  if (isPrivateTarget(target.hostname)) return { use: false, why: "local-target" };
  return { use: true };
}

/** What the page says when it shows the recorded session because it calls no gateway. */
export const NO_GATEWAY_REASON: Record<Exclude<GatewayUse, { use: true }>["why"], string> = {
  disabled: "This site is published without a gateway.",
  "local-target": "No gateway is configured for this site.",
  invalid: "The gateway address this site was built with is not a valid URL.",
};
