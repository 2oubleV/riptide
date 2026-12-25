import { describe, expect, it } from "vitest";

import { gatewayUse, isLocalDevHost, isPrivateTarget } from "./gateway-target";

const DEFAULT = "http://127.0.0.1:9280";

describe("isLocalDevHost", () => {
  it("accepts the hosts a developer serves the site from", () => {
    for (const host of ["localhost", "LOCALHOST", "127.0.0.1", "[::1]", "::1", "app.localhost", "127.0.0.2"]) {
      expect(isLocalDevHost(host), host).toBe(true);
    }
  });

  it("refuses every other host, a LAN address included", () => {
    for (const host of ["riptide.example", "192.168.1.55", "10.0.0.4", "localhost.example", "mybox.local", ""]) {
      expect(isLocalDevHost(host), host).toBe(false);
    }
  });
});

describe("isPrivateTarget", () => {
  it("recognises loopback, private and link local addresses", () => {
    for (const host of [
      "127.0.0.1",
      "127.8.9.10",
      "localhost",
      "gateway.localhost",
      "[::1]",
      "0.0.0.0",
      "10.1.2.3",
      "172.16.0.1",
      "172.31.255.255",
      "192.168.1.55",
      "169.254.10.10",
      "100.64.0.1",
      "[::ffff:127.0.0.1]",
      "[::ffff:7f00:1]",
      "[::ffff:c0a8:137]",
      "[fd12:3456::1]",
      "[fe80::1]",
      "[::]",
    ]) {
      expect(isPrivateTarget(host), host).toBe(true);
    }
  });

  it("recognises names that no public resolver knows", () => {
    for (const host of ["gateway", "nas.local", "box.lan", "api.internal", "printer.home.arpa"]) {
      expect(isPrivateTarget(host), host).toBe(true);
    }
  });

  it("lets public addresses through", () => {
    for (const host of [
      "api.riptide.example",
      "8.8.8.8",
      "172.15.0.1",
      "172.32.0.1",
      "192.169.0.1",
      "11.0.0.1",
      "100.128.0.1",
      "[2001:db8::1]",
      "local.example",
    ]) {
      expect(isPrivateTarget(host), host).toBe(false);
    }
  });
});

describe("gatewayUse", () => {
  it("calls the default gateway from a local development host", () => {
    for (const page of ["localhost", "127.0.0.1", "[::1]", "riptide.localhost"]) {
      expect(gatewayUse(page, DEFAULT, false), page).toEqual({ use: true });
    }
  });

  it("never calls the visitor's own machine from a deployed site", () => {
    for (const base of [
      DEFAULT,
      "http://localhost:9280",
      "http://[::1]:9280",
      "http://192.168.1.55:9280",
      "http://10.0.0.5",
      "http://gateway:8000",
      "https://box.local",
    ]) {
      expect(gatewayUse("riptide.example", base, false), base).toEqual({
        use: false,
        why: "local-target",
      });
    }
  });

  it("treats a page opened through a LAN address as deployed", () => {
    expect(gatewayUse("192.168.1.55", DEFAULT, false)).toEqual({ use: false, why: "local-target" });
  });

  it("calls a public gateway from a deployed site", () => {
    expect(gatewayUse("riptide.example", "https://api.riptide.example", false)).toEqual({ use: true });
    expect(gatewayUse("riptide.example", "https://riptide.example/api", false)).toEqual({ use: true });
  });

  it("allows a gateway served under a path of the site itself", () => {
    expect(gatewayUse("riptide.example", "/api", false)).toEqual({ use: true });
  });

  it("calls nothing when the build is configured with none", () => {
    expect(gatewayUse("localhost", "", true)).toEqual({ use: false, why: "disabled" });
    expect(gatewayUse("riptide.example", DEFAULT, true)).toEqual({ use: false, why: "disabled" });
  });

  it("calls nothing when the address is not an http URL", () => {
    expect(gatewayUse("riptide.example", "http://", false)).toEqual({ use: false, why: "invalid" });
    expect(gatewayUse("localhost", "ftp://files.example", false)).toEqual({ use: false, why: "invalid" });
  });
});
