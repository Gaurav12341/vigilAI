import type { AddressInfo } from "node:net";
import type { Server } from "node:http";
import { afterEach, describe, expect, it } from "vitest";
import { createHttpServer, type ReadinessCheck } from "../src/server.js";

let server: Server | undefined;

async function start(ready?: ReadinessCheck): Promise<string> {
  server = createHttpServer(ready);
  await new Promise<void>((resolve) => server?.listen(0, resolve));
  const { port } = server.address() as AddressInfo;
  return `http://127.0.0.1:${String(port)}`;
}

afterEach(async () => {
  const s = server;
  server = undefined;
  if (!s) return;
  await new Promise<void>((resolve) => {
    s.close(() => {
      resolve();
    });
  });
});

describe("health endpoints", () => {
  it("reports live", async () => {
    const base = await start();
    const res = await fetch(`${base}/health/live`);
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ status: "live", service: "mcp-tools" });
  });

  it("returns 503 when not ready", async () => {
    const base = await start(() => Promise.resolve(false));
    const res = await fetch(`${base}/health/ready`);
    expect(res.status).toBe(503);
  });

  it("returns 404 for unknown paths", async () => {
    const base = await start();
    expect((await fetch(`${base}/nope`)).status).toBe(404);
  });
});
