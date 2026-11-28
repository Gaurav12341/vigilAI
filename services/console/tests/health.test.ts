import { describe, expect, it } from "vitest";
import { GET as live } from "../app/health/live/route";
import { GET as ready } from "../app/health/ready/route";

describe("console health routes", () => {
  it("live", async () => {
    const res = live();
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ status: "live", service: "console" });
  });

  it("ready", async () => {
    expect((await ready().json()) as unknown).toEqual({ status: "ready", service: "console" });
  });
});
