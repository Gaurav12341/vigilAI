import { defineConfig } from "vitest/config";

// Unit tests only; e2e/ holds Playwright specs that run against the live stack (make e2e).
export default defineConfig({
  test: { include: ["tests/**/*.test.ts"] },
});
