/**
 * Configuration from environment variables (CLAUDE.md §14). Every limit that guards
 * agent-facing output lives here so it is visible in one place and tunable per environment.
 */
import { z } from "zod";

const csv = (fallback: string) =>
  z
    .string()
    .default(fallback)
    .transform((s) =>
      s
        .split(",")
        .map((x) => x.trim())
        .filter((x) => x.length > 0),
    );

const int = (fallback: number, min = 1) => z.coerce.number().int().min(min).default(fallback);

const EnvSchema = z.object({
  PORT: int(8003),
  SHUTDOWN_TIMEOUT_SECONDS: int(20),
  /** Hostnames accepted in the Host header of /mcp requests (DNS-rebinding guard). */
  MCP_ALLOWED_HOSTS: csv("localhost,127.0.0.1,[::1],mcp-tools"),

  // ---- upstreams (lite profile defaults are the host-published ports)
  PROMETHEUS_URL: z.url().default("http://localhost:9090"),
  LOKI_URL: z.url().default("http://localhost:3100"),
  TEMPO_URL: z.url().default("http://localhost:3200"),
  ALERTMANAGER_URL: z.url().default("http://localhost:9093"),
  APICURIO_URL: z.url().default("http://localhost:8081"),
  KAFKA_BOOTSTRAP: z.string().default("localhost:9092"),
  /** Apicurio group holding schemas agents may look up. */
  SCHEMA_GROUPS: csv("vigil"),
  /** Topics `kafka.peek_dlq` may read: exact names or a `*` suffix/prefix glob. */
  DLQ_TOPIC_PATTERNS: csv("*.dlq"),

  // ---- kubernetes (read-only). "auto" = in-cluster SA, else KUBECONFIG, else disabled.
  K8S_MODE: z.enum(["auto", "disabled"]).default("auto"),
  K8S_NAMESPACES: csv("shopflow"),

  // ---- load testing
  K6_BINARY: z.string().default("k6"),
  K6_SCRIPTS_DIR: z.string().default("deploy/k6"),
  /** Base URL of the system under test; agents can never choose the target. */
  LOAD_TARGET_URL: z.url().default("http://shopflow:8080"),
  LOAD_MAX_VUS: int(50),
  LOAD_MAX_DURATION_SECONDS: int(300),
  /** Per-request durations kept per run (≈7 bytes each; must fit MAX_RESULT_BYTES). */
  LOAD_MAX_SAMPLES: int(2_500, 10),

  // ---- guards
  MAX_RESULT_BYTES: int(32_768, 1024),
  MAX_ITEM_BYTES: int(2_048, 64),
  MAX_QUERY_WINDOW_MINUTES: int(360),
  MAX_LOOKBACK_HOURS: int(72),
  MAX_RANGE_POINTS: int(1_000),
  MAX_SERIES: int(50),
  UPSTREAM_TIMEOUT_MS: int(10_000, 100),
});

export type Config = z.infer<typeof EnvSchema>;

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
  // Empty strings mean "unset" so `FOO=` in compose files falls back to the default.
  const cleaned = Object.fromEntries(
    Object.entries(env).filter(([, v]) => v !== undefined && v !== ""),
  );
  return EnvSchema.parse(cleaned);
}
