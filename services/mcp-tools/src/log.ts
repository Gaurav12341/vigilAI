/** Minimal structured JSON logger (stdout). Replaced by the OTel logs bridge in Phase 1/2. */
export type Level = "debug" | "info" | "warn" | "error";

export function log(level: Level, msg: string, fields: Record<string, unknown> = {}): void {
  process.stdout.write(
    JSON.stringify({ ts: new Date().toISOString(), level, service: "mcp-tools", msg, ...fields }) +
      "\n",
  );
}
