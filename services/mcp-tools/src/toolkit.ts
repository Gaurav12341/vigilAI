/**
 * Thin layer over McpServer.registerTool that every tool goes through, so the guards cannot be
 * forgotten: one OTel span per call (GenAI `execute_tool` conventions), metrics, error mapping
 * (ToolError → readable `isError` result, anything else → generic error + log), and the result
 * size cap.
 */
import { SpanStatusCode } from "@opentelemetry/api";
import type { McpServer } from "@modelcontextprotocol/server";
import type { z } from "zod";
import type { Config } from "./config.js";
import { capResult, ToolError } from "./guards.js";
import { log } from "./log.js";
import { meter, tracer } from "./telemetry.js";

const calls = meter.createCounter("vigil.mcp.tool.calls", {
  description: "MCP tool calls by tool and outcome",
});
const duration = meter.createHistogram("vigil.mcp.tool.duration", {
  description: "MCP tool call duration",
  unit: "s",
});
const injectionFlags = meter.createCounter("vigil.mcp.untrusted.injection_flags", {
  description: "Untrusted items flagged as possible prompt injection",
});

export interface ToolAnnotations {
  readOnlyHint?: boolean;
  destructiveHint?: boolean;
  idempotentHint?: boolean;
  openWorldHint?: boolean;
}

export interface ToolSpec<S extends z.ZodObject> {
  name: string;
  title: string;
  description: string;
  input: S;
  /** Defaults: read-only, non-destructive, idempotent, open world. */
  annotations?: ToolAnnotations;
  handler: (args: z.output<S>) => Promise<Record<string, unknown>>;
}

export type ToolResult = {
  content: { type: "text"; text: string }[];
  structuredContent?: Record<string, unknown>;
  isError?: boolean;
};

export class ToolRegistrar {
  readonly names: string[] = [];

  constructor(
    private readonly server: McpServer,
    private readonly cfg: Config,
  ) {}

  tool<S extends z.ZodObject>(spec: ToolSpec<S>): void {
    this.names.push(spec.name);
    const run = (args: z.output<S>) => this.execute(spec, args);
    this.server.registerTool(
      spec.name,
      {
        title: spec.title,
        description: spec.description,
        inputSchema: spec.input,
        annotations: {
          readOnlyHint: true,
          destructiveHint: false,
          idempotentHint: true,
          openWorldHint: true,
          ...spec.annotations,
        },
      },
      // The SDK has already validated `args` against `spec.input`.
      run as never,
    );
  }

  private execute<S extends z.ZodObject>(
    spec: ToolSpec<S>,
    args: z.output<S>,
  ): Promise<ToolResult> {
    return tracer.startActiveSpan(
      `execute_tool ${spec.name}`,
      {
        attributes: {
          "gen_ai.operation.name": "execute_tool",
          "gen_ai.tool.name": spec.name,
          "gen_ai.tool.type": "function",
          "mcp.method.name": "tools/call",
        },
      },
      async (span) => {
        const started = performance.now();
        let outcome = "ok";
        try {
          const value = await spec.handler(args);
          const capped = capResult(value, this.cfg.MAX_RESULT_BYTES);
          const flags = capped.text.split('"possible_prompt_injection"').length - 1;
          if (flags > 0) injectionFlags.add(flags, { tool: spec.name });
          span.setAttribute("vigil.result.bytes", Buffer.byteLength(capped.text));
          span.setAttribute("vigil.result.truncated", capped.truncated);
          return {
            content: [{ type: "text" as const, text: capped.text }],
            structuredContent: capped.value,
          };
        } catch (err) {
          if (err instanceof ToolError) {
            outcome = "tool_error";
            span.setStatus({ code: SpanStatusCode.ERROR, message: err.message });
            return { content: [{ type: "text" as const, text: err.message }], isError: true };
          }
          outcome = "internal_error";
          span.recordException(err instanceof Error ? err : new Error(String(err)));
          span.setStatus({ code: SpanStatusCode.ERROR, message: "internal error" });
          log("error", "tool failed", {
            tool: spec.name,
            error: err instanceof Error ? err.message : String(err),
          });
          return {
            content: [
              { type: "text" as const, text: `internal error in ${spec.name}; see server logs` },
            ],
            isError: true,
          };
        } finally {
          const attrs = { tool: spec.name, outcome };
          calls.add(1, attrs);
          duration.record((performance.now() - started) / 1000, attrs);
          span.setAttribute("vigil.tool.outcome", outcome);
          span.end();
        }
      },
    );
  }
}
