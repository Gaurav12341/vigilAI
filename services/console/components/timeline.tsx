"use client";

import { useState } from "react";
import { Card, CardBody, CardHeader, CardTitle } from "@/components/ui/card";
import type { Step } from "@/lib/api-types";
import { clock, cn } from "@/lib/utils";

/** Who executed a step, by service and runtime (tool calls run in mcp-tools). */
function origin(step: Step): { label: string; color: string } {
  if (step.kind === "tool_call" || step.kind === "tool_result") {
    return { label: "mcp-tools · Node", color: "bg-node" };
  }
  if (step.agent === "orchestrator") return { label: "orchestrator · .NET", color: "bg-dotnet" };
  if (step.agent === "dlq-agent") return { label: "dlq-agent · .NET", color: "bg-dotnet" };
  return { label: `${step.agent} · Python`, color: "bg-python" };
}

const KIND: Record<Step["kind"], string> = {
  thought: "Thought",
  tool_call: "Tool call",
  tool_result: "Tool result",
  llm_call: "LLM call",
  proposal: "Proposal",
};

export function Timeline({ steps }: { steps: Step[] }) {
  // Steps present on first render don't animate; ones that stream in later enter once
  // (@starting-style only runs when the element is first inserted).
  const [initial] = useState(() => new Set(steps.map((s) => s.stepId)));
  const isNew = (id: string) => !initial.has(id);

  return (
    <Card>
      <CardHeader>
        <CardTitle>Investigation</CardTitle>
        <div className="flex items-center gap-3 text-xs text-muted">
          <Legend color="bg-dotnet" label=".NET" />
          <Legend color="bg-python" label="Python" />
          <Legend color="bg-node" label="Node" />
        </div>
      </CardHeader>
      <CardBody className="p-0">
        {steps.length === 0 ? (
          <p className="px-4 py-10 text-center text-sm text-muted">No steps yet.</p>
        ) : (
          <ol className="divide-y divide-line/60" data-testid="timeline">
            {steps.map((s) => {
              const o = origin(s);
              return (
                <li
                  key={s.stepId}
                  className={cn("relative flex gap-3 px-4 py-3", isNew(s.stepId) && "enter")}
                  data-kind={s.kind}
                >
                  <span
                    className={cn("mt-1.5 w-0.5 shrink-0 self-stretch rounded-full", o.color)}
                    aria-hidden
                  />
                  <div className="min-w-0 flex-1 space-y-1">
                    <div className="flex flex-wrap items-baseline gap-x-2 text-xs">
                      <span className="font-medium text-zinc-200">{KIND[s.kind]}</span>
                      <span className="text-muted">{o.label}</span>
                      <span className="tabular ml-auto font-mono text-[11px] text-zinc-500">
                        {clock(s.createdAt)}
                      </span>
                    </div>
                    <p className="text-sm break-words whitespace-pre-wrap text-zinc-300">
                      {s.summary}
                    </p>
                  </div>
                </li>
              );
            })}
          </ol>
        )}
      </CardBody>
    </Card>
  );
}

function Legend({ color, label }: { color: string; label: string }) {
  return (
    <span className="inline-flex items-center gap-1.5">
      <span className={cn("size-2 rounded-sm", color)} aria-hidden />
      {label}
    </span>
  );
}
