"use client";

import Link from "next/link";
import { useCallback, useEffect, useRef, useState } from "react";
import { z } from "zod";
import { StateBadge } from "@/components/state-badge";
import { LiveIndicator, useEventStream } from "@/components/use-event-stream";
import { IncidentSummarySchema, TERMINAL_STATES, type IncidentSummary } from "@/lib/api-types";
import { age, cn } from "@/lib/utils";

type Filter = "open" | "all";

export function IncidentList({
  initial,
  initialError,
}: {
  initial: IncidentSummary[];
  initialError: string | null;
}) {
  const [incidents, setIncidents] = useState(initial);
  const [error, setError] = useState(initialError);
  const [filter, setFilter] = useState<Filter>("all");
  const [now, setNow] = useState(() => Date.now());
  const known = useRef(new Set(initial.map((i) => i.incidentId)));
  const [fresh, setFresh] = useState<Set<string>>(new Set());

  const refresh = useCallback(async () => {
    try {
      const res = await fetch("/api/incidents", { cache: "no-store" });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const next = z.array(IncidentSummarySchema).parse(await res.json());
      const added = next.filter((i) => !known.current.has(i.incidentId)).map((i) => i.incidentId);
      added.forEach((id) => known.current.add(id));
      if (added.length) setFresh(new Set(added));
      setIncidents(next);
      setError(null);
    } catch (err) {
      setError(`The orchestrator is not reachable (${String(err)}).`);
    }
  }, []);

  // Coalesce bursts of events (an investigation emits many) into one refetch.
  const pending = useRef<ReturnType<typeof setTimeout> | null>(null);
  const connected = useEventStream(
    useCallback(
      (evt) => {
        if (evt.topic === "agent-steps") return;
        if (pending.current) return;
        pending.current = setTimeout(() => {
          pending.current = null;
          void refresh();
        }, 300);
      },
      [refresh],
    ),
  );

  useEffect(() => {
    const t = setInterval(() => setNow(Date.now()), 30_000);
    return () => clearInterval(t);
  }, []);

  const shown =
    filter === "open" ? incidents.filter((i) => !TERMINAL_STATES.has(i.state)) : incidents;
  const waiting = incidents.filter((i) => i.state === "AwaitingApproval").length;

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">Incidents</h1>
          <p className="mt-1 text-sm text-muted">
            {waiting > 0
              ? `${waiting} waiting for your approval.`
              : "Nothing is waiting for approval."}
          </p>
        </div>
        <div className="flex items-center gap-4">
          <LiveIndicator connected={connected} />
          <div
            className="flex rounded-md border border-line p-0.5 text-sm"
            role="tablist"
            aria-label="Filter"
          >
            {(["all", "open"] as const).map((f) => (
              <button
                key={f}
                role="tab"
                aria-selected={filter === f}
                onClick={() => setFilter(f)}
                className={cn(
                  "pressable rounded px-2.5 py-1 capitalize",
                  filter === f ? "bg-zinc-800 text-zinc-100" : "text-muted hover:text-zinc-200",
                )}
              >
                {f}
              </button>
            ))}
          </div>
        </div>
      </div>

      {error && (
        <p className="rounded-md border border-rose-500/30 bg-rose-500/5 px-3 py-2 text-sm text-rose-300">
          {error}
        </p>
      )}

      <div className="overflow-x-auto rounded-lg border border-line">
        <table className="w-full min-w-[640px] text-sm">
          <thead className="border-b border-line text-left text-xs text-muted">
            <tr>
              <th className="px-4 py-2.5 font-normal">Alert</th>
              <th className="px-4 py-2.5 font-normal">State</th>
              <th className="px-4 py-2.5 font-normal">Skill</th>
              <th className="px-4 py-2.5 text-right font-normal">Steps</th>
              <th className="px-4 py-2.5 text-right font-normal">Tokens</th>
              <th className="px-4 py-2.5 text-right font-normal">Age</th>
            </tr>
          </thead>
          <tbody>
            {shown.length === 0 && (
              <tr>
                <td colSpan={6} className="px-4 py-12 text-center text-muted">
                  {filter === "open"
                    ? "No open incidents."
                    : "No incidents yet. They appear here when an alert fires."}
                </td>
              </tr>
            )}
            {shown.map((i) => (
              <tr
                key={i.incidentId}
                data-testid="incident-row"
                data-incident={i.incidentId}
                className={cn(
                  "group border-b border-line/60 last:border-0 hover:bg-white/[0.02]",
                  fresh.has(i.incidentId) && "enter",
                )}
              >
                <td className="px-4 py-2.5">
                  <Link href={`/incidents/${i.incidentId}`} className="block">
                    <span className="font-medium text-zinc-100 group-hover:underline group-hover:underline-offset-4">
                      {i.alert}
                    </span>
                    <span className="ml-2 font-mono text-xs text-muted">{i.incidentId}</span>
                  </Link>
                </td>
                <td className="px-4 py-2.5">
                  <StateBadge state={i.state} />
                </td>
                <td className="px-4 py-2.5 text-muted uppercase">{i.skill}</td>
                <td className="tabular px-4 py-2.5 text-right text-muted">{i.stepsUsed}</td>
                <td className="tabular px-4 py-2.5 text-right text-muted">
                  {i.llmTokensUsed.toLocaleString("en-US")}
                </td>
                <td className="tabular px-4 py-2.5 text-right text-muted" title={i.createdAt}>
                  {age(i.createdAt, now)}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}
