import type { Transition } from "@/lib/api-types";
import { clock, cn } from "@/lib/utils";

const END_TONE: Record<string, string> = {
  Resolved: "text-emerald-300",
  Failed: "text-rose-300",
  Escalated: "text-orange-300",
  Rejected: "text-zinc-300",
  AwaitingApproval: "text-amber-300",
};

/** The incident's path through the state machine, with the time of each transition (UTC). */
export function StateRail({ transitions }: { transitions: Transition[] }) {
  return (
    <ol className="flex flex-wrap items-center gap-x-1 gap-y-2 text-xs" aria-label="State history">
      {transitions.map((t, i) => {
        const last = i === transitions.length - 1;
        return (
          <li key={t.seq} className="flex items-center gap-1" title={t.reason ?? undefined}>
            {i > 0 && (
              <span className="px-1 text-zinc-600" aria-hidden>
                →
              </span>
            )}
            <span
              className={cn(
                "font-medium",
                last ? (END_TONE[t.toState] ?? "text-sky-300") : "text-zinc-400",
              )}
            >
              {t.toState}
            </span>
            <span className="tabular font-mono text-[11px] text-zinc-500">{clock(t.at)}</span>
          </li>
        );
      })}
    </ol>
  );
}
