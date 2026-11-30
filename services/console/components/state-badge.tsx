import type { IncidentState } from "@vigil/contracts";
import { Badge, type BadgeProps } from "@/components/ui/badge";

const TONE: Record<IncidentState, NonNullable<BadgeProps["tone"]>> = {
  Detected: "active",
  Triaging: "active",
  Investigating: "active",
  Proposed: "active",
  AwaitingApproval: "waiting",
  Executing: "active",
  Verifying: "active",
  Resolved: "good",
  Rejected: "neutral",
  Failed: "bad",
  Escalated: "warn",
};

const LABEL: Partial<Record<IncidentState, string>> = { AwaitingApproval: "Awaiting approval" };

const IN_FLIGHT = new Set<IncidentState>([
  "Detected",
  "Triaging",
  "Investigating",
  "Proposed",
  "Executing",
  "Verifying",
]);

export function StateBadge({ state, className }: { state: IncidentState; className?: string }) {
  return (
    <Badge tone={TONE[state]} className={className} data-state={state}>
      {IN_FLIGHT.has(state) && (
        <span className="live-dot size-1.5 rounded-full bg-current" aria-hidden />
      )}
      {LABEL[state] ?? state}
    </Badge>
  );
}
