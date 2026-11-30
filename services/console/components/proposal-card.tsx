"use client";

import { Check, X } from "lucide-react";
import { useId, useState, useSyncExternalStore, type ReactNode } from "react";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardBody, CardHeader, CardTitle } from "@/components/ui/card";
import type { IncidentDetail } from "@/lib/api-types";
import { clock, cn } from "@/lib/utils";

const RISK_TONE = { low: "good", medium: "waiting", high: "bad" } as const;
const COMPARATOR = { lt: "<", lte: "≤", gt: ">", gte: "≥", eq: "=" } as const;
const NAME_KEY = "vigil.console.name";

type Phase =
  | { kind: "idle" }
  | { kind: "sending"; decision: "approved" | "rejected" }
  | { kind: "sent" }
  | { kind: "error"; message: string };

/** The remediation the executor will run, and the human decision on it. */
export function ProposalCard({
  detail,
  onDecided,
}: {
  detail: IncidentDetail;
  onDecided: () => Promise<void>;
}) {
  const proposal = detail.proposal!;
  const waiting = detail.incident.state === "AwaitingApproval" && !detail.decision;
  const v = proposal.verification;

  return (
    <Card data-testid="proposal-card" className={cn(waiting && "border-amber-500/40")}>
      <CardHeader>
        <CardTitle>Proposed fix</CardTitle>
        <Badge tone={RISK_TONE[proposal.risk]}>{proposal.risk} risk</Badge>
      </CardHeader>
      <CardBody className="space-y-4 text-sm">
        <div className="space-y-2">
          <p className="font-mono text-[15px] text-zinc-100">{proposal.action}</p>
          <div className="flex flex-wrap gap-1.5">
            {Object.entries(proposal.params).map(([k, val]) => (
              <span
                key={k}
                className="rounded border border-line bg-surface px-1.5 py-0.5 font-mono text-xs"
              >
                <span className="text-muted">{k}=</span>
                <span className="text-zinc-200">{val}</span>
              </span>
            ))}
          </div>
        </div>
        <Field label="Blast radius">{proposal.blastRadius}</Field>
        <Field label="Verification">
          {v.description}
          <code className="mt-1.5 block overflow-x-auto rounded border border-line bg-surface px-2 py-1.5 font-mono text-xs whitespace-pre text-zinc-300">
            {v.promql.replaceAll("{window}", String(v.windowSeconds))} {COMPARATOR[v.comparator]}{" "}
            {v.threshold}
          </code>
        </Field>
        <Field label="Rollback">{proposal.rollbackPlan}</Field>
        <p className="text-xs text-muted">
          Risk, blast radius, rollback and the check come from the executor&apos;s catalog, not from
          the agent.
        </p>

        {detail.decision ? (
          <DecisionNote decision={detail.decision} />
        ) : waiting ? (
          <DecisionForm
            incidentId={detail.incident.incidentId}
            proposalId={proposal.proposalId}
            onDecided={onDecided}
          />
        ) : null}
      </CardBody>
    </Card>
  );
}

function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div>
      <div className="mb-0.5 text-xs text-muted">{label}</div>
      <div className="text-zinc-300">{children}</div>
    </div>
  );
}

function DecisionNote({ decision }: { decision: NonNullable<IncidentDetail["decision"]> }) {
  const approved = decision.decision === "approved";
  return (
    <div
      data-testid="decision-note"
      className={cn(
        "enter rounded-md border px-3 py-2",
        approved
          ? "border-emerald-500/30 bg-emerald-500/5 text-emerald-200"
          : "border-zinc-500/30 bg-zinc-500/5 text-zinc-300",
      )}
    >
      <span className="font-medium">{approved ? "Approved" : "Rejected"}</span> by{" "}
      <span className="font-mono">{decision.by}</span> at{" "}
      <span className="tabular font-mono">{clock(decision.at)}</span>
      {decision.reason && <p className="mt-1 text-xs opacity-80">{decision.reason}</p>}
    </div>
  );
}

function subscribeStorage(onChange: () => void): () => void {
  window.addEventListener("storage", onChange);
  return () => window.removeEventListener("storage", onChange);
}

function DecisionForm({
  incidentId,
  proposalId,
  onDecided,
}: {
  incidentId: string;
  proposalId: string;
  onDecided: () => Promise<void>;
}) {
  // The last name used is remembered per browser; the server render uses the default.
  const stored = useSyncExternalStore(
    subscribeStorage,
    () => window.localStorage.getItem(NAME_KEY),
    () => null,
  );
  const [edited, setName] = useState<string | null>(null);
  const name = edited ?? stored ?? "operator";
  const [reason, setReason] = useState("");
  const [phase, setPhase] = useState<Phase>({ kind: "idle" });
  const nameId = useId();
  const reasonId = useId();

  async function decide(decision: "approved" | "rejected") {
    if (decision === "rejected" && !reason.trim()) {
      setPhase({
        kind: "error",
        message: "Say why you reject it; the reason goes to the audit log.",
      });
      return;
    }
    setPhase({ kind: "sending", decision });
    window.localStorage.setItem(NAME_KEY, name.trim());
    try {
      const res = await fetch(`/api/incidents/${encodeURIComponent(incidentId)}/decision`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ proposalId, decision, by: name.trim(), reason: reason.trim() }),
      });
      if (!res.ok) {
        const body = (await res.json().catch(() => ({}))) as { error?: string };
        setPhase({ kind: "error", message: body.error ?? `HTTP ${res.status}` });
        return;
      }
      setPhase({ kind: "sent" });
      await onDecided();
    } catch (err) {
      setPhase({ kind: "error", message: String(err) });
    }
  }

  const busy = phase.kind === "sending" || phase.kind === "sent";
  return (
    <div className="space-y-3 border-t border-line pt-4">
      <div className="grid grid-cols-[auto_1fr] items-center gap-x-3 gap-y-2">
        <label htmlFor={nameId} className="text-xs text-muted">
          Acting as
        </label>
        <input
          id={nameId}
          value={name}
          onChange={(e) => setName(e.target.value)}
          disabled={busy}
          maxLength={100}
          className="h-8 rounded-md border border-line bg-surface px-2 font-mono text-sm outline-none focus:border-zinc-500"
        />
        <label htmlFor={reasonId} className="self-start pt-1.5 text-xs text-muted">
          Reason
        </label>
        <textarea
          id={reasonId}
          value={reason}
          onChange={(e) => setReason(e.target.value)}
          disabled={busy}
          maxLength={500}
          rows={2}
          placeholder="Optional for approval, required for rejection"
          className="resize-none rounded-md border border-line bg-surface px-2 py-1.5 text-sm outline-none placeholder:text-zinc-600 focus:border-zinc-500"
        />
      </div>
      <div className="flex gap-2">
        <Button
          className="flex-1"
          onClick={() => void decide("approved")}
          disabled={busy}
          data-testid="approve"
        >
          <Check className="size-4" aria-hidden />
          {phase.kind === "sending" && phase.decision === "approved" ? "Approving…" : "Approve"}
        </Button>
        <Button
          variant="danger"
          onClick={() => void decide("rejected")}
          disabled={busy}
          data-testid="reject"
        >
          <X className="size-4" aria-hidden />
          {phase.kind === "sending" && phase.decision === "rejected" ? "Rejecting…" : "Reject"}
        </Button>
      </div>
      <p
        aria-live="polite"
        className={cn("min-h-4 text-xs", phase.kind === "error" ? "text-rose-300" : "text-muted")}
      >
        {phase.kind === "error" && phase.message}
        {phase.kind === "sent" && "Decision sent. Waiting for the orchestrator to pick it up…"}
      </p>
    </div>
  );
}
