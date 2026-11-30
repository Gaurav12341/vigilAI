import type { Diagnosis } from "@vigil/contracts";
import { Badge } from "@/components/ui/badge";
import { Card, CardBody, CardHeader, CardTitle } from "@/components/ui/card";
import type { AuditEntry, IncidentDetail } from "@/lib/api-types";
import { clock } from "@/lib/utils";

const STATUS = {
  succeeded: { tone: "good", label: "Succeeded" },
  failed: { tone: "bad", label: "Failed" },
  rejected_not_allowlisted: { tone: "bad", label: "Refused: not allow-listed" },
  dry_run_failed: { tone: "bad", label: "Dry run failed" },
} as const;

const PHASE: Record<string, string> = {
  started: "Snapshot taken",
  dry_run_ok: "Dry run passed",
  applying: "Applying",
  applied: "Applied, verifying",
  verified: "Verified",
  rolled_back: "Rolled back",
  failed: "Failed",
};

/** What the deterministic executor did and what the verification check observed. */
export function ActionCard({ action }: { action: NonNullable<IncidentDetail["action"]> }) {
  const r = action.result;
  return (
    <Card data-testid="action-card">
      <CardHeader>
        <CardTitle>Executor</CardTitle>
        {r ? (
          <Badge tone={STATUS[r.status].tone}>{STATUS[r.status].label}</Badge>
        ) : (
          <Badge tone="active">{PHASE[action.phase] ?? action.phase}</Badge>
        )}
      </CardHeader>
      <CardBody className="space-y-2 text-sm">
        {action.appliedAt && (
          <p className="text-muted">
            Applied at{" "}
            <span className="tabular font-mono text-zinc-300">{clock(action.appliedAt)}</span> UTC
          </p>
        )}
        {r ? (
          <>
            <p className="text-zinc-300">{r.verification.detail}</p>
            <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1 text-xs">
              <dt className="text-muted">Verification</dt>
              <dd className={r.verification.passed ? "text-emerald-300" : "text-rose-300"}>
                {r.verification.passed ? "passed" : "failed"}
              </dd>
              {r.verification.observed !== undefined && (
                <>
                  <dt className="text-muted">Observed</dt>
                  <dd className="tabular font-mono text-zinc-300">
                    {formatNumber(r.verification.observed)}
                  </dd>
                </>
              )}
              <dt className="text-muted">Rolled back</dt>
              <dd className="text-zinc-300">{r.rolledBack ? "yes" : "no"}</dd>
            </dl>
          </>
        ) : (
          <p className="text-muted">Waiting for the verification window to close.</p>
        )}
      </CardBody>
    </Card>
  );
}

function formatNumber(n: number): string {
  if (Math.abs(n) >= 1024 * 1024) return `${(n / (1024 * 1024)).toFixed(1)} MiB`;
  return Number.isInteger(n) ? n.toString() : n.toFixed(3);
}

export function DiagnosisCard({ diagnosis }: { diagnosis: Diagnosis }) {
  return (
    <Card>
      <CardHeader>
        <CardTitle>Diagnosis</CardTitle>
        <span className="text-xs text-muted">
          <span className="font-mono text-zinc-300">{diagnosis.category}</span> · confidence{" "}
          <span className="tabular">{diagnosis.confidence.toFixed(2)}</span>
        </span>
      </CardHeader>
      <CardBody className="space-y-3 text-sm">
        <p className="text-zinc-300">{diagnosis.rootCause}</p>
        <div>
          <div className="mb-1.5 text-xs text-muted">Evidence ({diagnosis.evidence.length})</div>
          <ul className="space-y-2">
            {diagnosis.evidence.map((e, i) => (
              <li key={i} className="rounded-md border border-line bg-surface px-2.5 py-2">
                <div className="font-mono text-xs text-node">{e.tool}</div>
                <p className="mt-0.5 text-zinc-300">{e.finding}</p>
                {e.query && (
                  <details className="mt-1 text-xs text-muted">
                    <summary className="cursor-pointer select-none hover:text-zinc-300">
                      Query
                    </summary>
                    <code className="mt-1 block overflow-x-auto font-mono whitespace-pre-wrap break-all">
                      {e.query}
                    </code>
                  </details>
                )}
              </li>
            ))}
          </ul>
        </div>
      </CardBody>
    </Card>
  );
}

export function AuditCard({ audit }: { audit: AuditEntry[] }) {
  return (
    <Card>
      <CardHeader>
        <CardTitle>Audit log</CardTitle>
      </CardHeader>
      <CardBody className="p-0">
        <ol className="divide-y divide-line/60 text-xs" data-testid="audit">
          {audit.map((a) => (
            <li key={a.id} className="flex items-baseline gap-3 px-4 py-2">
              <span className="tabular shrink-0 font-mono text-zinc-500">{clock(a.at)}</span>
              <span className="font-mono text-zinc-300">{a.event}</span>
              <span className="ml-auto truncate text-muted">{a.actor}</span>
            </li>
          ))}
        </ol>
      </CardBody>
    </Card>
  );
}
