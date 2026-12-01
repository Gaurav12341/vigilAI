import type { DlqFix } from "@vigil/contracts";
import { Badge } from "@/components/ui/badge";
import { Card, CardBody, CardHeader, CardTitle } from "@/components/ui/card";
import type { DlqDetail } from "@/lib/api-types";

const FIX_TONE: Record<DlqFix["fixType"], "good" | "waiting" | "warn"> = {
  json_transform: "good",
  retry_with_backoff: "good",
  quarantine: "waiting",
  schema_evolution: "warn",
  escalate: "warn",
};

const REPLAYABLE = new Set<DlqFix["fixType"]>(["json_transform", "retry_with_backoff"]);

function op(o: DlqFix["transform"][number]): string {
  switch (o.op) {
    case "rename":
    case "cast":
      return `${o.op} ${o.path} → ${o.to ?? ""}`;
    case "set":
      return `set ${o.path} = ${o.value ?? ""}`;
    default:
      return `remove ${o.path}`;
  }
}

/** Ledger rows → the four numbers a reviewer cares about. */
function ledgerCounts(ledger: NonNullable<DlqDetail["ledger"]>) {
  const sum = (f: (r: (typeof ledger)[number]) => boolean) =>
    ledger.filter(f).reduce((n, r) => n + r.count, 0);
  return [
    { label: "Replayed", value: sum((r) => r.status === "produced"), tone: "text-emerald-300" },
    { label: "Quarantined", value: sum((r) => r.status === "quarantined"), tone: "text-amber-300" },
    {
      label: "Left for a human",
      value: sum((r) => r.status === "left"),
      tone: "text-zinc-300",
    },
    {
      label: "Pending",
      value: sum((r) => r.status === "planned" || r.status === "producing"),
      tone: "text-muted",
    },
  ];
}

/** dlq-agent's clusters and fixes, and what the replay ledger did with every message. */
export function DlqCard({ dlq }: { dlq: DlqDetail }) {
  return (
    <Card data-testid="dlq-card">
      <CardHeader>
        <CardTitle>Dead-letter triage</CardTitle>
        <span className="text-xs text-muted">
          <span className="tabular">{dlq.messages.toLocaleString("en-US")}</span> messages ·{" "}
          <span className="font-mono text-zinc-300">{dlq.ranges}</span>
        </span>
      </CardHeader>
      <CardBody className="space-y-3 text-sm">
        {dlq.ledger && dlq.ledger.length > 0 && (
          <dl className="grid grid-cols-4 gap-2" data-testid="dlq-ledger">
            {ledgerCounts(dlq.ledger).map((c) => (
              <div key={c.label} className="rounded-md border border-line bg-surface px-2 py-1.5">
                <dt className="text-[11px] text-muted">{c.label}</dt>
                <dd className={`tabular font-mono text-base ${c.tone}`}>{c.value}</dd>
              </div>
            ))}
          </dl>
        )}
        <ul className="space-y-2">
          {dlq.fixes.map((f) => (
            <li key={f.fixId} className="rounded-md border border-line bg-surface px-2.5 py-2">
              <div className="flex flex-wrap items-center gap-2">
                <span className="font-mono text-xs text-zinc-400">{f.fixId}</span>
                <span className="font-mono text-xs text-zinc-200">{f.classification}</span>
                <Badge tone={FIX_TONE[f.fixType]}>{f.fixType}</Badge>
                <span className="ml-auto text-xs text-muted">
                  <span className="tabular">{f.messageCount}</span> sampled
                </span>
              </div>
              {REPLAYABLE.has(f.fixType) && (
                <p className="mt-1 text-xs text-muted">
                  Validated on the sample against the consumer schema:{" "}
                  <span
                    className={
                      f.validation.failed === 0
                        ? "tabular text-emerald-300"
                        : "tabular text-rose-300"
                    }
                  >
                    {f.validation.passed}/{f.validation.sampleSize}
                  </span>{" "}
                  pass
                </p>
              )}
              {f.transform.length > 0 && (
                <ul className="mt-1.5 space-y-0.5 font-mono text-xs text-zinc-300">
                  {f.transform.map((t, i) => (
                    <li key={i}>{op(t)}</li>
                  ))}
                </ul>
              )}
              <details className="mt-1 text-xs text-muted">
                <summary className="cursor-pointer select-none hover:text-zinc-300">
                  Error signature
                </summary>
                <code className="mt-1 block font-mono break-all whitespace-pre-wrap">
                  {f.errorSignature}
                </code>
              </details>
            </li>
          ))}
        </ul>
      </CardBody>
    </Card>
  );
}
