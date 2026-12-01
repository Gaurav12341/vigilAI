"use client";

import { ArrowLeft, ExternalLink } from "lucide-react";
import Link from "next/link";
import { useCallback, useEffect, useRef, useState } from "react";
import { DlqCard } from "@/components/dlq-card";
import { ActionCard, AuditCard, DiagnosisCard } from "@/components/incident-cards";
import { ProposalCard } from "@/components/proposal-card";
import { StateBadge } from "@/components/state-badge";
import { StateRail } from "@/components/state-rail";
import { Timeline } from "@/components/timeline";
import { LiveIndicator, useEventStream } from "@/components/use-event-stream";
import { IncidentDetailSchema, type IncidentDetail } from "@/lib/api-types";
import { age, traceUrl } from "@/lib/utils";

export function IncidentView({
  initial,
  grafanaUrl,
}: {
  initial: IncidentDetail;
  grafanaUrl: string;
}) {
  const [detail, setDetail] = useState(initial);
  const id = initial.incident.incidentId;

  const refresh = useCallback(async () => {
    const res = await fetch(`/api/incidents/${encodeURIComponent(id)}`, { cache: "no-store" });
    if (res.ok) setDetail(IncidentDetailSchema.parse(await res.json()));
  }, [id]);

  const pending = useRef<ReturnType<typeof setTimeout> | null>(null);
  const schedule = useCallback(() => {
    if (pending.current) return;
    pending.current = setTimeout(() => {
      pending.current = null;
      void refresh();
    }, 250);
  }, [refresh]);
  const connected = useEventStream(schedule, id);

  // Safety net while the stream reconnects: poll slowly until it is back.
  useEffect(() => {
    if (connected) return;
    const t = setInterval(() => void refresh(), 5000);
    return () => clearInterval(t);
  }, [connected, refresh]);

  const { incident } = detail;
  return (
    <div className="space-y-6">
      <div className="space-y-3">
        <Link
          href="/"
          className="inline-flex items-center gap-1.5 text-sm text-muted transition-colors duration-150 hover:text-zinc-200"
        >
          <ArrowLeft className="size-3.5" aria-hidden /> Incidents
        </Link>
        <div className="flex flex-wrap items-start justify-between gap-4">
          <div className="space-y-1.5">
            <div className="flex flex-wrap items-center gap-3">
              <h1 className="text-xl font-semibold tracking-tight">{detail.alert.name}</h1>
              <StateBadge key={incident.state} state={incident.state} className="flash" />
            </div>
            <p className="text-sm text-muted">
              <span className="font-mono">{incident.incidentId}</span> · opened{" "}
              {age(incident.createdAt)} ago · {incident.stepsUsed} steps ·{" "}
              <span className="tabular">{incident.llmTokensUsed.toLocaleString("en-US")}</span> LLM
              tokens
            </p>
          </div>
          <div className="flex items-center gap-4">
            <LiveIndicator connected={connected} />
            {detail.traceId && (
              <a
                href={traceUrl(grafanaUrl, detail.traceId)}
                target="_blank"
                rel="noreferrer"
                className="pressable inline-flex h-8 items-center gap-1.5 rounded-md border border-line px-3 text-sm text-zinc-200 hover:border-zinc-500"
              >
                View trace <ExternalLink className="size-3.5" aria-hidden />
              </a>
            )}
          </div>
        </div>
        {detail.escalationReason && (
          <p className="rounded-md border border-orange-500/30 bg-orange-500/5 px-3 py-2 text-sm text-orange-200">
            Escalated: {detail.escalationReason}
          </p>
        )}
      </div>

      <StateRail transitions={detail.transitions} />

      <div className="grid gap-6 lg:grid-cols-[minmax(0,1fr)_400px]">
        <Timeline steps={detail.steps} />
        <div className="space-y-6">
          {detail.proposal && <ProposalCard detail={detail} onDecided={refresh} />}
          {detail.action && <ActionCard action={detail.action} />}
          {detail.dlq && <DlqCard dlq={detail.dlq} />}
          {detail.diagnosis && <DiagnosisCard diagnosis={detail.diagnosis} />}
          {detail.audit.length > 0 && <AuditCard audit={detail.audit} />}
        </div>
      </div>
    </div>
  );
}
