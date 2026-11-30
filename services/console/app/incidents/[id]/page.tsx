import { notFound } from "next/navigation";
import { IncidentView } from "@/components/incident-view";
import { getIncident } from "@/lib/server/orchestrator";

export const dynamic = "force-dynamic";

export async function generateMetadata({ params }: { params: Promise<{ id: string }> }) {
  return { title: (await params).id };
}

export default async function IncidentPage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  const incident = await getIncident(id);
  if (!incident) notFound();
  return (
    <IncidentView
      initial={incident}
      grafanaUrl={process.env.GRAFANA_URL ?? "http://localhost:3000"}
    />
  );
}
