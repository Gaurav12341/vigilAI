import { IncidentList } from "@/components/incident-list";
import { listIncidents } from "@/lib/server/orchestrator";
import type { IncidentSummary } from "@/lib/api-types";

export const dynamic = "force-dynamic";
export const metadata = { title: "Incidents" };

export default async function IncidentsPage() {
  let incidents: IncidentSummary[] = [];
  let error: string | null = null;
  try {
    incidents = await listIncidents();
  } catch (err) {
    error = `The orchestrator is not reachable (${String(err)}).`;
  }
  return <IncidentList initial={incidents} initialError={error} />;
}
