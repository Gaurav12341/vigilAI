import { z } from "zod";
import {
  IncidentDetailSchema,
  IncidentSummarySchema,
  type IncidentDetail,
  type IncidentSummary,
} from "../api-types";
import { config } from "./config";

export class OrchestratorError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message);
  }
}

async function get(path: string): Promise<unknown> {
  const res = await fetch(new URL(path, config().orchestratorUrl), {
    cache: "no-store",
    signal: AbortSignal.timeout(5000),
  });
  if (!res.ok) {
    throw new OrchestratorError(`orchestrator ${path} → ${res.status}`, res.status);
  }
  return res.json();
}

export async function listIncidents(limit = 100): Promise<IncidentSummary[]> {
  return z.array(IncidentSummarySchema).parse(await get(`/incidents?limit=${limit}`));
}

export async function getIncident(id: string): Promise<IncidentDetail | null> {
  try {
    return IncidentDetailSchema.parse(await get(`/incidents/${encodeURIComponent(id)}`));
  } catch (err) {
    if (err instanceof OrchestratorError && err.status === 404) {
      return null;
    }
    throw err;
  }
}
