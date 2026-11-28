export const dynamic = "force-dynamic";

/** Readiness: Phase 4 adds Postgres and Kafka checks here. */
export function GET(): Response {
  return Response.json({ status: "ready", service: "console" });
}
