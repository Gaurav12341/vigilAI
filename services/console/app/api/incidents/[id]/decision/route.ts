import { NextResponse } from "next/server";
import { DecisionRequestSchema } from "@/lib/api-types";
import { ensureSchema, pool } from "@/lib/server/db";
import { recordDecision } from "@/lib/server/decisions";
import { getIncident } from "@/lib/server/orchestrator";

export const dynamic = "force-dynamic";

/** Human approval/rejection: audit row + ApprovalDecision via the console outbox (→ vigil.decisions.v1). */
export async function POST(
  req: Request,
  { params }: { params: Promise<{ id: string }> },
): Promise<NextResponse> {
  const { id } = await params;
  const body = DecisionRequestSchema.safeParse(await req.json().catch(() => null));
  if (!body.success) {
    return NextResponse.json(
      { error: body.error.issues.map((i) => `${i.path.join(".")}: ${i.message}`).join("; ") },
      { status: 400 },
    );
  }
  try {
    await ensureSchema();
    const result = await recordDecision(pool(), await getIncident(id), body.data);
    return result.ok
      ? NextResponse.json({ eventId: result.eventId, decision: result.decision }, { status: 202 })
      : NextResponse.json({ error: result.error }, { status: result.status });
  } catch (err) {
    return NextResponse.json({ error: String(err) }, { status: 502 });
  }
}
