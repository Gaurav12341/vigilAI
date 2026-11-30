import { NextResponse } from "next/server";
import { getIncident } from "@/lib/server/orchestrator";

export const dynamic = "force-dynamic";

export async function GET(
  _req: Request,
  { params }: { params: Promise<{ id: string }> },
): Promise<NextResponse> {
  const { id } = await params;
  try {
    const incident = await getIncident(id);
    return incident
      ? NextResponse.json(incident)
      : NextResponse.json({ error: "not found" }, { status: 404 });
  } catch (err) {
    return NextResponse.json({ error: String(err) }, { status: 502 });
  }
}
