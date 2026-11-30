import { NextResponse } from "next/server";
import { listIncidents } from "@/lib/server/orchestrator";

export const dynamic = "force-dynamic";

export async function GET(): Promise<NextResponse> {
  try {
    return NextResponse.json(await listIncidents());
  } catch (err) {
    return NextResponse.json({ error: String(err) }, { status: 502 });
  }
}
