import { NextRequest, NextResponse } from "next/server";
import { drainQueue } from "@/lib/queue/serverless-drain";

// Called every few minutes by GitHub Actions (.github/workflows/worker-cron.yml).
// Replaces the always-on worker when OpenReply runs only on Vercel.
export const maxDuration = 60;

export async function GET(request: NextRequest) {
  const authHeader = request.headers.get("authorization");
  const cronSecret = process.env.CRON_SECRET || process.env.NEXTAUTH_SECRET;

  if (!cronSecret || authHeader !== `Bearer ${cronSecret}`) {
    return NextResponse.json(
      { success: false, error: "Unauthorized" },
      { status: 401 }
    );
  }

  const result = await drainQueue({ durationMs: 45_000, poll: true, force: true });
  return NextResponse.json({ success: true, data: result });
}
