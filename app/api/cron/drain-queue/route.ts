import { NextRequest, NextResponse } from "next/server";
import { drainQueueOnce, isCronAuthorized } from "@/lib/queue/drain";

/**
 * Serverless replacement for the always-on DM worker.
 *
 * An external cron (cron-job.org) calls this every minute with
 * `Authorization: Bearer <CRON_SECRET>`. It drains due DM jobs and, at most
 * every five minutes, runs the missed-comment sweep. When nothing is due it
 * returns after a Redis check only, without waking Postgres.
 */

export const dynamic = "force-dynamic";
export const maxDuration = 60;

async function handle(request: NextRequest) {
  if (!isCronAuthorized(request.headers.get("authorization"), process.env.CRON_SECRET)) {
    return NextResponse.json(
      { success: false, error: "Unauthorized" },
      { status: 401 }
    );
  }

  try {
    // 25s budget: cron-job.org times out at 30s.
    const result = await drainQueueOnce({ budgetMs: 25_000, sweep: true });
    return NextResponse.json({ success: true, data: result });
  } catch (error) {
    console.error("[Drain] Queue drain failed:", error);
    return NextResponse.json(
      { success: false, error: "Queue drain failed" },
      { status: 500 }
    );
  }
}

export async function GET(request: NextRequest) {
  return handle(request);
}

export async function POST(request: NextRequest) {
  return handle(request);
}
