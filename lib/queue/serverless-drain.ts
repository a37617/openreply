/**
 * Serverless worker mode (Vercel only, no always-on worker).
 *
 * Instead of a long-running `npm run worker` process, the DM queue is drained
 * in short bursts:
 *   - right after each Instagram webhook (via `after()` in the webhook route),
 *     so replies go out within seconds;
 *   - every few minutes by an external scheduler (GitHub Actions calling
 *     /api/worker/drain), which also runs the comment polling reconciler and
 *     picks up delayed jobs (follow re-checks, follow-ups, retries).
 *
 * A short Redis lock keeps parallel webhooks from each opening their own
 * worker; whichever drain is active picks up the new jobs.
 */

import os from "node:os";
import { createDMWorker } from "@/lib/queue/dm-worker";
import { getRedisConnection } from "@/lib/queue/client";
import { recordWorkerHeartbeat } from "@/lib/ops/worker-health";
import { reconcileComments } from "@/lib/polling/comment-reconciler";
import { attachPendingNextReels } from "@/lib/automation/attach-next-reel";

const LOCK_KEY = "openreply:serverless-drain-lock";

export interface DrainResult {
  ran: boolean;
  completed: number;
  failed: number;
  polled: boolean;
  durationMs: number;
}

function sleep(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export async function drainQueue(options: {
  durationMs: number;
  poll?: boolean;
  force?: boolean;
}): Promise<DrainResult> {
  const startedAt = Date.now();
  const redis = getRedisConnection();

  // Lock expires a bit before this drain ends, so a webhook arriving in the
  // last seconds starts a fresh drain instead of waiting for the next cron.
  const lockSeconds = Math.max(5, Math.floor(options.durationMs / 1000) - 10);
  const gotLock = await redis.set(LOCK_KEY, String(startedAt), "EX", lockSeconds, "NX");
  if (!gotLock && !options.force) {
    return { ran: false, completed: 0, failed: 0, polled: false, durationMs: 0 };
  }

  try {
    await recordWorkerHeartbeat({
      pid: process.pid,
      hostname: os.hostname(),
      startedAt: new Date(startedAt).toISOString(),
    });
  } catch (error) {
    console.error("[Serverless drain] Heartbeat failed:", error);
  }

  let completed = 0;
  let failed = 0;
  const worker = createDMWorker();
  worker.on("completed", () => completed++);
  worker.on("failed", () => failed++);

  let polled = false;
  if (options.poll) {
    try {
      await attachPendingNextReels();
      await reconcileComments();
      polled = true;
    } catch (error) {
      console.error("[Serverless drain] Comment reconciliation failed:", error);
    }
  }

  const remaining = options.durationMs - (Date.now() - startedAt);
  if (remaining > 0) await sleep(remaining);

  // close() waits for jobs already running to finish.
  await worker.close();

  return {
    ran: true,
    completed,
    failed,
    polled,
    durationMs: Date.now() - startedAt,
  };
}
