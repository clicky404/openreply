/**
 * Serverless queue draining.
 *
 * The upstream deployment runs a long-lived BullMQ worker. On a free
 * serverless host there is no always-on process, so instead:
 * - webhooks trigger an immediate drain via Next.js after(), and
 * - an external cron (cron-job.org, every minute) calls the drain endpoint
 *   as a safety net for retries and delayed jobs becoming due.
 *
 * Each drain checks Redis first and returns without touching Postgres when
 * nothing is due, so a scale-to-zero database (Neon free) stays asleep.
 * Delayed jobs (follow-ups, follow rechecks, pacing slots) never block a
 * drain: they become "waiting" when due and the next drain picks them up.
 */

import { timingSafeEqual } from "node:crypto";
import os from "node:os";
import { Queue } from "bullmq";
import Redis from "ioredis";
import type { DmQueueJob } from "./client";

export interface QueueCounts {
  waiting: number;
  active: number;
  prioritized: number;
  delayed: number;
}

/** Jobs that can run right now. Delayed jobs are deliberately excluded. */
export function dueJobCount(counts: QueueCounts): number {
  return counts.waiting + counts.active + counts.prioritized;
}

/** Timing-safe check of `Authorization: Bearer <CRON_SECRET>`. */
export function isCronAuthorized(
  authorizationHeader: string | null,
  cronSecret: string | undefined
): boolean {
  if (!cronSecret || !authorizationHeader) return false;
  const expected = Buffer.from(`Bearer ${cronSecret}`);
  const actual = Buffer.from(authorizationHeader);
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}

export interface DrainDeps {
  getCounts: () => Promise<QueueCounts>;
  startWorker: () => Promise<void> | void;
  closeWorker: () => Promise<void>;
  budgetMs: number;
  pollMs?: number;
  now?: () => number;
  sleep?: (ms: number) => Promise<void>;
}

export interface DrainResult {
  startedWorker: boolean;
  drained: boolean;
  timedOut: boolean;
  counts: QueueCounts;
}

/**
 * Start a worker only when due jobs exist, then poll until waiting+active
 * reaches zero or the budget runs out. The worker is always closed.
 */
export async function drainDueJobs(deps: DrainDeps): Promise<DrainResult> {
  const now = deps.now ?? Date.now;
  const sleep =
    deps.sleep ?? ((ms: number) => new Promise((r) => setTimeout(r, ms)));
  const pollMs = deps.pollMs ?? 250;
  const deadline = now() + deps.budgetMs;

  let counts = await deps.getCounts();
  if (dueJobCount(counts) === 0) {
    return { startedWorker: false, drained: true, timedOut: false, counts };
  }

  await deps.startWorker();
  try {
    while (dueJobCount(counts) > 0) {
      if (now() >= deadline) {
        return { startedWorker: true, drained: false, timedOut: true, counts };
      }
      await sleep(Math.min(pollMs, Math.max(0, deadline - now())));
      counts = await deps.getCounts();
    }
    return { startedWorker: true, drained: true, timedOut: false, counts };
  } finally {
    await deps.closeWorker();
  }
}

const SWEEP_GATE_KEY = "cron:drain:sweep-gate";
const SWEEP_INTERVAL_SECONDS = 300;

export interface DrainOnceResult extends DrainResult {
  sweepRan: boolean;
}

/**
 * One serverless drain: heartbeat, optional 5-minute-gated missed-comment
 * sweep, then process due DM jobs within the budget. Redis connections are
 * created fresh (separate ones for queue checks vs the blocking worker) and
 * quit before returning so warm instances do not leak connections against
 * small free-tier Redis connection caps.
 */
export async function drainQueueOnce(options?: {
  budgetMs?: number;
  sweep?: boolean;
}): Promise<DrainOnceResult> {
  const budgetMs = options?.budgetMs ?? 25_000;
  const deadline = Date.now() + budgetMs;
  const redisUrl = process.env.REDIS_URL;
  if (!redisUrl) throw new Error("REDIS_URL environment variable is required");

  const checkConnection = new Redis(redisUrl, { maxRetriesPerRequest: null });
  const queue = new Queue<DmQueueJob>("dm-processing", {
    connection: checkConnection,
  });
  let workerConnection: Redis | null = null;
  let sweepRan = false;

  const getCounts = async (): Promise<QueueCounts> => {
    const counts = await queue.getJobCounts(
      "waiting",
      "active",
      "prioritized",
      "delayed"
    );
    return {
      waiting: counts.waiting ?? 0,
      active: counts.active ?? 0,
      prioritized: counts.prioritized ?? 0,
      delayed: counts.delayed ?? 0,
    };
  };

  try {
    const { recordWorkerHeartbeat } = await import("@/lib/ops/worker-health");
    await recordWorkerHeartbeat(
      {
        pid: process.pid,
        hostname: os.hostname(),
        startedAt: new Date().toISOString(),
      },
      checkConnection
    ).catch(() => {});

    if (options?.sweep !== false) {
      const acquired = await checkConnection.set(
        SWEEP_GATE_KEY,
        new Date().toISOString(),
        "EX",
        SWEEP_INTERVAL_SECONDS,
        "NX"
      );
      if (acquired === "OK") {
        sweepRan = true;
        const [{ attachPendingNextReels }, { reconcileComments }] =
          await Promise.all([
            import("@/lib/automation/attach-next-reel"),
            import("@/lib/polling/comment-reconciler"),
          ]);
        await attachPendingNextReels().catch((error) =>
          console.error("[Drain] Next-reel attachment failed:", error)
        );
        await reconcileComments().catch((error) =>
          console.error("[Drain] Comment reconciliation failed:", error)
        );
        // Self-heal webhook subscriptions: accounts connected before
        // messaging_postbacks was added to subscribed_fields never receive
        // follow-gate button taps, and Meta may block the reconnect dialog
        // needed to fix it manually. Re-subscribing is idempotent and cheap
        // (one call per connected account, every 5 minutes).
        await resubscribeWebhookAccounts().catch((error) =>
          console.error("[Drain] Webhook re-subscription failed:", error)
        );
      }
    }

    let worker: { close: () => Promise<void> } | null = null;
    const result = await drainDueJobs({
      getCounts,
      budgetMs: Math.max(3_000, deadline - Date.now()),
      startWorker: async () => {
        const { createDMWorker } = await import("./dm-worker");
        workerConnection = new Redis(redisUrl, {
          maxRetriesPerRequest: null,
        });
        worker = createDMWorker(workerConnection);
      },
      closeWorker: async () => {
        await worker?.close().catch(() => {});
      },
    });

    return { ...result, sweepRan };
  } finally {
    await queue.close().catch(() => {});
    await checkConnection.quit().catch(() => checkConnection.disconnect());
    if (workerConnection) {
      const conn: Redis = workerConnection;
      await conn.quit().catch(() => conn.disconnect());
    }
  }
}

async function resubscribeWebhookAccounts(): Promise<void> {
  const [{ prisma }, { decryptToken }, { subscribeInstagramAccountToWebhooks }] =
    await Promise.all([
      import("@/lib/db/client"),
      import("@/lib/meta/oauth"),
      import("@/lib/meta/client"),
    ]);
  const accounts = await prisma.instagramAccount.findMany({
    where: { provider: "META" },
    select: { instagramId: true, accessToken: true, metaLogin: true },
  });
  for (const account of accounts) {
    try {
      await subscribeInstagramAccountToWebhooks(account.instagramId, {
        accessToken: decryptToken(account.accessToken),
        unifiedLogin: account.metaLogin === "UNIFIED",
      });
    } catch (error) {
      console.error(
        `[Drain] Re-subscribe failed for ${account.instagramId}:`,
        error
      );
    }
  }
}
