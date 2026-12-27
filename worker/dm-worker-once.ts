/**
 * One turn of the DM worker, for hosts that allow cron jobs but no always-on
 * process (e.g. Hostinger web hosting). Run it every minute:
 *
 *   npm run worker:once
 *
 * It sends whatever is due, then exits. Delayed jobs (paced sends, retries,
 * follow-ups) stay in Redis and are picked up by a later turn. An overlapping
 * turn sees the lock and leaves at once.
 */
import { randomUUID } from "node:crypto";
import os from "node:os";
import { createDMWorker } from "@/lib/queue/dm-worker";
import { getDMQueue, getRedisConnection } from "@/lib/queue/client";
import { recordWorkerHeartbeat } from "@/lib/ops/worker-health";
import { reconcileComments } from "@/lib/polling/comment-reconciler";
import { attachPendingNextReels } from "@/lib/automation/attach-next-reel";
import { prisma } from "@/lib/db/client";
import { drainQueue } from "@/lib/queue/drain";

const LOCK_KEY = "lock:worker:dm-once";
const POLL_KEY = "lock:worker:dm-once:poll";
const DAILY_KEY = "lock:worker:dm-once:daily";
const DAILY_ROUTES = ["refresh-tokens", "snapshot-followers"];
const LOCK_TTL_MS = 90_000;
const HEARTBEAT_INTERVAL_MS = 30_000;
// Stop taking new work well before the host kills the process.
const MAX_RUN_MS = Number(process.env.WORKER_ONCE_MAX_MS ?? 4 * 60_000);
// Each sweep wakes the database. Every 5 minutes, as in the always-on worker,
// would keep a scale-to-zero Postgres awake all month.
const POLL_INTERVAL_MS = Number(
  process.env.COMMENT_POLL_INTERVAL_MS ?? 30 * 60_000
);

const startedAt = new Date().toISOString();

async function poll() {
  try {
    await attachPendingNextReels();
    await reconcileComments();
  } catch (error) {
    console.error("[DM Worker] Comment reconciliation failed:", error);
  }
}

// The daily jobs scripts/cron.sh runs elsewhere. attach-next-reel is not here:
// poll() already covers it.
async function runDailyRoutes() {
  const secret = process.env.CRON_SECRET || process.env.NEXTAUTH_SECRET;
  for (const route of DAILY_ROUTES) {
    try {
      const response = await fetch(
        `${process.env.NEXTAUTH_URL}/api/cron/${route}`,
        {
          headers: { Authorization: `Bearer ${secret}` },
          signal: AbortSignal.timeout(60_000),
        }
      );
      console.log(`[DM Worker] Daily ${route}: ${response.status}`);
    } catch (error) {
      console.error(`[DM Worker] Daily ${route} failed:`, error);
    }
  }
}

async function main() {
  const redis = getRedisConnection();
  redis.on("error", (error) =>
    console.error("[DM Worker] Redis error:", error.message)
  );
  const token = randomUUID();
  if (!(await redis.set(LOCK_KEY, token, "PX", LOCK_TTL_MS, "NX"))) {
    console.log("[DM Worker] Another turn is still running");
    return;
  }

  const beat = async () => {
    try {
      await redis.pexpire(LOCK_KEY, LOCK_TTL_MS);
      await recordWorkerHeartbeat({
        pid: process.pid,
        hostname: os.hostname(),
        startedAt,
      });
    } catch (error) {
      console.error("[DM Worker] Heartbeat failed:", error);
    }
  };
  await beat();
  const heartbeatTimer = setInterval(() => void beat(), HEARTBEAT_INTERVAL_MS);

  try {
    if (await redis.set(POLL_KEY, "1", "PX", POLL_INTERVAL_MS, "NX")) {
      await poll();
    }
    const worker = createDMWorker();
    try {
      await drainQueue(getDMQueue(), MAX_RUN_MS);
    } finally {
      // Waits for jobs in flight, so no send is cut in half.
      await worker.close();
    }
    // After the queue, so the daily jobs never hold up a message.
    if (await redis.set(DAILY_KEY, "1", "EX", 24 * 60 * 60, "NX")) {
      await runDailyRoutes();
    }
  } finally {
    clearInterval(heartbeatTimer);
    if ((await redis.get(LOCK_KEY)) === token) await redis.del(LOCK_KEY);
  }
}

// A hung connection must not hold the slot until the host kills it.
setTimeout(() => {
  console.error("[DM Worker] Turn took too long, exiting");
  process.exit(1);
}, MAX_RUN_MS + 5 * 60_000).unref();

main()
  .then(() => prisma.$disconnect())
  .then(() => process.exit(0))
  .catch((error) => {
    console.error("[DM Worker] Turn failed:", error);
    process.exit(1);
  });
