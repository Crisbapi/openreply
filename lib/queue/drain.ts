interface QueueState {
  getJobCounts(...types: string[]): Promise<Record<string, number>>;
  getDelayed(
    start?: number,
    end?: number
  ): Promise<({ timestamp: number; delay: number } | undefined)[]>;
}

const CHECK_INTERVAL_MS = 1_000;
// A delayed job due this soon is waited for instead of left to the next turn:
// follow re-checks run after 20 and 40 seconds.
const WAIT_FOR_DELAYED_MS = 25_000;

/**
 * Resolve once the queue has nothing left to do for now, or after maxMs.
 * Needs two idle readings in a row, because a job is briefly in no list
 * while it moves from one to the next.
 */
export async function drainQueue(
  queue: QueueState,
  maxMs: number,
  intervalMs = CHECK_INTERVAL_MS
): Promise<void> {
  const deadline = Date.now() + maxMs;
  let idle = 0;
  while (Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
    const counts = await queue.getJobCounts("waiting", "prioritized", "active");
    const busy = Object.values(counts).some((count) => count > 0);
    // Delayed jobs are ordered by due time, so the first is the next one.
    const [next] = busy ? [] : await queue.getDelayed(0, 0);
    const dueSoon =
      next && next.timestamp + next.delay - Date.now() <= WAIT_FOR_DELAYED_MS;
    idle = busy || dueSoon ? 0 : idle + 1;
    if (idle >= 2) return;
  }
}
