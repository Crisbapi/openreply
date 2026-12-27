import { describe, expect, it, vi } from "vitest";
import { drainQueue } from "@/lib/queue/drain";

function queue(active: number[], delayInMs?: number) {
  return {
    getJobCounts: vi.fn(async () => ({ active: active.shift() ?? 0 })),
    getDelayed: vi.fn(async () =>
      delayInMs === undefined ? [] : [{ timestamp: Date.now(), delay: delayInMs }]
    ),
  };
}

describe("drainQueue", () => {
  it("waits for active jobs and two idle readings", async () => {
    const q = queue([1, 1, 0, 1]);
    await drainQueue(q, 1000, 1);
    expect(q.getJobCounts).toHaveBeenCalledTimes(6);
  });
  it("leaves jobs that are due much later", async () => {
    const q = queue([], 5 * 60_000);
    await drainQueue(q, 1000, 1);
    expect(q.getJobCounts).toHaveBeenCalledTimes(2);
  });
  it("waits for jobs due soon, up to the time limit", async () => {
    const q = queue([], 5_000);
    const start = Date.now();
    await drainQueue(q, 50, 1);
    expect(Date.now() - start).toBeGreaterThanOrEqual(45);
  });
});
