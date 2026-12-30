import { describe, expect, it, vi } from "vitest";
import {
  drainDueJobs,
  dueJobCount,
  isCronAuthorized,
  type QueueCounts,
} from "../lib/queue/drain";

const counts = (partial: Partial<QueueCounts>): QueueCounts => ({
  waiting: 0,
  active: 0,
  prioritized: 0,
  delayed: 0,
  ...partial,
});

describe("dueJobCount", () => {
  it("counts waiting, active and prioritized jobs", () => {
    expect(dueJobCount(counts({ waiting: 2, active: 1, prioritized: 3 }))).toBe(6);
  });

  it("ignores delayed jobs so follow-ups never block a drain", () => {
    expect(dueJobCount(counts({ delayed: 50 }))).toBe(0);
  });
});

describe("isCronAuthorized", () => {
  it("accepts the exact bearer secret", () => {
    expect(isCronAuthorized("Bearer s3cret", "s3cret")).toBe(true);
  });

  it("rejects wrong, missing, or unconfigured secrets", () => {
    expect(isCronAuthorized("Bearer wrong", "s3cret")).toBe(false);
    expect(isCronAuthorized(null, "s3cret")).toBe(false);
    expect(isCronAuthorized("Bearer s3cret", undefined)).toBe(false);
    expect(isCronAuthorized("Bearer ", "")).toBe(false);
  });
});

describe("drainDueJobs", () => {
  it("does not start a worker when only delayed jobs exist", async () => {
    const startWorker = vi.fn();
    const result = await drainDueJobs({
      getCounts: async () => counts({ delayed: 5 }),
      startWorker,
      closeWorker: async () => {},
      budgetMs: 1_000,
    });
    expect(startWorker).not.toHaveBeenCalled();
    expect(result).toMatchObject({ startedWorker: false, drained: true });
  });

  it("starts the worker and polls until due jobs reach zero", async () => {
    const sequence = [
      counts({ waiting: 2, delayed: 1 }),
      counts({ active: 1, delayed: 1 }),
      counts({ delayed: 1 }),
    ];
    let index = 0;
    const closeWorker = vi.fn(async () => {});
    const result = await drainDueJobs({
      getCounts: async () => sequence[Math.min(index++, sequence.length - 1)],
      startWorker: vi.fn(),
      closeWorker,
      budgetMs: 5_000,
      pollMs: 1,
    });
    expect(result).toMatchObject({ startedWorker: true, drained: true, timedOut: false });
    expect(closeWorker).toHaveBeenCalledOnce();
  });

  it("stops at the budget and still closes the worker", async () => {
    let clock = 0;
    const closeWorker = vi.fn(async () => {});
    const result = await drainDueJobs({
      getCounts: async () => counts({ waiting: 1 }),
      startWorker: vi.fn(),
      closeWorker,
      budgetMs: 100,
      pollMs: 60,
      now: () => clock,
      sleep: async (ms) => {
        clock += ms;
      },
    });
    expect(result).toMatchObject({ startedWorker: true, drained: false, timedOut: true });
    expect(closeWorker).toHaveBeenCalledOnce();
  });
});
