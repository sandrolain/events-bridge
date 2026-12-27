import { describe, expect, it } from "vitest";
import { aggregateRunners } from "./aggregate";
import type { MetricSample } from "./types";

const sample = (
  calls: number,
  durationTotalMs: number,
  durationMaxMs: number,
  inFlight: number,
): MetricSample => ({
  at: "2026-12-07T10:00:00Z",
  admitted: 0,
  pipelineOutcomes: {},
  runners: {
    "0:docker": {
      calls,
      durationCount: calls,
      durationTotalMs,
      durationMaxMs,
      inFlight,
      outcomes: {},
    },
  },
  publications: {},
  eventEmits: {},
  brokerQueues: null,
  brokerCommits: 0,
  brokerCommitErrors: 0,
  brokerCheckpointFailures: 0,
  settlements: {},
  heapAllocBytes: 0,
  processRssBytes: 0,
  rssAvailable: false,
});

describe("aggregateRunners", () => {
  it("sums calls and duration while retaining peak latency and the latest concurrency gauge", () => {
    const result = aggregateRunners([sample(2, 80, 60, 1), sample(1, 50, 50, 3)]).get("0:docker");
    expect(result).toEqual({ calls: 3, durationMs: 130, maxMs: 60, inFlight: 3 });
  });

  it("returns an empty set before any runner samples arrive", () => {
    expect(aggregateRunners([]).size).toBe(0);
  });
});
