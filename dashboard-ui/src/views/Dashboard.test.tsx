import type { ReactNode } from "react";
import { MantineProvider } from "@mantine/core";
import { renderToStaticMarkup } from "react-dom/server";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { MetricSample, Run } from "../types";

const { mockUseQuery } = vi.hoisted(() => ({ mockUseQuery: vi.fn() }));

vi.mock("@tanstack/react-query", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@tanstack/react-query")>();
  return { ...actual, useQuery: mockUseQuery };
});
vi.mock("../components/Shell", () => ({
  Shell: ({ children }: { children: ReactNode }) => children,
}));
vi.mock("@tanstack/react-router", () => ({
  Link: ({ children, to }: { children: ReactNode; to: string }) => <a href={to}>{children}</a>,
}));

import { Dashboard, deriveBrokerSummary } from "./Dashboard";

const metricSample = (overrides: Partial<MetricSample> = {}): MetricSample => ({
  at: "2026-12-27T10:00:00Z",
  admitted: 0,
  pipelineOutcomes: {},
  runners: {},
  publications: {},
  settlements: {},
  heapAllocBytes: 0,
  processRssBytes: 0,
  rssAvailable: false,
  ...overrides,
  eventEmits: overrides.eventEmits ?? {},
  brokerQueues: overrides.brokerQueues ?? null,
  brokerCommits: overrides.brokerCommits ?? 0,
  brokerCommitErrors: overrides.brokerCommitErrors ?? 0,
  brokerCheckpointFailures: overrides.brokerCheckpointFailures ?? 0,
});

function renderDashboard(samples: MetricSample[]) {
  mockUseQuery
    .mockReset()
    .mockReturnValueOnce({ data: { samples }, isLoading: false })
    .mockReturnValueOnce({ data: { runs, total: runs.length }, isLoading: false })
    .mockReturnValueOnce({ data: [] })
    .mockReturnValueOnce({ data: [], isLoading: false });
  return renderToStaticMarkup(
    <MantineProvider>
      <Dashboard />
    </MantineProvider>,
  );
}

const runs: Run[] = [
  {
    id: "running-run",
    pipeline: "",
    startedAt: new Date(Date.now() - 65_000).toISOString(),
    repositoryUrl: "https://example.test/repo",
    commit: "running12345",
    outcome: "running",
    publication: "unknown",
    stages: [
      { kind: "source", type: "git" },
      { kind: "runner", index: 0, type: "docker" },
      { kind: "runner", index: 1, type: "http" },
    ],
    logBytes: 0,
    truncated: false,
  },
  {
    id: "completed-run",
    pipeline: "",
    startedAt: "2026-01-01T10:00:00Z",
    finishedAt: "2026-01-01T10:02:05Z",
    repositoryUrl: "https://example.test/repo",
    commit: "completed12345",
    outcome: "succeeded",
    publication: "succeeded",
    stages: [
      { kind: "source", type: "git" },
      { kind: "runner", index: 0, type: "docker" },
    ],
    logBytes: 0,
    truncated: false,
  },
  {
    id: "legacy-run",
    pipeline: "",
    startedAt: "2026-01-01T10:00:00Z",
    finishedAt: "2026-01-01T10:00:03Z",
    outcome: "succeeded",
    publication: "unknown",
    stages: [],
    logBytes: 0,
    truncated: false,
  },
];

describe("Dashboard recent executions", () => {
  beforeEach(() => {
    mockUseQuery
      .mockReset()
      .mockReturnValueOnce({ data: { samples: [] }, isLoading: false })
      .mockReturnValueOnce({ data: { runs, total: runs.length }, isLoading: false })
      .mockReturnValueOnce({ data: [] })
      .mockReturnValueOnce({ data: [], isLoading: false });
  });

  it("shows run duration and the ordered stage chain, omits Publication, and handles legacy runs", () => {
    const markup = renderToStaticMarkup(
      <MantineProvider>
        <Dashboard />
      </MantineProvider>,
    );

    expect(markup).toContain("Duration");
    expect(markup).toContain("Pipeline");
    expect(markup).toContain("2m 5s");
    expect(markup).toContain('aria-label="Pipeline stages: git, docker, http"');
    expect(markup).toContain(">git</span>");
    expect(markup).toContain(">docker</span>");
    expect(markup).toContain(">http</span>");
    expect(markup).toContain('aria-label="Pipeline stages unavailable"');
    expect(markup).not.toContain("Publication");
    expect(markup).not.toContain("Pipeline status");
  });

  it("shows named pipeline state and restart counts while keeping legacy pipeline labels hidden", () => {
    mockUseQuery
      .mockReset()
      .mockReturnValueOnce({ data: { samples: [] }, isLoading: false })
      .mockReturnValueOnce({ data: { runs, total: runs.length }, isLoading: false })
      .mockReturnValueOnce({
        data: [
          { pipeline: "deploy", state: "running", restarts: 2 },
          { pipeline: "checks", state: "stopped", restarts: 0 },
        ],
      })
      .mockReturnValueOnce({ data: [], isLoading: false });
    const markup = renderToStaticMarkup(
      <MantineProvider>
        <Dashboard />
      </MantineProvider>,
    );

    expect(markup).toContain("Pipeline status");
    expect(markup).toContain("deploy");
    expect(markup).toContain("stopped");
    expect(markup).toContain("Restarts");
    expect(markup).toContain("2");
    expect(markup).toContain("Stages");
  });
});

describe("Dashboard derived broker events", () => {
  it("shows broker queues and links non-zero dead counts", () => {
    const markup = renderDashboard([
      metricSample({
        eventEmits: { stored: 3, failed: 1 },
        brokerQueues: { "alpha/orders": { pending: 2, delayed: 1, dead: 4 } },
        brokerCommitErrors: 2,
        brokerCheckpointFailures: 1,
      }),
    ]);

    expect(markup).toContain("Derived events");
    expect(markup).toContain("alpha · orders");
    expect(markup).toContain('href="/dead-events"');
    expect(markup).toContain("Events stored");
    expect(markup).toContain("Commit errors");
    expect(markup).toContain("Checkpoint failures");
  });

  it("hides the panel when no sample contains broker data", () => {
    const markup = renderDashboard([metricSample({ brokerQueues: undefined })]);
    expect(markup).not.toContain("Derived events");
  });

  it("uses the latest sample with broker queues and sums interval event emits", () => {
    const summary = deriveBrokerSummary([
      metricSample({
        eventEmits: { stored: 2, failed: 1 },
        brokerQueues: { "alpha/orders": { pending: 2, delayed: 0, dead: 0 } },
        brokerCommitErrors: 2,
        brokerCheckpointFailures: 3,
      }),
      metricSample({
        eventEmits: { stored: 5, failed: 2 },
        brokerQueues: undefined,
        brokerCommitErrors: 0,
      }),
    ]);

    expect(summary).toMatchObject({ stored: 7, failed: 3, commitErrors: 2, checkpointFailures: 3 });
    expect(summary?.queues).toEqual([
      { key: "alpha/orders", pipeline: "alpha", topic: "orders", pending: 2, delayed: 0, dead: 0 },
    ]);
  });

  it("filters queue keys by pipeline", () => {
    const summary = deriveBrokerSummary(
      [
        metricSample({ pipeline: "alpha", eventEmits: { stored: 4 } }),
        metricSample({ pipeline: "beta", eventEmits: { stored: 6, failed: 1 } }),
        metricSample({
          brokerQueues: {
            "alpha/orders": { pending: 1, delayed: 0, dead: 0 },
            "beta/jobs": { pending: 2, delayed: 1, dead: 0 },
          },
        }),
      ],
      "beta",
    );

    expect(summary?.queues.map((queue) => queue.key)).toEqual(["beta/jobs"]);
    expect(summary?.filterUnavailable).toBe(false);
    expect(summary).toMatchObject({ stored: 6, failed: 1 });
  });
});
