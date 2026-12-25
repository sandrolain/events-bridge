import type { ReactNode } from "react";
import { MantineProvider } from "@mantine/core";
import { renderToStaticMarkup } from "react-dom/server";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { Run } from "../types";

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

import { Dashboard } from "./Dashboard";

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
