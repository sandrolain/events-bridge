import type { ReactNode } from "react";
import { MantineProvider } from "@mantine/core";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";
import type { Run } from "../types";
import { PipelineTimeline } from "./PipelineTimeline";

const run: Run = {
  id: "run-1",
  pipeline: "",
  startedAt: "2026-12-11T09:00:00Z",
  outcome: "succeeded",
  publication: "unknown",
  stages: [
    { kind: "source", type: "git" },
    { kind: "runner", index: 0, type: "docker" },
    { kind: "runner", index: 1, type: "http" },
  ],
  attempts: [
    {
      runnerIndex: 0,
      runnerType: "docker",
      number: 1,
      startedAt: "",
      durationMs: 20,
      outcome: "failed",
    },
    {
      runnerIndex: 0,
      runnerType: "docker",
      number: 2,
      startedAt: "",
      durationMs: 42,
      outcome: "succeeded",
    },
  ],
  logBytes: 0,
  truncated: false,
};

function render(child: ReactNode) {
  return renderToStaticMarkup(<MantineProvider>{child}</MantineProvider>);
}

describe("PipelineTimeline", () => {
  it("shows a completed source and the latest runner attempt state and duration", () => {
    const markup = render(<PipelineTimeline run={run} />);

    expect(markup).toContain("source · completed");
    expect(markup).toContain("runner · succeeded · 42 ms");
    expect(markup).not.toContain("runner · failed · 20 ms");
    expect(markup).toContain("runner · unknown");
  });

  it("marks an in-progress source active and untouched runners waiting", () => {
    const markup = render(<PipelineTimeline run={{ ...run, outcome: "running", attempts: [] }} />);

    expect(markup).toContain("source · active");
    expect(markup).toContain("runner · waiting");
  });

  it("marks the source completed when a running pipeline has runner attempts", () => {
    const markup = render(<PipelineTimeline run={{ ...run, outcome: "running" }} />);

    expect(markup).toContain("source · completed");
  });

  it("makes attempt-suffixed runner streams selectable", () => {
    const markup = render(
      <PipelineTimeline
        run={run}
        streams={["slog:source-git-0", "slog:runner-0-docker:attempt-1"]}
        onSelectStream={() => {}}
      />,
    );

    expect(markup).toContain('aria-label="Filter logs by runner docker"');
  });
});
