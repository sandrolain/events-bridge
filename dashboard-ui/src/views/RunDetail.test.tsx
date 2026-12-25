import type { ReactNode } from "react";
import { MantineProvider } from "@mantine/core";
import { renderToStaticMarkup } from "react-dom/server";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { Run } from "../types";

const { mockUseQuery, mockUseParams, mockState } = vi.hoisted(() => ({
  mockUseQuery: vi.fn(),
  mockUseParams: vi.fn(() => ({ runId: "test-run" })),
  mockState: {
    values: [] as unknown[],
    index: 0,
    setters: [] as ReturnType<typeof vi.fn>[],
    effects: [] as Array<() => void | (() => void)>,
  },
}));

vi.mock("react", async (importOriginal) => {
  const actual = await importOriginal<typeof import("react")>();
  return {
    ...actual,
    useState: (initial: unknown) => {
      if (mockState.index < mockState.values.length) {
        const index = mockState.index++;
        const setter = vi.fn();
        mockState.setters[index] = setter;
        return [mockState.values[index], setter];
      }
      return actual.useState(initial);
    },
    useEffect: (effect: () => void | (() => void), dependencies: unknown[]) => {
      mockState.effects.push(effect);
      return actual.useEffect(effect, dependencies);
    },
  };
});

vi.mock("@tanstack/react-query", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@tanstack/react-query")>();
  return { ...actual, useQuery: mockUseQuery };
});

vi.mock("@tanstack/react-router", () => ({
  Link: ({ children, to }: { children: ReactNode; to: string }) => <a href={to}>{children}</a>,
  useParams: mockUseParams,
}));

vi.mock("../components/Shell", () => ({
  Shell: ({ children }: { children: ReactNode }) => children,
}));
vi.mock("../components/Status", () => ({
  Status: ({ value }: { value: string }) => <span>{value}</span>,
}));

import { RunDetail } from "./RunDetail";

const baseRun: Run = {
  id: "test-run",
  pipeline: "",
  startedAt: "2026-12-11T09:00:00Z",
  outcome: "running",
  publication: "unknown",
  stages: [],
  logBytes: 64,
  truncated: false,
};

function renderRunDetail(state: {
  logs?: unknown[];
  gap?: boolean;
  connected?: boolean;
  jobFilter?: string[] | null;
}) {
  mockState.values = [
    state.logs ?? [],
    state.gap ?? false,
    state.connected ?? false,
    state.jobFilter ?? null,
  ];
  mockState.index = 0;
  mockState.setters = [];
  mockState.effects = [];
  return renderToStaticMarkup(
    <MantineProvider>
      <RunDetail />
    </MantineProvider>,
  );
}

describe("RunDetail observation states", () => {
  beforeEach(() => {
    mockUseParams.mockReturnValue({ runId: "test-run" });
  });

  afterEach(() => vi.unstubAllGlobals());

  it("shows live output, replay gaps, capture errors, and truncation", () => {
    mockUseQuery.mockReturnValue({
      data: {
        ...baseRun,
        captureError: "dashboard output was dropped",
        truncated: true,
      },
      isError: false,
    });
    const markup = renderRunDetail({
      logs: [
        {
          sequence: 1,
          at: "2026-12-11T09:00:01Z",
          stream: "slog:runner-0-docker",
          data: "deploy started",
        },
      ],
      gap: true,
      connected: true,
    });

    expect(markup).toContain("Live stream connected");
    expect(markup).toContain("deploy started");
    expect(markup).toContain("Some older output expired from the replay window");
    expect(markup).toContain("Output capture issue: dashboard output was dropped");
    expect(markup).toContain("Output limit reached; remaining output was dropped");
  });

  it("shows reconnecting and the empty-output state after completion", () => {
    mockUseQuery.mockReturnValue({
      data: { ...baseRun, outcome: "succeeded", finishedAt: "2026-12-11T09:01:00Z" },
      isError: false,
    });
    const markup = renderRunDetail({});

    expect(markup).toContain("Reconnecting");
    expect(markup).toContain("This execution has no captured output.");
  });

  it("labels a named pipeline in execution detail", () => {
    mockUseQuery.mockReturnValue({
      data: { ...baseRun, pipeline: "deploy" },
      isError: false,
    });
    const markup = renderRunDetail({});

    expect(markup).toContain("Pipeline: deploy");
  });

  it("shows the run-load error without hiding the stream recovery state", () => {
    mockUseQuery.mockReturnValue({ data: undefined, isError: true });
    const markup = renderRunDetail({});

    expect(markup).toContain("Could not load this execution.");
    expect(markup).toContain("Reconnecting");
  });

  it("updates live, gap, and reconnect state from SSE and closes the stream", () => {
    mockUseQuery.mockReturnValue({ data: baseRun, isError: false });
    vi.stubGlobal("EventSource", TestEventSource);
    renderRunDetail({});

    const cleanup = mockState.effects[0]();
    const source = TestEventSource.last;
    expect(source).toBeDefined();
    source?.onopen?.();
    source?.onerror?.();
    source?.dispatch("gap", {} as Event);
    expect(mockState.setters[1]).toHaveBeenCalledWith(true);
    expect(mockState.setters[2]).toHaveBeenNthCalledWith(1, true);
    expect(mockState.setters[2]).toHaveBeenNthCalledWith(2, false);

    const line = {
      sequence: 7,
      at: "2026-12-11T09:00:02Z",
      stream: "stdout",
      data: "docker ready",
    };
    source?.dispatch("log", { data: JSON.stringify(line) } as MessageEvent);
    expect(mockState.setters[0]).toHaveBeenLastCalledWith([line]);

    cleanup?.();
    expect(source?.closed).toBe(true);
  });
});

class TestEventSource {
  static last: TestEventSource | undefined;
  onopen: (() => void) | null = null;
  onerror: (() => void) | null = null;
  closed = false;
  listeners = new Map<string, EventListenerOrEventListenerObject>();

  constructor(_url: string) {
    TestEventSource.last = this;
  }

  addEventListener(type: string, listener: EventListenerOrEventListenerObject) {
    this.listeners.set(type, listener);
  }

  dispatch(type: string, event: Event) {
    const listener = this.listeners.get(type);
    if (typeof listener === "function") listener(event);
    else listener?.handleEvent(event);
  }

  close() {
    this.closed = true;
  }
}
