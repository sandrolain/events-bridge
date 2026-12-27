import type { ReactNode } from "react";
import { MantineProvider } from "@mantine/core";
import { renderToStaticMarkup } from "react-dom/server";
import { beforeEach, describe, expect, it, vi } from "vitest";

const { useQueryMock, useMutationMock, invalidateMock } = vi.hoisted(() => ({
  useQueryMock: vi.fn(),
  useMutationMock: vi.fn(),
  invalidateMock: vi.fn(),
}));
vi.mock("@tanstack/react-query", () => ({
  useQuery: useQueryMock,
  useMutation: useMutationMock,
  useQueryClient: () => ({ invalidateQueries: invalidateMock }),
}));
vi.mock("../components/Shell", () => ({
  Shell: ({ children }: { children: ReactNode }) => children,
}));
vi.mock("../api", () => ({
  dashboardQueries: {
    deadQueues: { queryKey: [{ _id: "listDeadQueues" }] },
    deadEvents: (query: unknown) => ({ queryKey: [{ _id: "listDeadEvents", query }] }),
  },
  dashboardMutations: { requeueDeadEvent: {}, deleteDeadEvent: {} },
}));

import { confirmDeadEventDelete, DeadEvents } from "./DeadEvents";

const queue = { pipeline: "alpha", topic: "orders", dead: 1 };
const event = {
  id: "event-1",
  pipeline: "alpha",
  topic: "orders",
  attempts: 3,
  created: "2026-01-02T03:04:05Z",
  size: 128,
  metadata: { source: "checkout" },
};

function renderDeadEvents() {
  return renderToStaticMarkup(
    <MantineProvider>
      <DeadEvents />
    </MantineProvider>,
  );
}

function setQueries({
  enabled = true,
  events = [event],
  eventError = false,
  queueData = [queue],
} = {}) {
  useQueryMock
    .mockReset()
    .mockReturnValueOnce({
      data: { managementEnabled: enabled, queues: queueData },
      isLoading: false,
      isError: false,
    })
    .mockReturnValue({ data: events, isLoading: false, isError: eventError });
}

describe("DeadEvents", () => {
  beforeEach(() => {
    setQueries();
    useMutationMock
      .mockReset()
      .mockReturnValue({ isPending: false, error: null, mutate: vi.fn(), reset: vi.fn() });
    invalidateMock.mockReset();
  });

  it("lists queues, events, and expandable metadata", () => {
    const markup = renderDeadEvents();
    expect(markup).toContain("event-1");
    expect(markup).toContain("3");
    expect(markup).toContain("Show metadata");
    expect(markup).toContain("checkout");
  });

  it("shows an empty state without dead queues", () => {
    setQueries({ queueData: [] });
    expect(renderDeadEvents()).toContain("No dead queues.");
  });

  it("shows an empty event list for a selected queue", () => {
    setQueries({ events: [] });
    expect(renderDeadEvents()).toContain("No dead events in this queue.");
  });

  it("hides mutation actions when management is disabled", () => {
    setQueries({ enabled: false });
    const markup = renderDeadEvents();
    expect(markup).toContain("dashboard.eventManagement: true");
    expect(markup).not.toContain('aria-label="Requeue event');
    expect(markup).not.toContain('aria-label="Delete event');
  });

  it("asks for confirmation before deleting", () => {
    const confirmAction = vi.fn(() => false);
    const deleteAction = vi.fn();
    confirmDeadEventDelete("event-1", confirmAction, deleteAction);
    expect(confirmAction).toHaveBeenCalledWith("Delete dead event event-1? This cannot be undone.");
    expect(deleteAction).not.toHaveBeenCalled();
    confirmDeadEventDelete("event-1", () => true, deleteAction);
    expect(deleteAction).toHaveBeenCalledOnce();
  });

  it("shows a readable full-queue conflict", () => {
    setQueries();
    useMutationMock
      .mockReset()
      .mockReturnValueOnce({
        isPending: false,
        error: "dead event queue is full",
        mutate: vi.fn(),
        reset: vi.fn(),
      })
      .mockReturnValue({ isPending: false, error: null, mutate: vi.fn(), reset: vi.fn() });
    expect(renderDeadEvents()).toContain(
      "The destination queue is full. The event remains in the dead queue.",
    );
  });
});
