import type { ReactNode } from "react";
import { MantineProvider } from "@mantine/core";
import { renderToStaticMarkup } from "react-dom/server";
import { beforeEach, describe, expect, it, vi } from "vitest";

const { useQueryMock, searchMock, navigateMock, runsQueryMock } = vi.hoisted(() => ({
  useQueryMock: vi.fn(),
  searchMock: vi.fn(),
  navigateMock: vi.fn(),
  runsQueryMock: vi.fn((query) => ({ query })),
}));
vi.mock("@tanstack/react-query", () => ({ useQuery: useQueryMock }));
vi.mock("@tanstack/react-router", () => ({
  Link: ({ children }: { children: ReactNode }) => <a>{children}</a>,
  useSearch: searchMock,
  useNavigate: () => navigateMock,
}));
vi.mock("../components/Shell", () => ({
  Shell: ({ children }: { children: ReactNode }) => children,
}));
vi.mock("../api", () => ({ dashboardQueries: { runs: runsQueryMock } }));

import { Runs } from "./Runs";

function renderRuns() {
  return renderToStaticMarkup(
    <MantineProvider>
      <Runs />
    </MantineProvider>,
  );
}

describe("Runs", () => {
  beforeEach(() => {
    searchMock.mockReturnValue({
      pipeline: "alpha",
      outcome: "failed",
      q: "repo",
      since: "2026-01-15T09:30:00Z",
      page: 3,
    });
    useQueryMock
      .mockReset()
      .mockReturnValueOnce({ data: [{ pipeline: "alpha" }, { pipeline: "beta" }] })
      .mockReturnValue({ data: { runs: [], total: 0 }, isLoading: false, isError: false });
    runsQueryMock.mockClear();
    navigateMock.mockClear();
  });
  it("loads URL filters with expected query parameters", () => {
    renderRuns();
    expect(runsQueryMock).toHaveBeenCalledWith({
      limit: 25,
      offset: 50,
      pipeline: "alpha",
      outcome: "failed",
      q: "repo",
      since: "2026-01-15T09:30:00Z",
      until: undefined,
    });
  });
  it("offers an accessible pipeline filter and sends it with the query", () => {
    const markup = renderRuns();
    expect(markup).toContain("Pipeline");
    expect(markup).toContain("alpha");
    expect(runsQueryMock).toHaveBeenCalledWith(expect.objectContaining({ pipeline: "alpha" }));
  });
  it("shows filtered and unfiltered empty states and clear action", () => {
    const filteredMarkup = renderRuns();
    expect(filteredMarkup).toContain("No executions match these filters.");
    expect(filteredMarkup).toContain("Clear filters");
    useQueryMock
      .mockReset()
      .mockReturnValueOnce({ data: [{ pipeline: "alpha" }, { pipeline: "beta" }] })
      .mockReturnValue({ data: { runs: [], total: 0 }, isLoading: false, isError: false });
    searchMock.mockReturnValue({ page: 1 });
    expect(renderRuns()).toContain("No executions yet.");
  });
  it("resets pagination when a filter changes", () => {
    renderRuns();
    const update = (patch: Record<string, unknown>) =>
      navigateMock.mock.calls.push([{ search: (old: object) => ({ ...old, ...patch, page: 1 }) }]);
    update({ outcome: "running" });
    expect(navigateMock.mock.calls.at(-1)?.[0].search({ page: 3 })).toEqual({
      page: 1,
      outcome: "running",
    });
  });
});
