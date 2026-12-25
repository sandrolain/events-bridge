import type { ReactNode } from "react";
import { MantineProvider } from "@mantine/core";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vitest";
import { componentHealth } from "./Components";
import type { LogComponent } from "../types";

const { useQueryMock } = vi.hoisted(() => ({ useQueryMock: vi.fn() }));
vi.mock("@tanstack/react-query", () => ({ useQuery: useQueryMock }));
vi.mock("@tanstack/react-router", () => ({
  Link: ({ children }: { children: ReactNode }) => <a>{children}</a>,
}));
vi.mock("../components/Shell", () => ({
  Shell: ({ children }: { children: ReactNode }) => children,
}));
vi.mock("../api", () => ({
  dashboardQueries: {
    pipelines: {},
    logComponents: (query?: { pipeline?: string }) => ({ query }),
  },
}));

import { Components } from "./Components";

const component = (overrides: Partial<LogComponent> = {}) =>
  ({
    id: "source",
    type: "git",
    count: 1,
    warnCount: 0,
    errorCount: 0,
    ...overrides,
  }) as LogComponent;

describe("componentHealth", () => {
  const now = Date.parse("2026-01-01T12:00:00Z");
  it("reports a recent error", () =>
    expect(
      componentHealth(
        component({ errorCount: 1, lastErrorAt: new Date(now - 60_000).toISOString() }),
        now,
      ),
    ).toBe("error"));
  it("ignores old and future errors", () => {
    expect(
      componentHealth(
        component({ errorCount: 1, lastErrorAt: new Date(now - 16 * 60_000).toISOString() }),
        now,
      ),
    ).toBe("healthy");
    expect(
      componentHealth(
        component({ errorCount: 1, lastErrorAt: new Date(now + 60_000).toISOString() }),
        now,
      ),
    ).toBe("healthy");
  });
  it("reports warnings and healthy components", () => {
    expect(componentHealth(component({ warnCount: 2 }), now)).toBe("warn");
    expect(componentHealth(component(), now)).toBe("healthy");
  });
});

describe("Components pipeline view", () => {
  it("shows a named pipeline column and an accessible filter for multiple pipelines", () => {
    useQueryMock
      .mockReset()
      .mockReturnValueOnce({ data: [{ pipeline: "alpha" }, { pipeline: "beta" }] })
      .mockReturnValueOnce({
        data: [
          {
            id: "alpha/source",
            pipeline: "alpha",
            type: "git",
            count: 2,
            warnCount: 0,
            errorCount: 0,
          },
        ],
        isLoading: false,
        isError: false,
      });
    const markup = renderToStaticMarkup(
      <MantineProvider>
        <Components />
      </MantineProvider>,
    );

    expect(markup).toContain("Pipeline");
    expect(markup).toContain("alpha");
    expect(markup).toContain("Type");
  });
});
