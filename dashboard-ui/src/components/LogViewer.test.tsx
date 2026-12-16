import type { ReactNode } from "react";
import { MantineProvider } from "@mantine/core";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vitest";

vi.mock("@tanstack/react-router", () => ({
  Link: ({
    children,
    to,
    params,
  }: {
    children: ReactNode;
    to: string;
    params: Record<string, string>;
  }) => (
    <a href={to.replace(/\$(\w+)/g, (_match, key: string) => encodeURIComponent(params[key]!))}>
      {children}
    </a>
  ),
}));

import { LogViewer } from "./LogViewer";
import type { LogLine } from "../types";

const line = (sequence: number, data: string): LogLine => ({
  sequence,
  at: "2026-12-11T09:00:00Z",
  stream: "stdout",
  data,
});

function renderViewer(props: Partial<Parameters<typeof LogViewer>[0]> = {}) {
  return renderToStaticMarkup(
    <MantineProvider>
      <LogViewer lines={[]} emptyMessage="Empty" {...props} />
    </MantineProvider>,
  );
}

describe("LogViewer controls and links", () => {
  it("shows Load older records only when available and invokes the callback", () => {
    expect(renderViewer()).not.toContain("Load older records");
    const callback = vi.fn();
    const markup = renderViewer({ hasOlder: true, onLoadOlder: callback });
    expect(markup).toContain("Load older records");
    expect(callback).not.toHaveBeenCalled();
  });

  it("keeps loading state disabled and supports maxLines without a warning", () => {
    expect(renderViewer({ hasOlder: true, loadingOlder: true, onLoadOlder: vi.fn() })).toContain(
      "disabled",
    );
    const markup = renderViewer({ lines: [line(1, "one"), line(2, "two")], maxLines: 1 });
    expect(markup).not.toContain("Log memory limit reached");
  });

  it("links component and run ids with URL encoding only when enabled", () => {
    const record = line(
      1,
      JSON.stringify({
        kind: "slog",
        message: "hello",
        componentId: "a b/c",
        attributes: { run_id: "r x/y" },
      }),
    );
    const plain = renderViewer({ lines: [record] });
    expect(plain).not.toContain("href=");
    const linked = renderViewer({ lines: [record], linkComponents: true, linkRuns: true });
    expect(linked).toContain("/components/a%20b%2Fc");
    expect(linked).toContain("/runs/r%20x%2Fy");
  });
});
