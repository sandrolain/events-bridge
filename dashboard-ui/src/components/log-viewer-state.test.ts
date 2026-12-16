import { describe, expect, it } from "vitest";
import { boundedLogLines, scrollTopAfterPrepend } from "./log-viewer-state";
import type { LogLine } from "../types";

const line = (sequence: number): LogLine => ({
  sequence,
  at: "2026-12-11T09:00:00Z",
  stream: "stdout",
  data: String(sequence),
});

describe("LogViewer state helpers", () => {
  it("keeps only the newest maxLines", () => {
    expect(boundedLogLines([line(1), line(2), line(3)], 2).map((item) => item.sequence)).toEqual([
      2, 3,
    ]);
    expect(boundedLogLines([line(1)], 2).map((item) => item.sequence)).toEqual([1]);
  });

  it("preserves the viewport after prepending content", () => {
    expect(scrollTopAfterPrepend(80, 150)).toBe(230);
  });

  it("uses prepended row height when the response also drops tail rows", () => {
    expect(scrollTopAfterPrepend(80, 72)).toBe(152);
  });
});
