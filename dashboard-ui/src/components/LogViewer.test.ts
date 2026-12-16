import { describe, expect, it } from "vitest";
import { filterVisibleLogLines } from "./LogViewer";
import type { LogLine } from "../types";

const lines: LogLine[] = [
  {
    sequence: 1,
    at: "2026-12-11T09:00:00Z",
    stream: "stdout",
    data: JSON.stringify({
      kind: "slog",
      level: "INFO",
      message: "server ready",
      attributes: { port: 8080 },
    }),
  },
  {
    sequence: 2,
    at: "2026-12-11T09:00:01Z",
    stream: "stderr",
    data: "connection failed",
  },
];

describe("LogViewer filters", () => {
  it("searches messages and attributes without case sensitivity", () => {
    expect(filterVisibleLogLines(lines, "SERVER", "all").map((line) => line.sequence)).toEqual([1]);
    expect(filterVisibleLogLines(lines, "port=8080", "all").map((line) => line.sequence)).toEqual([
      1,
    ]);
  });

  it("filters by normalized level and treats stderr as error", () => {
    expect(filterVisibleLogLines(lines, "", "error").map((line) => line.sequence)).toEqual([2]);
    expect(filterVisibleLogLines(lines, "", "info").map((line) => line.sequence)).toEqual([1]);
  });
});
