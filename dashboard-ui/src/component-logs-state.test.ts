import { describe, expect, it } from "vitest";
import {
  applyInitialWindow,
  applyOlder,
  applyPolled,
  initialState,
  olderRequest,
  pollRequest,
} from "./component-logs-state";
import type { LogLine } from "./types";

const line = (sequence: number): LogLine => ({
  sequence,
  at: "2026-12-11T09:00:00Z",
  stream: "stdout",
  data: String(sequence),
});
const withLines = (...sequences: number[]) => ({
  ...initialState(),
  initialLoading: false,
  lines: sequences.map(line),
});

describe("component log state", () => {
  it.each([
    ["unique initial window", [1, 2], 10, 10, [1, 2], false, false],
    ["deduplicates initial window", [1, 1, 2], 10, 10, [1, 2], false, false],
    ["marks exact limit as older available", [1, 2], 2, 10, [1, 2], true, false],
    ["caps initial window", [1, 2, 3], 10, 2, [2, 3], false, true],
  ] as const)("applyInitialWindow %s", (_name, ids, limit, cap, expected, hasOlder, overflow) => {
    const result = applyInitialWindow(initialState(), ids.map(line), limit, cap);
    expect(result.lines.map((item) => item.sequence)).toEqual(expected);
    expect(result.hasOlder).toBe(hasOlder);
    expect(result.overflow).toBe(overflow);
    expect(result.initialLoading).toBe(false);
  });

  it.each([
    ["empty response", []],
    ["known response", [1, 1]],
  ] as const)("applyPolled preserves identity for %s", (_name, ids) => {
    const state = withLines(1);
    expect(applyPolled(state, ids.map(line), 2)).toBe(state);
  });

  it("appends new polled lines", () => {
    expect(applyPolled(withLines(1), [line(2)], 5).lines.map((item) => item.sequence)).toEqual([
      1, 2,
    ]);
  });

  it("discards poll responses whose cursor became stale", () => {
    const state = withLines(1, 3);
    expect(applyPolled(state, [line(2)], 5, 1)).toBe(state);
  });

  it("discards older responses when the first sequence changed", () => {
    const state = withLines(3, 4);
    expect(applyOlder(state, [line(1), line(2)], 2, 10, 2)).toEqual(state);
  });

  it("pauses polling when loading older records trims the tail and resumes on latest reset", () => {
    const trimmed = applyOlder(withLines(4, 5), [line(1), line(2), line(3)], 3, 3, 4);
    expect(trimmed.tailTrimmed).toBe(true);
    expect(pollRequest(trimmed, 25)).toBeUndefined();
    const latest = { ...applyInitialWindow(trimmed, [line(8)], 500, 3), tailTrimmed: false };
    expect(pollRequest(latest, 25)).toEqual({ limit: 25, after: 8 });
  });

  it("recovers an initial error from poll responses", () => {
    const failed = { ...initialState(), initialError: true, initialLoading: false };
    const full = applyPolled(
      failed,
      Array.from({ length: 500 }, (_, i) => line(i + 1)),
      5000,
      undefined,
      500,
    );
    expect(full.initialError).toBe(false);
    expect(full.hasOlder).toBe(true);
    expect(applyPolled(failed, [], 5000, undefined, 500).initialError).toBe(false);
  });

  it("clears polling errors on a valid response without new lines", () => {
    const state = { ...withLines(1), pollingError: true };
    expect(applyPolled(state, [], 10, 1).pollingError).toBe(false);
  });

  it("caps polled lines and records overflow", () => {
    const result = applyPolled(withLines(1, 2), [line(3)], 2);
    expect(result.lines.map((item) => item.sequence)).toEqual([2, 3]);
    expect(result.overflow).toBe(true);
  });

  it("prepends older lines while deduplicating", () => {
    const result = applyOlder(withLines(3, 4), [line(1), line(3), line(2)], 5, 10);
    expect(result.lines.map((item) => item.sequence)).toEqual([1, 2, 3, 4]);
    expect(result.hasOlder).toBe(false);
  });

  it("marks older pages when response exactly reaches limit", () => {
    expect(applyOlder(withLines(3), [line(1), line(2)], 2, 10).hasOlder).toBe(true);
    expect(applyOlder(withLines(3), [line(1)], 2, 10).hasOlder).toBe(false);
  });

  it("caps older lines by dropping the most recent and records overflow", () => {
    const result = applyOlder(withLines(4, 5), [line(1), line(2), line(3)], 3, 3);
    expect(result.lines.map((item) => item.sequence)).toEqual([1, 2, 3]);
    expect(result.overflow).toBe(true);
  });

  it("builds poll requests with and without a cursor", () => {
    expect(pollRequest(withLines(), 25)).toEqual({ limit: 25 });
    expect(pollRequest(withLines(1, 9), 25)).toEqual({ limit: 25, after: 9 });
  });

  it("builds older requests only when lines exist", () => {
    expect(olderRequest(withLines(), 25)).toBeUndefined();
    expect(olderRequest(withLines(9, 10), 25)).toEqual({ limit: 25, before: 9 });
  });
});
