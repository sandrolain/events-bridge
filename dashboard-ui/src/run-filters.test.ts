import { beforeAll, describe, expect, it, vi } from "vitest";
import {
  buildRunsQuery,
  nextSearchOnFilterChange,
  runOutcomes,
  toDateParam,
  toLocalInputValue,
  validateRunSearch,
} from "./run-filters";

beforeAll(() => vi.stubEnv("TZ", "Europe/Rome"));

describe("run filters", () => {
  it("round trips local datetime values through RFC3339", () => {
    const iso = toDateParam("2026-01-15T10:30");
    expect(iso).toBe("2026-01-15T09:30:00.000Z");
    expect(toLocalInputValue(iso)).toBe("2026-01-15T10:30");
  });
  it("handles empty and invalid dates without throwing", () => {
    expect(toDateParam("")).toBeUndefined();
    expect(toDateParam("2026-02-31T10:30")).toBeUndefined();
    expect(toLocalInputValue()).toBe("");
    expect(toLocalInputValue("invalid")).toBe("");
  });
  it("validates outcome and page", () => {
    expect(validateRunSearch({ outcome: "unknown", page: 0 })).toMatchObject({
      outcome: undefined,
      page: 1,
    });
    expect(validateRunSearch({ outcome: "failed", page: 3 })).toMatchObject({
      outcome: "failed",
      page: 3,
    });
  });
  it("uses execution outcomes and drops invalid dates", () => {
    expect(runOutcomes).toEqual([
      "running",
      "completed",
      "filtered",
      "expired",
      "failed",
      "cancelled",
      "cancelled_before_admission",
      "cancelled_during_drain",
    ]);
    expect(validateRunSearch({ since: "invalid", until: "2026-01-01" })).toMatchObject({
      since: undefined,
      until: "2026-01-01",
    });
  });
  it("resets page on filter changes and preserves other filters", () => {
    expect(
      nextSearchOnFilterChange({ page: 4, outcome: "failed", q: "repo" }, { outcome: undefined }),
    ).toEqual({ page: 1, outcome: undefined, q: "repo" });
  });
  it("accepts times normalized through a daylight saving gap", () => {
    expect(toDateParam("2026-03-29T02:30")).toBe("2026-03-29T01:30:00.000Z");
  });
  it("builds query parameters with page offsets", () => {
    expect(
      buildRunsQuery({ page: 3, outcome: "failed", q: "repo", since: "a", until: "b" }),
    ).toEqual({ limit: 25, offset: 50, outcome: "failed", q: "repo", since: "a", until: "b" });
  });
});
