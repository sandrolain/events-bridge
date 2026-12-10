import { describe, expect, it } from "vitest";
import { formatExecutionDuration } from "./run-format";

describe("formatExecutionDuration", () => {
  it("formats completed runs as wall-clock time", () => {
    expect(formatExecutionDuration("2026-01-01T10:00:00Z", "2026-01-01T10:02:05Z")).toBe("2m 5s");
    expect(formatExecutionDuration("2026-01-01T10:00:00Z", "2026-01-01T12:15:00Z")).toBe("2h 15m");
  });

  it("uses the current time for running executions", () => {
    expect(
      formatExecutionDuration(
        "2026-01-01T10:00:00Z",
        undefined,
        Date.parse("2026-01-01T10:00:45Z"),
      ),
    ).toBe("45s");
  });

  it("returns a neutral placeholder for invalid or negative intervals", () => {
    expect(formatExecutionDuration("invalid", undefined, 0)).toBe("—");
    expect(formatExecutionDuration("2026-01-01T10:00:00Z", "2026-01-01T09:59:59Z")).toBe("—");
  });
});
