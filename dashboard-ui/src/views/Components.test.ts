import { describe, expect, it } from "vitest";
import { componentHealth } from "./Components";
import type { LogComponent } from "../types";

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
