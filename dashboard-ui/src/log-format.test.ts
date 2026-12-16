import { describe, expect, it } from "vitest";
import { filterLogLines, formatLogData, formatLogLine, parseLogLine } from "./log-format";

describe("parseLogLine", () => {
  it("normalizes slog levels, component context, and useful attributes", () => {
    const parsed = parseLogLine({
      stream: "slog:runner-0-docker",
      data: JSON.stringify({
        kind: "slog",
        level: "WARN",
        message: "retrying request",
        componentId: "runner-0-docker",
        attributes: {
          component_id: "runner-0-docker",
          component_type: "docker",
          job_id: "runner-0-docker",
          run_id: "run-1",
          event_id: "event-1",
          attempt: 2,
          status: "retrying",
        },
      }),
    });

    expect(parsed).toEqual({
      level: "warn",
      component: "runner-0-docker",
      message: "retrying request",
      runId: "run-1",
      componentId: "runner-0-docker",
      attributes: [
        ["attempt", 2],
        ["status", "retrying"],
      ],
    });
  });

  it("exposes run and component identifiers from slog fields", () => {
    expect(
      parseLogLine({
        stream: "stdout",
        data: JSON.stringify({
          kind: "slog",
          message: "x",
          componentId: "c/a ?",
          attributes: { run_id: "r/a ?" },
        }),
      }),
    ).toMatchObject({ runId: "r/a ?", componentId: "c/a ?" });
    expect(
      parseLogLine({
        stream: "stdout",
        data: JSON.stringify({
          kind: "slog",
          message: "x",
          runId: "r2",
          attributes: { component_id: "c2" },
        }),
      }),
    ).toMatchObject({ runId: "r2", componentId: "c2" });
  });

  it.each([
    ["DEBUG", "debug"],
    ["INFO", "info"],
    ["WARN", "warn"],
    ["ERROR", "error"],
  ] as const)("maps %s to %s", (source, expected) => {
    expect(
      parseLogLine({
        stream: "stdout",
        data: JSON.stringify({ kind: "slog", level: source, message: "message" }),
      }).level,
    ).toBe(expected);
  });

  it("treats stderr as error and preserves non-slog JSON", () => {
    expect(parseLogLine({ stream: "stderr", data: "failed" }).level).toBe("error");
    expect(parseLogLine({ stream: "stdout", data: '{"ok":true}' }).message).toBe('{"ok":true}');
  });

  it("preserves invalid JSON and the legacy string formatter", () => {
    expect(parseLogLine({ stream: "stdout", data: "{broken" }).message).toBe("{broken");
    expect(formatLogData('{"ok":true}')).toBe('{"ok":true}');
  });

  it("searches nested attributes using safe JSON serialization", () => {
    const line = {
      sequence: 1,
      at: "2026-12-11T09:00:00Z",
      stream: "slog:runner-0-docker:attempt-1",
      data: JSON.stringify({
        kind: "slog",
        message: "started",
        attributes: { nested: { token: "needle" }, awkward: { toString: null } },
      }),
    };

    expect(filterLogLines([line], "needle", "all")).toHaveLength(1);
    expect(filterLogLines([line], '"toString":null', "all")).toHaveLength(1);
  });

  it("indents multiline messages so they stay within one copied record", () => {
    const formatted = formatLogLine({
      sequence: 1,
      at: "2026-12-11T09:00:00Z",
      stream: "stdout",
      data: "first line\r\nsecond line",
    });

    expect(formatted).toContain("first line\n  second line");
    expect(formatted.split("\n")).toHaveLength(2);
    expect(formatted.split("\n")[1]).toMatch(/^  /);
  });
});
