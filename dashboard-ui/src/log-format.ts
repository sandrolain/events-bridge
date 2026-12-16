import type { LogLine } from "./types";

export type LogLevel = "debug" | "info" | "warn" | "error";

export type FormattedLog = {
  level: LogLevel;
  component: string;
  message: string;
  attributes: Array<[string, unknown]>;
  runId?: string;
  componentId?: string;
};

const redundantAttributes = new Set([
  "component_id",
  "component_type",
  "job_id",
  "run_id",
  "event_id",
]);

function serialize(value: unknown) {
  try {
    return JSON.stringify(value) ?? String(value);
  } catch {
    return "[unserializable]";
  }
}

export function formatLogAttributes(attributes: Array<[string, unknown]>) {
  return attributes.map(([key, value]) => `${key}=${serialize(value)}`).join(" ");
}

function normalizeLevel(value: unknown): LogLevel {
  const level = typeof value === "string" ? value.toLowerCase() : "";
  if (level.includes("debug")) return "debug";
  if (level.includes("warn")) return "warn";
  if (level.includes("error") || level.includes("fatal") || level.includes("panic")) return "error";
  return "info";
}

function componentFromStream(stream: string) {
  const name = stream.startsWith("slog:") ? stream.slice(5) : stream;
  return name || "application";
}

export function parseLogLine(line: Pick<LogLine, "stream" | "data">): FormattedLog {
  const fallback: FormattedLog = {
    level: line.stream === "stderr" ? "error" : "info",
    component: componentFromStream(line.stream),
    message: line.data,
    attributes: [],
  };

  try {
    const record = JSON.parse(line.data) as Record<string, unknown>;
    if (!record || typeof record !== "object" || record.kind !== "slog") return fallback;

    const attributes =
      record.attributes &&
      typeof record.attributes === "object" &&
      !Array.isArray(record.attributes)
        ? (record.attributes as Record<string, unknown>)
        : {};
    const component =
      (typeof record.componentId === "string" && record.componentId) ||
      (typeof attributes.component === "string" && attributes.component) ||
      (typeof attributes.component_id === "string" && attributes.component_id) ||
      fallback.component;
    const ignored = new Set([...redundantAttributes, "component"]);

    return {
      level: line.stream === "stderr" ? "error" : normalizeLevel(record.level),
      component,
      message: typeof record.message === "string" ? record.message : line.data,
      runId:
        typeof attributes.run_id === "string"
          ? attributes.run_id
          : typeof record.runId === "string"
            ? record.runId
            : undefined,
      componentId:
        typeof record.componentId === "string"
          ? record.componentId
          : typeof attributes.component_id === "string"
            ? attributes.component_id
            : undefined,
      attributes: [
        ...Object.entries(attributes).filter(([key]) => !ignored.has(key)),
        ...(typeof record.eventId === "string"
          ? ([["event", record.eventId]] as [string, unknown][])
          : []),
        ...(typeof record.attempt === "number"
          ? ([["attempt", record.attempt]] as [string, unknown][])
          : []),
      ],
    };
  } catch {
    return fallback;
  }
}

export function formatLogData(data: string) {
  const parsed = parseLogLine({ stream: "", data });
  if (parsed.message === data) return data;
  const attributes = formatLogAttributes(parsed.attributes);
  return [parsed.level.toUpperCase(), parsed.message, parsed.component, attributes]
    .filter(Boolean)
    .join(" · ");
}

export function formatLogLine(line: LogLine) {
  const parsed = parseLogLine(line);
  const time = new Date(line.at).toLocaleTimeString();
  const attributes = formatLogAttributes(parsed.attributes);
  const message = parsed.message.replace(/\r?\n/g, "\n  ");
  return `${time} ${parsed.level.toUpperCase()} ${parsed.component} ${message}${attributes ? ` ${attributes}` : ""}`;
}

export function filterLogLines(lines: LogLine[], query: string, level: LogLevel | "all") {
  const term = query.trim().toLocaleLowerCase();
  return lines.filter((line) => {
    const parsed = parseLogLine(line);
    if (level !== "all" && parsed.level !== level) return false;
    if (!term) return true;
    const attributes = formatLogAttributes(parsed.attributes);
    return `${line.at} ${line.stream} ${parsed.component} ${parsed.message} ${attributes}`
      .toLocaleLowerCase()
      .includes(term);
  });
}
