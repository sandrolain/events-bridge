import {
  getMetricsOptions,
  getRunOptions,
  listRunsOptions,
} from "./client/@tanstack/react-query.gen";

export const dashboardQueries = {
  metrics: getMetricsOptions(),
  runs: listRunsOptions({ query: { limit: 50 } }),
  run: (id: string) => getRunOptions({ path: { id } }),
  logComponents: {
    queryKey: ["log-components"],
    queryFn: async () => {
      const response = await fetch("/api/v1/log-components");
      if (!response.ok) throw new Error("Could not load log components");
      return (await response.json()) as LogComponent[];
    },
  },
  componentLogs: (id: string) => ({
    queryKey: ["component-logs", id],
    queryFn: async () => {
      const response = await fetch(`/api/v1/log-components/${encodeURIComponent(id)}/logs`);
      if (!response.ok) throw new Error("Could not load component logs");
      return (await response.json()) as LogLine[];
    },
  }),
};

export type LogComponent = {
  id: string;
  type: string;
  count: number;
  lastRecord: string;
};

export type LogLine = { sequence: number; at: string; stream: string; data: string };

export function formatLogData(data: string) {
  try {
    const record = JSON.parse(data) as {
      kind?: string;
      level?: string;
      message?: string;
      componentId?: string;
      eventId?: string;
      attempt?: number;
      attributes?: Record<string, unknown>;
    };
    if (record.kind !== "slog") return data;
    const context = [
      record.componentId,
      record.eventId ? `event=${record.eventId}` : "",
      record.attempt ? `attempt=${record.attempt}` : "",
    ].filter(Boolean);
    const attributes = Object.entries(record.attributes ?? {})
      .map(([key, value]) => `${key}=${JSON.stringify(value)}`)
      .join(" ");
    return [record.level?.toUpperCase(), record.message, context.join(" "), attributes]
      .filter(Boolean)
      .join(" · ");
  } catch {
    return data;
  }
}
