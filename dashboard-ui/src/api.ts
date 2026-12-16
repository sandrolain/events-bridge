import {
  getMetricsOptions,
  getRunOptions,
  listRunsOptions,
} from "./client/@tanstack/react-query.gen";
import type { LogLine } from "./types";
export { formatLogData } from "./log-format";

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
