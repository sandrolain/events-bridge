import {
  getMetricsOptions,
  getRunOptions,
  listComponentLogsOptions,
  listLogComponentsOptions,
  listRunsOptions,
} from "./client/@tanstack/react-query.gen";
import type { ListRunsData } from "./client/types.gen";
export { formatLogData } from "./log-format";

export const dashboardQueries = {
  metrics: getMetricsOptions(),
  runs: (query: ListRunsData["query"] = { limit: 10 }) => listRunsOptions({ query }),
  run: (id: string) => getRunOptions({ path: { id } }),
  logComponents: {
    ...listLogComponentsOptions(),
  },
  componentLogs: (id: string, query: { after?: number; before?: number; limit?: number } = {}) =>
    listComponentLogsOptions({ path: { id }, query }),
};
