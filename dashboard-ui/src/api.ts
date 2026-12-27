import {
  getMetricsOptions,
  getRunOptions,
  listComponentLogsOptions,
  listDeadEventsOptions,
  listDeadQueuesOptions,
  listLogComponentsOptions,
  listPipelinesOptions,
  listRunsOptions,
  deleteDeadEventMutation,
  requeueDeadEventMutation,
} from "./client/@tanstack/react-query.gen";
import type { ListDeadEventsData, ListRunsData } from "./client/types.gen";
export { formatLogData } from "./log-format";

export const dashboardQueries = {
  metrics: getMetricsOptions(),
  runs: (query: ListRunsData["query"] = { limit: 10 }) => listRunsOptions({ query }),
  pipelines: listPipelinesOptions(),
  run: (id: string) => getRunOptions({ path: { id } }),
  logComponents: (query?: { pipeline?: string }) => listLogComponentsOptions({ query }),
  componentLogs: (id: string, query: { after?: number; before?: number; limit?: number } = {}) =>
    listComponentLogsOptions({ path: { id }, query }),
  deadQueues: listDeadQueuesOptions(),
  deadEvents: (query: NonNullable<ListDeadEventsData["query"]>) => listDeadEventsOptions({ query }),
};

export const dashboardMutations = {
  requeueDeadEvent: requeueDeadEventMutation(),
  deleteDeadEvent: deleteDeadEventMutation(),
};
