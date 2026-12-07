import {
  getMetricsOptions,
  getRunOptions,
  listRunsOptions,
} from "./client/@tanstack/react-query.gen";

export const dashboardQueries = {
  metrics: getMetricsOptions(),
  runs: listRunsOptions({ query: { limit: 50 } }),
  run: (id: string) => getRunOptions({ path: { id } }),
};
