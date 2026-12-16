export type {
  Attempt,
  Metrics,
  MetricSample,
  Run,
  RunPage,
  RunnerMetric,
} from "./client/types.gen";

export type LogLine = { sequence: number; at: string; stream: string; data: string };
