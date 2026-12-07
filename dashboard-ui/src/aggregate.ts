import type { MetricSample } from "./types";

export type RunnerAggregate = {
  calls: number;
  durationMs: number;
  maxMs: number;
  inFlight: number;
};

export function aggregateRunners(samples: MetricSample[]) {
  const totals = new Map<string, RunnerAggregate>();
  for (const sample of samples) {
    for (const [name, metric] of Object.entries(sample.runners)) {
      const current = totals.get(name) ?? {
        calls: 0,
        durationMs: 0,
        maxMs: 0,
        inFlight: metric.inFlight,
      };
      current.calls += metric.calls;
      current.durationMs += metric.durationTotalMs;
      current.maxMs = Math.max(current.maxMs, metric.durationMaxMs);
      current.inFlight = metric.inFlight;
      totals.set(name, current);
    }
  }
  return totals;
}
