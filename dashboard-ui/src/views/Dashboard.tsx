import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import {
  Anchor,
  Button,
  Card,
  Group,
  Loader,
  Select,
  SimpleGrid,
  Stack,
  Table,
  Text,
  Title,
} from "@mantine/core";
import { Link } from "@tanstack/react-router";
import { IconArrowUpRight, IconRefresh } from "@tabler/icons-react";
import { dashboardQueries } from "../api";
import { aggregateRunners } from "../aggregate";
import { formatExecutionDuration } from "../run-format";
import { Shell } from "../components/Shell";
import { Sparkline } from "../components/Sparkline";
import { Status } from "../components/Status";
import { PipelineTimeline } from "../components/PipelineTimeline";
import type { MetricSample } from "../types";

function sum(values: Record<string, number> | undefined) {
  return Object.values(values ?? {}).reduce((a, b) => a + b, 0);
}
function latest(samples: MetricSample[]) {
  return samples.at(-1);
}
function duration(sample: MetricSample | undefined) {
  const runners = Object.values(sample?.runners ?? {});
  const calls = runners.reduce((total, runner) => total + runner.calls, 0);
  const ms = runners.reduce((total, runner) => total + runner.durationTotalMs, 0);
  return calls ? `${(ms / calls).toFixed(0)} ms` : "—";
}
function shortDate(value: string) {
  return new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" }).format(
    new Date(value),
  );
}

export function deriveBrokerSummary(samples: MetricSample[], pipeline?: string) {
  const brokerSample = [...samples].reverse().find((sample) => sample.brokerQueues != null);
  if (!brokerSample) return undefined;
  let filterUnavailable = false;
  const queues = Object.entries(brokerSample.brokerQueues ?? {}).flatMap(([key, stats]) => {
    const separator = key.indexOf("/");
    if (separator < 1) {
      filterUnavailable ||= Boolean(pipeline);
      return [{ key, pipeline: "", topic: key, ...stats }];
    }
    const queuePipeline = key.slice(0, separator);
    const topic = key.slice(separator + 1);
    return !pipeline || queuePipeline === pipeline
      ? [{ key, pipeline: queuePipeline, topic, ...stats }]
      : [];
  });
  // Emits are recorded on the samples of the emitting pipeline, queue figures on the process ones.
  const emitSamples = pipeline ? samples.filter((sample) => sample.pipeline === pipeline) : samples;
  return {
    queues,
    filterUnavailable,
    stored: emitSamples.reduce((total, sample) => total + (sample.eventEmits?.stored ?? 0), 0),
    failed: emitSamples.reduce((total, sample) => total + (sample.eventEmits?.failed ?? 0), 0),
    commitErrors: brokerSample.brokerCommitErrors,
    checkpointFailures: brokerSample.brokerCheckpointFailures,
  };
}

export function Dashboard() {
  const metrics = useQuery({ ...dashboardQueries.metrics, refetchInterval: 10_000 });
  const runs = useQuery({ ...dashboardQueries.runs(), refetchInterval: 10_000 });
  const pipelines = useQuery({ ...dashboardQueries.pipelines, refetchInterval: 10_000 });
  const logComponents = useQuery({ ...dashboardQueries.logComponents(), refetchInterval: 10_000 });
  const [brokerPipeline, setBrokerPipeline] = useState<string | null>(null);
  const namedPipelines = (pipelines.data ?? []).filter((pipeline) => pipeline.pipeline.trim());
  const samples = metrics.data?.samples ?? [];
  const recent = latest(samples);
  const runnerCalls = samples.map((sample) =>
    Object.values(sample.runners).reduce((total, runner) => total + runner.calls, 0),
  );
  const admitted = samples.reduce((total, sample) => total + sample.admitted, 0);
  const outcomeTotal = samples.reduce((total, sample) => total + sum(sample.pipelineOutcomes), 0);
  const runnerTotals = aggregateRunners(samples);
  const brokerSummary = deriveBrokerSummary(samples, brokerPipeline ?? undefined);
  return (
    <Shell>
      <Stack gap="xl">
        <Group justify="space-between" align="end">
          <div>
            <Text className="eyebrow">LIVE SYSTEM</Text>
            <Title order={1}>Bridge overview</Title>
            <Text c="dimmed" mt={5}>
              Recent pipeline activity and execution history
            </Text>
          </div>
          <Button
            variant="light"
            leftSection={<IconRefresh size={16} />}
            onClick={() => {
              void metrics.refetch();
              void runs.refetch();
            }}
          >
            Refresh
          </Button>
        </Group>
        {metrics.isError || runs.isError ? (
          <Card className="panel">
            <Text c="red">
              Dashboard API is unavailable. Check that the dashboard is enabled and reachable.
            </Text>
          </Card>
        ) : null}
        {logComponents.isError ? (
          <Card className="panel">
            <Text c="red">Could not load component logs.</Text>
          </Card>
        ) : null}
        {namedPipelines.length ? (
          <Card className="panel" padding={0}>
            <Group justify="space-between" p="lg">
              <div>
                <Text className="eyebrow">PIPELINES</Text>
                <Title order={3}>Pipeline status</Title>
              </div>
              <Text size="sm" c="dimmed">
                {namedPipelines.length} configured
              </Text>
            </Group>
            <Table horizontalSpacing="lg" verticalSpacing="sm">
              <Table.Thead>
                <Table.Tr>
                  <Table.Th>Pipeline</Table.Th>
                  <Table.Th>State</Table.Th>
                  <Table.Th>Restarts</Table.Th>
                </Table.Tr>
              </Table.Thead>
              <Table.Tbody>
                {namedPipelines.map((pipeline) => (
                  <Table.Tr key={pipeline.pipeline}>
                    <Table.Td>{pipeline.pipeline}</Table.Td>
                    <Table.Td>
                      <Status value={pipeline.state} />
                    </Table.Td>
                    <Table.Td>{pipeline.restarts.toLocaleString()}</Table.Td>
                  </Table.Tr>
                ))}
              </Table.Tbody>
            </Table>
          </Card>
        ) : null}
        {brokerSummary ? (
          <Card className="panel" padding={0}>
            <Group justify="space-between" p="lg" align="end">
              <div>
                <Text className="eyebrow">BROKER</Text>
                <Title order={3}>Derived events</Title>
              </div>
              {namedPipelines.length > 1 ? (
                <Select
                  aria-label="Filter broker queues by pipeline"
                  placeholder="All pipelines"
                  clearable
                  data={namedPipelines.map((item) => ({
                    value: item.pipeline,
                    label: item.pipeline,
                  }))}
                  value={brokerPipeline}
                  onChange={setBrokerPipeline}
                  w={220}
                />
              ) : null}
            </Group>
            {brokerSummary.filterUnavailable ? (
              <Text c="dimmed" size="sm" px="lg" pb="sm">
                Pipeline filtering is unavailable for broker queues without a pipeline/topic key.
              </Text>
            ) : null}
            <div className="table-wrap">
              <Table horizontalSpacing="lg" verticalSpacing="sm">
                <Table.Thead>
                  <Table.Tr>
                    <Table.Th>Queue</Table.Th>
                    <Table.Th>Pending</Table.Th>
                    <Table.Th>Delayed</Table.Th>
                    <Table.Th>Dead</Table.Th>
                  </Table.Tr>
                </Table.Thead>
                <Table.Tbody>
                  {brokerSummary.queues.map((queue) => (
                    <Table.Tr key={queue.key}>
                      <Table.Td>
                        {queue.pipeline ? `${queue.pipeline} · ` : ""}
                        {queue.topic}
                      </Table.Td>
                      <Table.Td>{queue.pending.toLocaleString()}</Table.Td>
                      <Table.Td>{queue.delayed.toLocaleString()}</Table.Td>
                      <Table.Td>
                        {queue.dead > 0 ? (
                          <Anchor component={Link} to="/dead-events" c="red" fw={700}>
                            {queue.dead.toLocaleString()}
                          </Anchor>
                        ) : (
                          queue.dead.toLocaleString()
                        )}
                      </Table.Td>
                    </Table.Tr>
                  ))}
                  {!brokerSummary.queues.length ? (
                    <Table.Tr>
                      <Table.Td colSpan={4}>
                        <Text c="dimmed" ta="center" py="md">
                          No broker queues for this pipeline.
                        </Text>
                      </Table.Td>
                    </Table.Tr>
                  ) : null}
                </Table.Tbody>
              </Table>
            </div>
            <Group px="lg" py="md" gap="xl" wrap="wrap">
              <Text size="sm">
                Events stored{" "}
                <Text span fw={700}>
                  {brokerSummary.stored.toLocaleString()}
                </Text>
              </Text>
              <Text size="sm">
                Events failed{" "}
                <Text span fw={700}>
                  {brokerSummary.failed.toLocaleString()}
                </Text>
              </Text>
              <Text size="sm">
                Commit errors{" "}
                <Text span fw={700}>
                  {brokerSummary.commitErrors.toLocaleString()}
                </Text>
              </Text>
              <Text size="sm">
                Checkpoint failures{" "}
                <Text span fw={700}>
                  {brokerSummary.checkpointFailures.toLocaleString()}
                </Text>
              </Text>
            </Group>
          </Card>
        ) : null}
        <SimpleGrid cols={{ base: 1, xs: 2, lg: 4 }}>
          <Card className="metric-card">
            <Text c="dimmed" size="sm">
              Admitted · window
            </Text>
            <Group justify="space-between" align="end">
              <Title order={2}>{admitted.toLocaleString()}</Title>
              <Sparkline values={samples.map((s) => s.admitted)} />
            </Group>
            <Text size="xs" c="dimmed">
              {metrics.data
                ? `${(metrics.data.windowMs / 60_000).toFixed(0)} min rolling window`
                : "Collecting samples"}
            </Text>
          </Card>
          <Card className="metric-card">
            <Text c="dimmed" size="sm">
              Runner calls
            </Text>
            <Group justify="space-between" align="end">
              <Title order={2}>{runnerCalls.reduce((a, b) => a + b, 0).toLocaleString()}</Title>
              <Sparkline values={runnerCalls} />
            </Group>
            <Text size="xs" c="dimmed">
              Average duration {duration(recent)}
            </Text>
          </Card>
          <Card className="metric-card">
            <Text c="dimmed" size="sm">
              Pipeline outcomes
            </Text>
            <Group justify="space-between">
              <Title order={2}>{outcomeTotal.toLocaleString()}</Title>
              <Text size="sm" c="teal">
                {sum(recent?.pipelineOutcomes)} latest
              </Text>
            </Group>
            <Text size="xs" c="dimmed">
              Settlements recorded locally
            </Text>
          </Card>
          <Card className="metric-card">
            <Text c="dimmed" size="sm">
              Process memory
            </Text>
            <Title order={2}>
              {recent ? `${(recent.heapAllocBytes / 1024 / 1024).toFixed(0)} MB` : "—"}
            </Title>
            <Text size="xs" c="dimmed">
              Heap allocation
              {recent?.rssAvailable
                ? ` · RSS ${(recent.processRssBytes / 1024 / 1024).toFixed(0)} MB`
                : ""}
            </Text>
          </Card>
        </SimpleGrid>
        <Card className="panel" padding={0}>
          <Group justify="space-between" p="lg">
            <div>
              <Text className="eyebrow">PIPELINE</Text>
              <Title order={3}>Runner performance</Title>
            </div>
            <Text size="sm" c="dimmed">
              Rolling window
            </Text>
          </Group>
          <div className="table-wrap">
            <Table horizontalSpacing="lg" verticalSpacing="sm">
              <Table.Thead>
                <Table.Tr>
                  <Table.Th>Runner</Table.Th>
                  <Table.Th>Calls</Table.Th>
                  <Table.Th>Avg duration</Table.Th>
                  <Table.Th>Peak duration</Table.Th>
                  <Table.Th>In flight</Table.Th>
                </Table.Tr>
              </Table.Thead>
              <Table.Tbody>
                {[...runnerTotals.entries()].map(([name, value]) => (
                  <Table.Tr key={name}>
                    <Table.Td ff="monospace">{name}</Table.Td>
                    <Table.Td>{value.calls}</Table.Td>
                    <Table.Td>
                      {value.calls ? `${(value.durationMs / value.calls).toFixed(0)} ms` : "—"}
                    </Table.Td>
                    <Table.Td>{value.maxMs ? `${value.maxMs.toFixed(0)} ms` : "—"}</Table.Td>
                    <Table.Td>{value.inFlight}</Table.Td>
                  </Table.Tr>
                ))}
                {!runnerTotals.size ? (
                  <Table.Tr>
                    <Table.Td colSpan={5}>
                      <Text ta="center" c="dimmed" py="lg">
                        Waiting for runner metrics.
                      </Text>
                    </Table.Td>
                  </Table.Tr>
                ) : null}
              </Table.Tbody>
            </Table>
          </div>
        </Card>
        <Card className="panel" padding={0}>
          <Group justify="space-between" p="lg">
            <div>
              <Text className="eyebrow">APPLICATION LOGS</Text>
              <Title order={3}>Source and runner components</Title>
            </div>
            <Text size="sm" c="dimmed">
              {logComponents.data?.length ?? 0} with retained records
            </Text>
          </Group>
          <div className="table-wrap">
            <Table highlightOnHover verticalSpacing="sm" horizontalSpacing="lg">
              <Table.Thead>
                <Table.Tr>
                  <Table.Th>Component</Table.Th>
                  <Table.Th>Records</Table.Th>
                  <Table.Th>Last record</Table.Th>
                  <Table.Th />
                </Table.Tr>
              </Table.Thead>
              <Table.Tbody>
                {(logComponents.data ?? []).map((component) => (
                  <Table.Tr key={component.id}>
                    <Table.Td>
                      <Text fw={600}>{component.type}</Text>
                      <Text size="xs" c="dimmed" ff="monospace">
                        {component.id}
                      </Text>
                    </Table.Td>
                    <Table.Td>{component.count.toLocaleString()}</Table.Td>
                    <Table.Td>{shortDate(component.lastRecord)}</Table.Td>
                    <Table.Td>
                      <Anchor
                        component={Link}
                        to={`/components/${encodeURIComponent(component.id)}`}
                      >
                        Open logs
                      </Anchor>
                    </Table.Td>
                  </Table.Tr>
                ))}
                {!logComponents.data?.length ? (
                  <Table.Tr>
                    <Table.Td colSpan={4}>
                      <Text ta="center" c="dimmed" py="lg">
                        No component records yet. Enable <code>captureLogs: true</code> on a source
                        or runner.
                      </Text>
                    </Table.Td>
                  </Table.Tr>
                ) : null}
              </Table.Tbody>
            </Table>
          </div>
        </Card>
        <Card className="panel" padding={0}>
          <Group justify="space-between" p="lg">
            <div>
              <Text className="eyebrow">HISTORY</Text>
              <Title order={3}>Recent executions</Title>
            </div>
            <Text size="sm" c="dimmed">
              {runs.data?.total ?? 0} retained
            </Text>
            <Anchor component={Link} to="/runs">
              View all executions
            </Anchor>
          </Group>
          {runs.isLoading ? (
            <Group justify="center" p="xl">
              <Loader color="teal" />
            </Group>
          ) : (
            <div className="table-wrap">
              <Table striped={false} highlightOnHover verticalSpacing="sm" horizontalSpacing="lg">
                <Table.Thead>
                  <Table.Tr>
                    <Table.Th>Repository / commit</Table.Th>
                    <Table.Th>Started</Table.Th>
                    <Table.Th>Duration</Table.Th>
                    {namedPipelines.length ? <Table.Th>Pipeline</Table.Th> : null}
                    <Table.Th>{namedPipelines.length ? "Stages" : "Pipeline"}</Table.Th>
                    <Table.Th>Outcome</Table.Th>
                    <Table.Th>Logs</Table.Th>
                    <Table.Th />
                  </Table.Tr>
                </Table.Thead>
                <Table.Tbody>
                  {(runs.data?.runs ?? []).slice(0, 10).map((run) => (
                    <Table.Tr key={run.id}>
                      <Table.Td>
                        <Text fw={600} size="sm" lineClamp={1}>
                          {run.repositoryUrl || "Docker execution"}
                        </Text>
                        <Text size="xs" c="dimmed" ff="monospace">
                          {run.commit?.slice(0, 10) || run.id.slice(0, 8)}
                        </Text>
                      </Table.Td>
                      {namedPipelines.length ? <Table.Td>{run.pipeline || "—"}</Table.Td> : null}
                      <Table.Td>
                        <Text size="sm">{shortDate(run.startedAt)}</Text>
                      </Table.Td>
                      <Table.Td>
                        <Text
                          size="sm"
                          ff="monospace"
                          style={{ fontVariantNumeric: "tabular-nums" }}
                        >
                          {formatExecutionDuration(run.startedAt, run.finishedAt)}
                        </Text>
                      </Table.Td>
                      <Table.Td>
                        {run.stages?.length ? (
                          <PipelineTimeline run={run} compact />
                        ) : (
                          <Text size="sm" c="dimmed" aria-label="Pipeline stages unavailable">
                            —
                          </Text>
                        )}
                      </Table.Td>
                      <Table.Td>
                        <Status value={run.outcome} />
                      </Table.Td>
                      <Table.Td>
                        <Text size="sm">
                          {(run.logBytes / 1024).toFixed(1)} KB{run.truncated ? " · capped" : ""}
                        </Text>
                      </Table.Td>
                      <Table.Td>
                        <Anchor
                          component={Link}
                          to={`/runs/${encodeURIComponent(run.id)}`}
                          aria-label="Open execution"
                        >
                          <IconArrowUpRight size={17} />
                        </Anchor>
                      </Table.Td>
                    </Table.Tr>
                  ))}
                  {!runs.data?.runs.length ? (
                    <Table.Tr>
                      <Table.Td colSpan={namedPipelines.length ? 8 : 7}>
                        <Text ta="center" c="dimmed" py="xl">
                          No captured executions yet. Enable `captureOutput` on a Docker runner to
                          record live output.
                        </Text>
                      </Table.Td>
                    </Table.Tr>
                  ) : null}
                </Table.Tbody>
              </Table>
            </div>
          )}
        </Card>
        <Text size="xs" c="dimmed">
          {metrics.isFetching || runs.isFetching
            ? "Updating…"
            : `Updated ${samples.length ? shortDate(samples.at(-1)!.at) : "when metrics arrive"}`}
        </Text>
      </Stack>
    </Shell>
  );
}
