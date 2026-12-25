import { useQuery } from "@tanstack/react-query";
import { Anchor, Card, Group, Select, Stack, Table, Text, Title } from "@mantine/core";
import { Link, useParams } from "@tanstack/react-router";
import { useEffect, useRef, useState } from "react";
import { dashboardQueries } from "../api";
import type { LogLine } from "../types";
import { LogViewer } from "../components/LogViewer";
import { PipelineTimeline } from "../components/PipelineTimeline";
import { Shell } from "../components/Shell";
import { Status } from "../components/Status";

export function RunDetail() {
  const { runId } = useParams({ from: "/runs/$runId" });
  const run = useQuery({ ...dashboardQueries.run(runId), refetchInterval: 10_000 });
  const [logs, setLogs] = useState<LogLine[]>([]);
  const [gap, setGap] = useState(false);
  const [connected, setConnected] = useState(false);
  const [jobFilter, setJobFilter] = useState<string[] | null>(null);
  const [droppedLogs, setDroppedLogs] = useState(false);
  const logsRef = useRef<LogLine[]>([]);
  useEffect(() => {
    logsRef.current = [];
    setLogs([]);
    setDroppedLogs(false);
    const source = new EventSource(`/api/v1/runs/${encodeURIComponent(runId)}/logs?after=0`);
    source.onopen = () => setConnected(true);
    source.onerror = () => setConnected(false);
    source.addEventListener("log", (event) => {
      const line = JSON.parse((event as MessageEvent).data) as LogLine;
      if (logsRef.current.some((item) => item.sequence === line.sequence)) return;
      if (logsRef.current.length >= 1500) setDroppedLogs(true);
      const next = [...logsRef.current, line].slice(-1500);
      logsRef.current = next;
      setLogs(next);
    });
    source.addEventListener("gap", () => setGap(true));
    return () => source.close();
  }, [runId]);
  const jobOptions = [...new Set(logs.map((line) => line.stream))]
    .sort((a, b) => a.localeCompare(b))
    .map((stream) => ({
      value: stream,
      label: stream.startsWith("slog:") ? stream.slice(5) : stream,
    }));
  const visibleLogs = jobFilter ? logs.filter((line) => jobFilter.includes(line.stream)) : logs;
  return (
    <Shell>
      <Stack gap="lg">
        <Anchor component={Link} to="/" size="sm" c="dimmed">
          ← All executions
        </Anchor>
        <Group justify="space-between" align="start">
          <div>
            <Text className="eyebrow">EXECUTION DETAIL</Text>
            <Title order={1}>{run.data?.repositoryUrl || "Docker execution"}</Title>
            <Text c="dimmed" mt={5} ff="monospace">
              {runId}
              {run.data?.pipeline ? ` · ${run.data.pipeline}` : ""}
              {run.data?.commit ? ` · ${run.data.commit}` : ""}
            </Text>
          </div>
          <Group>
            {run.data?.pipeline ? <Text size="sm">Pipeline: {run.data.pipeline}</Text> : null}
            <Status value={run.isError ? "error" : (run.data?.outcome ?? "loading")} />
          </Group>
        </Group>
        {run.isError ? (
          <Card className="panel">
            <Text c="red">
              Could not load this execution. It may have expired or the dashboard API is
              unavailable.
            </Text>
          </Card>
        ) : null}
        {run.data?.captureError ? (
          <Card className="panel">
            <Text c="yellow">Output capture issue: {run.data.captureError}</Text>
          </Card>
        ) : null}
        {gap ? (
          <Card className="panel">
            <Text c="yellow">
              Some older output expired from the replay window; showing retained logs.
            </Text>
          </Card>
        ) : null}
        <Card className="panel">
          <Group justify="space-between" align="start">
            <div>
              <Text className="eyebrow">PIPELINE</Text>
              <Title order={3}>Execution stages</Title>
            </div>
          </Group>
          {run.data ? (
            <PipelineTimeline
              run={run.data}
              streams={logs.map((line) => line.stream)}
              onSelectStream={setJobFilter}
            />
          ) : null}
        </Card>
        <Card className="panel">
          <Group justify="space-between">
            <Title order={3}>Runner attempts</Title>
            <Text size="sm" c="dimmed">
              Publication: {run.data?.publication ?? "—"}
            </Text>
          </Group>
          <Table mt="md">
            <Table.Thead>
              <Table.Tr>
                <Table.Th>Runner</Table.Th>
                <Table.Th>Attempt</Table.Th>
                <Table.Th>Duration</Table.Th>
                <Table.Th>Outcome</Table.Th>
              </Table.Tr>
            </Table.Thead>
            <Table.Tbody>
              {(run.data?.attempts ?? []).map((attempt) => (
                <Table.Tr key={`${attempt.runnerIndex}-${attempt.number}`}>
                  <Table.Td>
                    {attempt.runnerType} · #{attempt.runnerIndex + 1}
                  </Table.Td>
                  <Table.Td>{attempt.number}</Table.Td>
                  <Table.Td>{attempt.durationMs} ms</Table.Td>
                  <Table.Td>
                    <Status value={attempt.outcome} />
                    {attempt.error ? (
                      <Text size="xs" c="red">
                        {attempt.error}
                      </Text>
                    ) : null}
                  </Table.Td>
                </Table.Tr>
              ))}
              {!run.data?.attempts?.length ? (
                <Table.Tr>
                  <Table.Td colSpan={4}>
                    <Text c="dimmed" ta="center" py="md">
                      No attempt details.
                    </Text>
                  </Table.Td>
                </Table.Tr>
              ) : null}
            </Table.Tbody>
          </Table>
        </Card>
        <Card className="panel">
          <Group justify="space-between" align="end">
            <div>
              <Text className="eyebrow">PIPELINE JOBS</Text>
              <Title order={3}>Application logs</Title>
            </div>
            <Select
              label="Job"
              placeholder="All jobs"
              clearable
              searchable
              data={jobOptions}
              value={jobFilter?.[0] ?? null}
              onChange={(stream) => setJobFilter(stream ? [stream] : null)}
              w={{ base: "100%", sm: 320 }}
            />
          </Group>
          <Group justify="space-between" mt="sm">
            <Text size="xs" c={connected ? "teal" : "dimmed"}>
              {connected ? "Live stream connected" : "Reconnecting"} · {logs.length} retained lines
              · credentials redacted
            </Text>
          </Group>
          <LogViewer
            lines={visibleLogs}
            overflow={droppedLogs}
            linkComponents
            emptyMessage={
              logs.length
                ? "No records for this job yet."
                : run.data?.finishedAt
                  ? "This execution has no captured output."
                  : "Waiting for runner output…"
            }
          />
          {run.data?.truncated ? (
            <Text c="yellow" size="sm">
              Output limit reached; remaining output was dropped.
            </Text>
          ) : null}
        </Card>
      </Stack>
    </Shell>
  );
}
