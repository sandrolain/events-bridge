import { useQuery } from "@tanstack/react-query";
import {
  Anchor,
  Button,
  Card,
  Group,
  Loader,
  Pagination,
  Select,
  Stack,
  Table,
  Text,
  TextInput,
  Title,
} from "@mantine/core";
import { Link, useNavigate, useSearch } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { dashboardQueries } from "../api";
import { formatExecutionDuration } from "../run-format";
import {
  buildRunsQuery,
  runOutcomes,
  toDateParam,
  toLocalInputValue,
  nextSearchOnFilterChange,
} from "../run-filters";
import { PipelineTimeline } from "../components/PipelineTimeline";
import { Shell } from "../components/Shell";
import { Status } from "../components/Status";

export function Runs() {
  const search = useSearch({ from: "/runs" });
  const navigate = useNavigate({ from: "/runs" });
  const [q, setQ] = useState(search.q ?? "");
  useEffect(() => setQ(search.q ?? ""), [search.q]);
  useEffect(() => {
    const timer = window.setTimeout(() => {
      if (q !== (search.q ?? ""))
        void navigate({ search: (old) => ({ ...old, q: q || undefined, page: 1 }) });
    }, 300);
    return () => window.clearTimeout(timer);
  }, [q, search.q, navigate]);
  const query = buildRunsQuery(search);
  const invalidRange = Boolean(
    search.since && search.until && Date.parse(search.since) > Date.parse(search.until),
  );
  const pipelines = useQuery({ ...dashboardQueries.pipelines, staleTime: 30_000 });
  const namedPipelines = (pipelines.data ?? []).filter((item) => item.pipeline.trim());
  const hasNamedPipelines = namedPipelines.length > 0;
  const runs = useQuery({ ...dashboardQueries.runs(query), enabled: !invalidRange });
  const filtered = Boolean(
    search.pipeline || search.outcome || search.q || search.since || search.until,
  );
  const update = (patch: Partial<typeof search>) =>
    navigate({ search: (old) => nextSearchOnFilterChange(old, patch) });
  const outOfRange = Boolean(
    runs.data && runs.data.total > 0 && (search.page ?? 1) > Math.ceil(runs.data.total / 25),
  );
  return (
    <Shell>
      <Stack gap="lg">
        <div>
          <Text className="eyebrow">HISTORY</Text>
          <Title order={1}>Executions</Title>
          <Text c="dimmed" mt={5}>
            Browse retained pipeline executions.
          </Text>
        </div>
        <Card className="panel">
          <Group align="end" grow wrap="wrap">
            {hasNamedPipelines ? (
              <Select
                label="Pipeline"
                clearable
                data={namedPipelines.map((item) => ({
                  value: item.pipeline,
                  label: item.pipeline,
                }))}
                value={search.pipeline ?? null}
                onChange={(pipeline) => update({ pipeline: pipeline ?? undefined })}
              />
            ) : null}
            <Select
              label="Outcome"
              clearable
              data={runOutcomes.map((value) => ({
                value,
                label: value
                  .replaceAll("_", " ")
                  .replace(/\b\w/g, (letter) => letter.toUpperCase()),
              }))}
              value={search.outcome ?? null}
              onChange={(outcome) => update({ outcome: outcome ?? undefined })}
            />
            <TextInput
              label="Search repository or commit"
              value={q}
              onChange={(event) => setQ(event.currentTarget.value)}
            />
            <TextInput
              type="datetime-local"
              label="Since"
              error={invalidRange ? "Since must be before Until" : undefined}
              aria-describedby={invalidRange ? "run-date-range-error" : undefined}
              value={toLocalInputValue(search.since)}
              onChange={(event) => update({ since: toDateParam(event.currentTarget.value) })}
            />
            <TextInput
              type="datetime-local"
              label="Until"
              error={invalidRange ? "Since must be before Until" : undefined}
              aria-describedby={invalidRange ? "run-date-range-error" : undefined}
              value={toLocalInputValue(search.until)}
              onChange={(event) => update({ until: toDateParam(event.currentTarget.value) })}
            />
          </Group>
        </Card>
        {invalidRange ? (
          <Text id="run-date-range-error" c="red" role="alert">
            Since must be before Until
          </Text>
        ) : null}
        {runs.isError ? (
          <Card className="panel">
            <Text c="red">Could not load executions.</Text>
          </Card>
        ) : null}
        {runs.isLoading ? (
          <Group justify="center" p="xl">
            <Loader color="teal" aria-label="Loading executions" />
          </Group>
        ) : outOfRange ? (
          <Card className="panel">
            <Stack align="center">
              <Text c="dimmed">This page is out of range.</Text>
              <Button onClick={() => update({ page: 1 })}>Go to first page</Button>
            </Stack>
          </Card>
        ) : runs.data?.runs.length ? (
          <Card className="panel" padding={0}>
            <div className="table-wrap">
              <Table highlightOnHover verticalSpacing="sm" horizontalSpacing="lg">
                <Table.Thead>
                  <Table.Tr>
                    <Table.Th>Repository / commit</Table.Th>
                    <Table.Th>Started</Table.Th>
                    <Table.Th>Duration</Table.Th>
                    {hasNamedPipelines ? <Table.Th>Pipeline</Table.Th> : null}
                    <Table.Th>{hasNamedPipelines ? "Stages" : "Pipeline"}</Table.Th>
                    <Table.Th>Outcome</Table.Th>
                    <Table.Th>Logs</Table.Th>
                    <Table.Th />
                  </Table.Tr>
                </Table.Thead>
                <Table.Tbody>
                  {runs.data.runs.map((run) => (
                    <Table.Tr key={run.id}>
                      <Table.Td>
                        <Text fw={600} size="sm">
                          {run.repositoryUrl || "Docker execution"}
                        </Text>
                        <Text size="xs" c="dimmed" ff="monospace">
                          {run.commit?.slice(0, 10) || run.id.slice(0, 8)}
                        </Text>
                      </Table.Td>
                      <Table.Td>{new Date(run.startedAt).toLocaleString()}</Table.Td>
                      <Table.Td>{formatExecutionDuration(run.startedAt, run.finishedAt)}</Table.Td>
                      {hasNamedPipelines ? <Table.Td>{run.pipeline || "—"}</Table.Td> : null}
                      <Table.Td>
                        <PipelineTimeline run={run} compact />
                      </Table.Td>
                      <Table.Td>
                        <Status value={run.outcome} />
                      </Table.Td>
                      <Table.Td>
                        {(run.logBytes / 1024).toFixed(1)} KB{run.truncated ? " · capped" : ""}
                      </Table.Td>
                      <Table.Td>
                        <Anchor
                          component={Link}
                          to={`/runs/${encodeURIComponent(run.id)}`}
                          aria-label={`Open execution ${run.id}`}
                        >
                          Open
                        </Anchor>
                      </Table.Td>
                    </Table.Tr>
                  ))}
                </Table.Tbody>
              </Table>
            </div>
            <Group justify="center" p="md">
              <Pagination
                value={search.page ?? 1}
                total={Math.max(1, Math.ceil(runs.data.total / 25))}
                onChange={(page) => navigate({ search: (old) => ({ ...old, page }) })}
                getItemProps={(page) => ({
                  "aria-current": page === (search.page ?? 1) ? "page" : undefined,
                })}
              />
            </Group>
            <Text ta="center" size="xs" c="dimmed" pb="md">
              {runs.data.total} matching executions
            </Text>
          </Card>
        ) : (
          <Card className="panel">
            <Stack align="center">
              <Text c="dimmed">
                {filtered ? "No executions match these filters." : "No executions yet."}
              </Text>
              {filtered ? (
                <Button
                  variant="light"
                  onClick={() => {
                    setQ("");
                    void navigate({ search: { page: 1 } });
                  }}
                >
                  Clear filters
                </Button>
              ) : null}
            </Stack>
          </Card>
        )}
      </Stack>
    </Shell>
  );
}
