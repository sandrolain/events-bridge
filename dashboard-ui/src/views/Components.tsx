import { useQuery } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { Anchor, Badge, Card, Loader, Select, Stack, Table, Text, Title } from "@mantine/core";
import { Link } from "@tanstack/react-router";
import { dashboardQueries } from "../api";
import type { LogComponent } from "../types";
import { Shell } from "../components/Shell";

export function componentHealth(
  component: LogComponent,
  now = Date.now(),
): "error" | "warn" | "healthy" {
  if (
    component.errorCount > 0 &&
    component.lastErrorAt &&
    now - Date.parse(component.lastErrorAt) <= 15 * 60_000 &&
    now >= Date.parse(component.lastErrorAt)
  )
    return "error";
  if (component.warnCount > 0) return "warn";
  return "healthy";
}
const relative = (value?: string) =>
  value
    ? new Intl.RelativeTimeFormat(undefined, { numeric: "auto" }).format(
        -Math.round((Date.now() - Date.parse(value)) / 60_000),
        "minute",
      )
    : "—";

export function Components() {
  const [now, setNow] = useState(Date.now);
  const [pipeline, setPipeline] = useState<string | null>(null);
  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 30_000);
    return () => window.clearInterval(timer);
  }, []);
  const pipelines = useQuery({ ...dashboardQueries.pipelines, staleTime: 30_000 });
  const namedPipelines = (pipelines.data ?? []).filter((item) => item.pipeline.trim());
  const components = useQuery({
    ...dashboardQueries.logComponents(pipeline ? { pipeline } : undefined),
    refetchInterval: 10_000,
  });
  return (
    <Shell>
      <Stack gap="lg">
        <div>
          <Text className="eyebrow">APPLICATION LOGS</Text>
          <Title order={1}>Components</Title>
          <Text c="dimmed" mt={5}>
            Component records and recent log health.
          </Text>
        </div>
        {namedPipelines.length ? (
          <Select
            label="Pipeline"
            clearable
            data={namedPipelines.map((item) => ({ value: item.pipeline, label: item.pipeline }))}
            value={pipeline}
            onChange={setPipeline}
          />
        ) : null}
        {components.isError ? (
          <Card className="panel">
            <Text c="red">Could not load components.</Text>
          </Card>
        ) : null}
        {components.isLoading ? (
          <Loader color="teal" aria-label="Loading components" />
        ) : (
          <Card className="panel" padding={0}>
            <div className="table-wrap">
              <Table highlightOnHover>
                <Table.Thead>
                  <Table.Tr>
                    {namedPipelines.length ? <Table.Th>Pipeline</Table.Th> : null}
                    <Table.Th>Type</Table.Th>
                    <Table.Th>ID</Table.Th>
                    <Table.Th>Records</Table.Th>
                    <Table.Th>Health</Table.Th>
                    <Table.Th>Warnings</Table.Th>
                    <Table.Th>Errors</Table.Th>
                    <Table.Th>Last error</Table.Th>
                  </Table.Tr>
                </Table.Thead>
                <Table.Tbody>
                  {(components.data ?? []).map((component) => {
                    const health = componentHealth(component, now);
                    return (
                      <Table.Tr key={component.id}>
                        {namedPipelines.length ? (
                          <Table.Td>{component.pipeline || "—"}</Table.Td>
                        ) : null}
                        <Table.Td>{component.type}</Table.Td>
                        <Table.Td>
                          <Anchor
                            component={Link}
                            to={`/components/${encodeURIComponent(component.id)}`}
                            ff="monospace"
                          >
                            {component.id}
                          </Anchor>
                        </Table.Td>
                        <Table.Td>{component.count.toLocaleString()}</Table.Td>
                        <Table.Td>
                          <Badge
                            color={
                              health === "error" ? "red" : health === "warn" ? "yellow" : "teal"
                            }
                            variant="light"
                          >
                            {health}
                          </Badge>
                        </Table.Td>
                        <Table.Td>{component.warnCount.toLocaleString()}</Table.Td>
                        <Table.Td>{component.errorCount.toLocaleString()}</Table.Td>
                        <Table.Td>{relative(component.lastErrorAt)}</Table.Td>
                      </Table.Tr>
                    );
                  })}
                  {!components.data?.length && !components.isError ? (
                    <Table.Tr>
                      <Table.Td colSpan={namedPipelines.length ? 8 : 7}>
                        <Text ta="center" c="dimmed" py="lg">
                          No components with retained records.
                        </Text>
                      </Table.Td>
                    </Table.Tr>
                  ) : null}
                </Table.Tbody>
              </Table>
            </div>
          </Card>
        )}
      </Stack>
    </Shell>
  );
}
