import { useQuery } from "@tanstack/react-query";
import { Anchor, Card, Group, Stack, Text, Title } from "@mantine/core";
import { Link, useParams } from "@tanstack/react-router";
import { dashboardQueries, formatLogData } from "../api";
import { Shell } from "../components/Shell";

export function ComponentLogs() {
  const { componentId } = useParams({ from: "/components/$componentId" });
  const logs = useQuery({ ...dashboardQueries.componentLogs(componentId), refetchInterval: 2_000 });
  return (
    <Shell>
      <Stack gap="lg">
        <Anchor component={Link} to="/" size="sm" c="dimmed">
          ← Dashboard
        </Anchor>
        <div>
          <Text className="eyebrow">APPLICATION LOGS</Text>
          <Title order={1}>Component records</Title>
          <Text c="dimmed" mt={5} ff="monospace">
            {componentId}
          </Text>
        </div>
        {logs.isError ? (
          <Card className="panel">
            <Text c="red">Could not load component logs.</Text>
          </Card>
        ) : null}
        <Card className="panel">
          <Group justify="space-between">
            <Title order={3}>Recent records</Title>
            <Text size="sm" c="dimmed">
              Refreshes every 2 seconds
            </Text>
          </Group>
          <pre className="terminal" aria-live="polite">
            {logs.data?.length
              ? logs.data.map((line) => (
                  <span key={line.sequence}>
                    <i>{new Date(line.at).toLocaleTimeString()}</i> {formatLogData(line.data)}
                  </span>
                ))
              : "No component records retained yet."}
          </pre>
        </Card>
      </Stack>
    </Shell>
  );
}
