import { Anchor, Button, Card, Group, Stack, Text, Title } from "@mantine/core";
import { Link, useParams } from "@tanstack/react-router";
import { LogViewer } from "../components/LogViewer";
import { Shell } from "../components/Shell";
import { useComponentLogs } from "../useComponentLogs";

export function ComponentLogs() {
  const { componentId } = useParams({ from: "/components/$componentId" });
  return <ComponentLogsContent key={componentId} componentId={componentId} />;
}

function ComponentLogsContent({ componentId }: { componentId: string }) {
  const logs = useComponentLogs(componentId);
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
        {logs.initialError ? (
          <Card className="panel">
            <Text c="red">Could not load component logs.</Text>
            <Button mt="sm" onClick={logs.reloadLatest}>
              Retry
            </Button>
          </Card>
        ) : null}
        <Card className="panel">
          <Group justify="space-between">
            <Title order={3}>Recent records</Title>
            <Text size="sm" c="dimmed">
              {logs.tailTrimmed ? "Live updates paused" : "Refreshes every 2 seconds"}
            </Text>
          </Group>
          {logs.pollingError || logs.olderError ? (
            <Text c="red" role="alert">
              Could not refresh component logs.
            </Text>
          ) : null}
          <LogViewer
            lines={logs.lines}
            maxLines={5000}
            hasOlder={logs.hasOlder}
            loadingOlder={logs.loadingOlder}
            onLoadOlder={logs.loadOlder}
            linkRuns
            emptyMessage={
              logs.initialLoading
                ? "Loading component records…"
                : "No component records retained yet."
            }
          />
          {logs.overflow ? (
            <Text c="yellow" size="sm" role="status">
              Log memory limit reached; records were dropped from the opposite end.
            </Text>
          ) : null}
          {logs.tailTrimmed ? (
            <Group justify="space-between" mt="sm">
              <Text c="yellow" size="sm" role="status">
                Live updates paused while browsing older records.
              </Text>
              <Button size="compact-sm" variant="light" onClick={logs.reloadLatest}>
                Jump to latest
              </Button>
            </Group>
          ) : null}
        </Card>
      </Stack>
    </Shell>
  );
}
