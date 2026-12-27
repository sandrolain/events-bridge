import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  Button,
  Card,
  Group,
  Loader,
  Pagination,
  Select,
  Stack,
  Table,
  Text,
  Title,
} from "@mantine/core";
import { useState } from "react";
import { dashboardMutations, dashboardQueries } from "../api";
import type { DeadEvent } from "../client/types.gen";
import { Shell } from "../components/Shell";

const PAGE_SIZE = 25;

export function confirmDeadEventDelete(
  id: string,
  confirmAction: (message: string) => boolean,
  deleteAction: () => void,
) {
  if (confirmAction(`Delete dead event ${id}? This cannot be undone.`)) deleteAction();
}

export function deadEventErrorMessage(error: unknown) {
  // The server answers errors with plain text, which the generated client throws as a string.
  const message =
    typeof error === "string"
      ? error
      : error &&
          typeof error === "object" &&
          "message" in error &&
          typeof error.message === "string"
        ? error.message
        : "";
  if (message.toLowerCase().includes("queue is full")) {
    return "The destination queue is full. The event remains in the dead queue.";
  }
  if (message.toLowerCase().includes("forbidden")) {
    return "Event management is disabled. Set dashboard.eventManagement: true to enable it.";
  }
  if (message.toLowerCase().includes("not found")) {
    return "This event or queue no longer exists. Refresh the dead queue and try again.";
  }
  return message || "Could not update the dead event. Please try again.";
}

const queueKey = (pipeline: string, topic: string) => JSON.stringify([pipeline, topic]);

export function DeadEvents() {
  const queryClient = useQueryClient();
  const queues = useQuery({ ...dashboardQueries.deadQueues, staleTime: 10_000 });
  const [selectedQueue, setSelectedQueue] = useState<string | null>(null);
  const [page, setPage] = useState(1);
  const activeQueue =
    selectedQueue ??
    (queues.data?.queues[0]
      ? queueKey(queues.data.queues[0].pipeline, queues.data.queues[0].topic)
      : null);
  const queue = queues.data?.queues.find(
    (item) => queueKey(item.pipeline, item.topic) === activeQueue,
  );
  // Removing the last row of the last page would otherwise leave an empty page.
  const pageCount = Math.max(1, Math.ceil((queue?.dead ?? 0) / PAGE_SIZE));
  if (page > pageCount) setPage(pageCount);
  const events = useQuery({
    ...dashboardQueries.deadEvents({
      pipeline: queue?.pipeline ?? "",
      topic: queue?.topic ?? "",
      limit: PAGE_SIZE,
      offset: (page - 1) * PAGE_SIZE,
    }),
    enabled: Boolean(queue),
  });
  const requeue = useMutation(dashboardMutations.requeueDeadEvent);
  const deleteEvent = useMutation(dashboardMutations.deleteDeadEvent);
  const refresh = async () => {
    await Promise.all([
      queryClient.invalidateQueries({ queryKey: dashboardQueries.deadQueues.queryKey }),
      queryClient.invalidateQueries({
        queryKey: dashboardQueries.deadEvents({
          pipeline: queue!.pipeline,
          topic: queue!.topic,
          limit: PAGE_SIZE,
          offset: (page - 1) * PAGE_SIZE,
        }).queryKey,
      }),
    ]);
  };
  const runAction = (event: DeadEvent, action: typeof requeue) => {
    requeue.reset();
    deleteEvent.reset();
    action.mutate(
      { body: { pipeline: event.pipeline, topic: event.topic, id: event.id } },
      { onSuccess: refresh },
    );
  };
  const error = requeue.error ?? deleteEvent.error;

  return (
    <Shell>
      <Stack gap="lg">
        <div>
          <Text className="eyebrow">EVENT MANAGEMENT</Text>
          <Title order={1}>Dead events</Title>
          <Text c="dimmed" mt={5}>
            Inspect, requeue, or remove events held in dead queues.
          </Text>
        </div>
        {queues.isError ? (
          <Card className="panel">
            <Text c="red" role="alert">
              Could not load dead queues.
            </Text>
          </Card>
        ) : null}
        {queues.isLoading ? (
          <Loader aria-label="Loading dead queues" />
        ) : queues.data ? (
          <>
            {!queues.data.managementEnabled ? (
              <Text role="status" c="dimmed">
                Requeue and delete are disabled. Set{" "}
                <Text component="code">dashboard.eventManagement: true</Text> to enable event
                management.
              </Text>
            ) : null}
            {queues.data.queues.length ? (
              <Select
                label="Dead queue"
                data={queues.data.queues.map((item) => ({
                  value: queueKey(item.pipeline, item.topic),
                  label: `${item.pipeline} · ${item.topic} (${item.dead})`,
                }))}
                value={activeQueue}
                onChange={(value) => {
                  setSelectedQueue(value);
                  setPage(1);
                  requeue.reset();
                  deleteEvent.reset();
                }}
              />
            ) : (
              <Card className="panel">
                <Text c="dimmed">No dead queues.</Text>
              </Card>
            )}
            {queue ? (
              <>
                {events.isError ? (
                  <Card className="panel">
                    <Text c="red" role="alert">
                      Could not load events for this queue.
                    </Text>
                  </Card>
                ) : null}
                {error ? (
                  <Text role="alert" c="red">
                    {deadEventErrorMessage(error)}
                  </Text>
                ) : null}
                {events.isLoading ? (
                  <Loader aria-label="Loading dead events" />
                ) : events.data?.length ? (
                  <Card className="panel" padding={0}>
                    <div className="table-wrap">
                      <Table highlightOnHover verticalSpacing="sm" horizontalSpacing="md">
                        <Table.Thead>
                          <Table.Tr>
                            <Table.Th>Event ID</Table.Th>
                            <Table.Th>Attempts</Table.Th>
                            <Table.Th>Created</Table.Th>
                            <Table.Th>Size</Table.Th>
                            <Table.Th>Metadata</Table.Th>
                            {queues.data.managementEnabled ? <Table.Th>Actions</Table.Th> : null}
                          </Table.Tr>
                        </Table.Thead>
                        <Table.Tbody>
                          {events.data.map((event) => (
                            <Table.Tr key={event.id}>
                              <Table.Td>
                                <Text ff="monospace" size="sm">
                                  {event.id}
                                </Text>
                              </Table.Td>
                              <Table.Td>{event.attempts}</Table.Td>
                              <Table.Td>{new Date(event.created).toLocaleString()}</Table.Td>
                              <Table.Td>{event.size.toLocaleString()} B</Table.Td>
                              <Table.Td>
                                <details>
                                  <summary>Show metadata</summary>
                                  {Object.keys(event.metadata).length ? (
                                    <dl>
                                      {Object.entries(event.metadata).map(([key, value]) => (
                                        <div key={key}>
                                          <dt>{key}</dt>
                                          <dd>{value}</dd>
                                        </div>
                                      ))}
                                    </dl>
                                  ) : (
                                    <Text size="sm" c="dimmed">
                                      No metadata.
                                    </Text>
                                  )}
                                </details>
                              </Table.Td>
                              {queues.data.managementEnabled ? (
                                <Table.Td>
                                  <Group gap="xs" wrap="nowrap">
                                    <Button
                                      size="xs"
                                      variant="light"
                                      loading={requeue.isPending || deleteEvent.isPending}
                                      onClick={() => runAction(event, requeue)}
                                      aria-label={`Requeue event ${event.id}`}
                                    >
                                      Requeue
                                    </Button>
                                    <Button
                                      size="xs"
                                      variant="subtle"
                                      color="red"
                                      loading={deleteEvent.isPending}
                                      onClick={() =>
                                        confirmDeadEventDelete(
                                          event.id,
                                          (message) => window.confirm(message),
                                          () => runAction(event, deleteEvent),
                                        )
                                      }
                                      aria-label={`Delete event ${event.id}`}
                                    >
                                      Delete
                                    </Button>
                                  </Group>
                                </Table.Td>
                              ) : null}
                            </Table.Tr>
                          ))}
                        </Table.Tbody>
                      </Table>
                    </div>
                    <Group justify="center" p="md">
                      <Pagination
                        value={page}
                        total={pageCount}
                        onChange={setPage}
                        getItemProps={(itemPage) => ({
                          "aria-current": itemPage === page ? "page" : undefined,
                        })}
                      />
                    </Group>
                    <Text ta="center" size="xs" c="dimmed" pb="md">
                      {queue.dead} dead events
                    </Text>
                  </Card>
                ) : !events.isError ? (
                  <Card className="panel">
                    <Text c="dimmed">No dead events in this queue.</Text>
                  </Card>
                ) : null}
              </>
            ) : null}
          </>
        ) : null}
      </Stack>
    </Shell>
  );
}
