import { Badge, Group, Stack, Text } from "@mantine/core";
import type { Attempt, Run } from "../types";

function latestAttempt(attempts: Attempt[], runnerIndex: number) {
  return attempts
    .filter((attempt) => attempt.runnerIndex === runnerIndex)
    .sort((left, right) => left.number - right.number)
    .at(-1);
}

function streamForStage(stage: Run["stages"][number]) {
  return stage.kind === "runner"
    ? `slog:runner-${stage.index ?? 0}-${stage.type}`
    : `slog:source-${stage.type}-0`;
}

function matchingStreams(base: string, streams: string[] = []) {
  return streams.filter((stream) => stream === base || stream.startsWith(`${base}:attempt-`));
}

export function PipelineTimeline({
  run,
  compact = false,
  streams,
  onSelectStream,
}: {
  run: Run;
  compact?: boolean;
  streams?: string[];
  onSelectStream?: (streams: string[]) => void;
}) {
  const stages = run.stages ?? [];
  const attempts = run.attempts ?? [];
  const label = `Pipeline stages: ${stages.map((stage) => stage.type).join(", ")}`;

  if (!stages.length) {
    return (
      <Text size="sm" c="dimmed" aria-label="Pipeline stages unavailable">
        —
      </Text>
    );
  }

  if (compact) {
    return (
      <Group gap={5} wrap="nowrap" role="group" aria-label={label}>
        {stages.map((stage, index) => (
          <Group
            key={`${stage.kind}-${stage.index ?? 0}-${index}`}
            gap={5}
            wrap="nowrap"
            className="pipeline-compact-stage"
          >
            {index ? (
              <Text size="xs" c="dimmed" aria-hidden="true">
                →
              </Text>
            ) : null}
            <Badge size="sm" variant="light" color="gray" className="pipeline-compact-badge">
              {stage.type}
            </Badge>
          </Group>
        ))}
      </Group>
    );
  }

  return (
    <Group gap="xs" wrap="wrap" aria-label={label}>
      {stages.map((stage, index) => {
        const attempt =
          stage.kind === "runner" ? latestAttempt(attempts, stage.index ?? 0) : undefined;
        const stageState =
          stage.kind === "source"
            ? run.outcome === "running"
              ? attempts.length
                ? "completed"
                : "active"
              : "completed"
            : (attempt?.outcome ?? (run.outcome === "running" ? "waiting" : "unknown"));
        const stream = streamForStage(stage);
        const stageStreams = matchingStreams(stream, streams);
        const canSelect = Boolean(onSelectStream && stageStreams.length);
        const color =
          stageState === "completed" || stageState === "succeeded"
            ? "teal"
            : stageState === "running"
              ? "blue"
              : stageState === "failed" || stageState === "error" || stageState === "timeout"
                ? "red"
                : "gray";
        const content = (
          <Stack gap={2} align="start">
            <Group gap={5} wrap="nowrap">
              {index ? (
                <Text size="xs" c="dimmed" aria-hidden="true">
                  →
                </Text>
              ) : null}
              <Badge color={color} variant="light">
                {stage.type}
              </Badge>
            </Group>
            <Text size="xs" c="dimmed">
              {stage.kind} · {stageState}
              {attempt ? ` · ${attempt.durationMs} ms` : ""}
            </Text>
          </Stack>
        );

        return canSelect ? (
          <button
            key={`${stage.kind}-${stage.index ?? 0}-${index}`}
            type="button"
            className="pipeline-stage-button"
            aria-label={`Filter logs by ${stage.kind} ${stage.type}`}
            onClick={() => onSelectStream?.(stageStreams)}
          >
            {content}
          </button>
        ) : (
          <div key={`${stage.kind}-${stage.index ?? 0}-${index}`}>{content}</div>
        );
      })}
    </Group>
  );
}
