import { useEffect, useMemo, useRef, useState } from "react";
import {
  ActionIcon,
  Badge,
  Button,
  Group,
  SegmentedControl,
  Stack,
  Text,
  TextInput,
} from "@mantine/core";
import { IconCopy, IconDownload, IconArrowDown } from "@tabler/icons-react";
import { Link } from "@tanstack/react-router";
import {
  filterLogLines,
  formatLogAttributes,
  formatLogLine,
  parseLogLine,
  type LogLevel,
} from "../log-format";
import type { LogLine } from "../types";
import { boundedLogLines, scrollTopAfterPrepend } from "./log-viewer-state";

const DEFAULT_MAX_LOG_LINES = 1500;
const levelColors: Record<LogLevel, string> = {
  debug: "gray",
  info: "blue",
  warn: "yellow",
  error: "red",
};

export function filterVisibleLogLines(lines: LogLine[], query: string, level: LogLevel | "all") {
  return filterLogLines(lines, query, level);
}

export function LogViewer({
  lines,
  emptyMessage,
  overflow = false,
  onLoadOlder,
  hasOlder = false,
  loadingOlder = false,
  maxLines = DEFAULT_MAX_LOG_LINES,
  linkComponents = false,
  linkRuns = false,
}: {
  lines: LogLine[];
  emptyMessage: string;
  overflow?: boolean;
  onLoadOlder?: () => void;
  hasOlder?: boolean;
  loadingOlder?: boolean;
  maxLines?: number;
  linkComponents?: boolean;
  linkRuns?: boolean;
}) {
  const [query, setQuery] = useState("");
  const [level, setLevel] = useState<LogLevel | "all">("all");
  const [followTail, setFollowTail] = useState(true);
  const [copyStatus, setCopyStatus] = useState<"copied" | "failed" | null>(null);
  const containerRef = useRef<HTMLDivElement>(null);
  const boundedLines = boundedLogLines(lines, maxLines);
  const visibleLines = useMemo(
    () => filterVisibleLogLines(boundedLines, query, level),
    [boundedLines, level, query],
  );
  const exceededLimit = overflow;
  const previousHeight = useRef(0);
  const previousFirst = useRef(lines[0]?.sequence);
  const previousVisible = useRef<LogLine[]>(visibleLines);

  useEffect(() => {
    const element = containerRef.current;
    const prepended =
      lines.length > 0 &&
      previousFirst.current !== undefined &&
      lines[0]!.sequence < previousFirst.current;
    if (element && prepended && !followTail) {
      const oldSequences = new Set(previousVisible.current.map((line) => line.sequence));
      const prependedRows = [...element.querySelectorAll<HTMLElement>(".log-row")].filter((row) => {
        const sequence = Number(row.getAttribute("data-sequence"));
        return !oldSequences.has(sequence);
      });
      const prependedHeight = prependedRows.reduce((height, row) => height + row.offsetHeight, 0);
      element.scrollTop = scrollTopAfterPrepend(element.scrollTop, prependedHeight);
    }
    if (element) previousHeight.current = element.scrollHeight;
    previousFirst.current = lines[0]?.sequence;
    previousHeight.current = element?.scrollHeight ?? 0;
    previousVisible.current = visibleLines;
  }, [lines, followTail, visibleLines]);

  useEffect(() => {
    if (followTail && containerRef.current) {
      containerRef.current.scrollTop = containerRef.current.scrollHeight;
    }
  }, [followTail, visibleLines]);

  async function copyVisible() {
    try {
      if (!navigator.clipboard?.writeText) throw new Error("Clipboard unavailable");
      await navigator.clipboard.writeText(visibleLines.map(formatLogLine).join("\n"));
      setCopyStatus("copied");
    } catch {
      setCopyStatus("failed");
    }
    window.setTimeout(() => setCopyStatus(null), 1500);
  }

  function downloadVisible() {
    const blob = new Blob([visibleLines.map(formatLogLine).join("\n")], {
      type: "text/plain;charset=utf-8",
    });
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = "logs.log";
    anchor.click();
    URL.revokeObjectURL(url);
  }

  return (
    <Stack gap="sm" mt="md">
      <Group align="end" justify="space-between" wrap="wrap">
        <TextInput
          label="Search logs"
          placeholder="Search message or attributes"
          value={query}
          onChange={(event) => setQuery(event.currentTarget.value)}
          w={{ base: "100%", sm: 300 }}
        />
        <SegmentedControl
          aria-label="Filter logs by level"
          value={level}
          onChange={(value) => setLevel(value as LogLevel | "all")}
          data={[
            { label: "All", value: "all" },
            { label: "Debug", value: "debug" },
            { label: "Info", value: "info" },
            { label: "Warn", value: "warn" },
            { label: "Error", value: "error" },
          ]}
        />
        <Group gap="xs">
          <ActionIcon
            variant="light"
            aria-label="Copy visible log lines"
            disabled={!visibleLines.length}
            onClick={() => void copyVisible()}
          >
            <IconCopy size={16} />
          </ActionIcon>
          <ActionIcon
            variant="light"
            aria-label="Download visible log lines"
            disabled={!visibleLines.length}
            onClick={downloadVisible}
          >
            <IconDownload size={16} />
          </ActionIcon>
        </Group>
      </Group>
      <Group justify="space-between" align="center">
        <Text size="xs" c="dimmed" aria-live="polite">
          {visibleLines.length} visible / {lines.length} total lines
          {copyStatus === "copied" ? " · Copied" : copyStatus === "failed" ? " · Copy failed" : ""}
        </Text>
        {followTail ? (
          <Badge color="teal" variant="light" aria-live="polite">
            Following tail
          </Badge>
        ) : (
          <Button
            size="compact-xs"
            variant="light"
            leftSection={<IconArrowDown size={14} />}
            onClick={() => {
              setFollowTail(true);
              if (containerRef.current) {
                containerRef.current.scrollTop = containerRef.current.scrollHeight;
                containerRef.current.focus();
              }
            }}
          >
            Follow tail
          </Button>
        )}
      </Group>
      {exceededLimit ? (
        <Text c="yellow" size="sm" role="status">
          Log memory limit reached; older lines were dropped. Showing the most recent{" "}
          {maxLines.toLocaleString()} lines.
        </Text>
      ) : null}
      {hasOlder && onLoadOlder ? (
        <Button size="compact-sm" variant="light" onClick={onLoadOlder} loading={loadingOlder}>
          Load older records
        </Button>
      ) : null}
      <div
        ref={containerRef}
        className="terminal log-viewer"
        role="log"
        tabIndex={0}
        aria-label="Log output"
        aria-live="polite"
        onScroll={(event) => {
          const element = event.currentTarget;
          const atBottom = element.scrollHeight - element.scrollTop - element.clientHeight < 24;
          if (!atBottom && followTail) setFollowTail(false);
          if (atBottom && !followTail) setFollowTail(true);
        }}
      >
        {visibleLines.length ? (
          visibleLines.map((line) => {
            const parsed = parseLogLine(line);
            return (
              <div className="log-row" key={line.sequence} data-sequence={line.sequence}>
                <time className="log-time" dateTime={line.at}>
                  {new Date(line.at).toLocaleTimeString()}
                </time>
                <Badge color={levelColors[parsed.level]} variant="light" size="xs">
                  {parsed.level}
                </Badge>
                {linkComponents && parsed.componentId ? (
                  <Link
                    to="/components/$componentId"
                    params={{ componentId: parsed.componentId }}
                    aria-label={`Open component ${parsed.component}`}
                  >
                    <Badge color="gray" variant="outline" size="xs" className="log-component">
                      {parsed.component}
                    </Badge>
                  </Link>
                ) : (
                  <Badge color="gray" variant="outline" size="xs" className="log-component">
                    {parsed.component}
                  </Badge>
                )}
                <span className="log-message">{parsed.message}</span>
                {parsed.attributes.length ? (
                  <span className="log-attributes">{formatLogAttributes(parsed.attributes)}</span>
                ) : null}
                {linkRuns && parsed.runId ? (
                  <Link
                    to="/runs/$runId"
                    params={{ runId: parsed.runId }}
                    aria-label={`Open run ${parsed.runId}`}
                  >
                    run
                  </Link>
                ) : null}
              </div>
            );
          })
        ) : (
          <Text c="dimmed">
            {lines.length ? "No log lines match these filters." : emptyMessage}
          </Text>
        )}
      </div>
    </Stack>
  );
}
