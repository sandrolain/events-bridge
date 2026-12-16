import type { LogLine } from "../types";

export function boundedLogLines(lines: LogLine[], maxLines: number): LogLine[] {
  return lines.length > maxLines ? lines.slice(-maxLines) : lines;
}

export function scrollTopAfterPrepend(previousScrollTop: number, prependedHeight: number): number {
  return previousScrollTop + prependedHeight;
}
