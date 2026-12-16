import type { LogLine } from "./types";

export type ComponentLogsState = {
  lines: LogLine[];
  hasOlder: boolean;
  initialLoading: boolean;
  initialError: boolean;
  pollingError: boolean;
  loadingOlder: boolean;
  olderError: boolean;
  overflow: boolean;
  tailTrimmed: boolean;
};

export const initialState = (): ComponentLogsState => ({
  lines: [],
  hasOlder: false,
  initialLoading: true,
  initialError: false,
  pollingError: false,
  loadingOlder: false,
  olderError: false,
  overflow: false,
  tailTrimmed: false,
});

const uniqueBySequence = (lines: LogLine[]) => [
  ...new Map(lines.map((line) => [line.sequence, line])).values(),
];

export function applyInitialWindow(
  state: ComponentLogsState,
  lines: LogLine[],
  limit: number,
  maxRecords: number,
): ComponentLogsState {
  const unique = uniqueBySequence(lines);
  const overflow = unique.length > maxRecords;
  return {
    ...state,
    lines: unique.slice(-maxRecords),
    hasOlder: lines.length === limit,
    initialLoading: false,
    initialError: false,
    overflow: state.overflow || overflow,
  };
}

export function applyPolled(
  state: ComponentLogsState,
  fresh: LogLine[],
  maxRecords: number,
  after: number | undefined = state.lines.at(-1)?.sequence,
  limit = 500,
): ComponentLogsState {
  if (state.lines.at(-1)?.sequence !== after) return state;
  if (state.initialError || !state.lines.length) {
    return { ...applyInitialWindow(state, fresh, limit, maxRecords), pollingError: false };
  }
  const known = new Set(state.lines.map((line) => line.sequence));
  const additions = uniqueBySequence(fresh).filter((line) => !known.has(line.sequence));
  if (!additions.length) return state.pollingError ? { ...state, pollingError: false } : state;
  const combined = [...state.lines, ...additions];
  return {
    ...state,
    lines: combined.slice(-maxRecords),
    overflow: state.overflow || combined.length > maxRecords,
    pollingError: false,
    initialError: false,
  };
}

export function applyOlder(
  state: ComponentLogsState,
  older: LogLine[],
  limit: number,
  maxRecords: number,
  before: number | undefined = state.lines[0]?.sequence,
): ComponentLogsState {
  if (state.lines[0]?.sequence !== before) return { ...state, loadingOlder: false };
  const known = new Set(state.lines.map((line) => line.sequence));
  const prepend = uniqueBySequence(older).filter((line) => !known.has(line.sequence));
  const merged = [...prepend, ...state.lines];
  return {
    ...state,
    lines: merged.slice(0, maxRecords),
    hasOlder: older.length === limit,
    loadingOlder: false,
    olderError: false,
    overflow: state.overflow || merged.length > maxRecords,
    tailTrimmed: state.tailTrimmed || merged.length > maxRecords,
  };
}

export function pollRequest(
  state: ComponentLogsState,
  limit: number,
): { limit: number; after?: number } | undefined {
  if (state.tailTrimmed) return undefined;
  const last = state.lines.at(-1);
  return last ? { limit, after: last.sequence } : { limit };
}

export function olderRequest(state: ComponentLogsState, limit: number) {
  const first = state.lines[0];
  return first ? { limit, before: first.sequence } : undefined;
}
