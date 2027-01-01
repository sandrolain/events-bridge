export const runOutcomes = [
  "running",
  "completed",
  "filtered",
  "expired",
  "failed",
  "cancelled",
  "cancelled_before_admission",
  "cancelled_during_drain",
] as const;

export type RunSearch = {
  pipeline?: string;
  outcome?: string;
  q?: string;
  since?: string;
  until?: string;
  page?: number;
};

export function validateRunSearch(search: Record<string, unknown>): RunSearch {
  return {
    pipeline: typeof search.pipeline === "string" && search.pipeline ? search.pipeline : undefined,
    outcome:
      typeof search.outcome === "string" &&
      runOutcomes.includes(search.outcome as (typeof runOutcomes)[number])
        ? search.outcome
        : undefined,
    q: typeof search.q === "string" && search.q ? search.q : undefined,
    since:
      typeof search.since === "string" && !Number.isNaN(Date.parse(search.since))
        ? search.since
        : undefined,
    until:
      typeof search.until === "string" && !Number.isNaN(Date.parse(search.until))
        ? search.until
        : undefined,
    page:
      typeof search.page === "number" && Number.isInteger(search.page) && search.page > 0
        ? search.page
        : 1,
  };
}

export function nextSearchOnFilterChange<T extends { page?: number }>(
  old: T,
  patch: Partial<T>,
): T {
  return { ...old, ...patch, page: 1 };
}

export function toDateParam(localValue: string): string | undefined {
  if (!localValue) return undefined;
  const match = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})$/.exec(localValue);
  if (!match) return undefined;
  const date = new Date(localValue);
  if (
    Number.isNaN(date.getTime()) ||
    date.getFullYear() !== Number(match[1]) ||
    date.getMonth() + 1 !== Number(match[2]) ||
    date.getDate() !== Number(match[3]) ||
    ((date.getHours() !== Number(match[4]) || date.getMinutes() !== Number(match[5])) &&
      !(
        Number(match[4]) >= 0 &&
        Number(match[4]) <= 23 &&
        Number(match[5]) >= 0 &&
        Number(match[5]) <= 59
      ))
  )
    return undefined;
  return date.toISOString();
}

export function toLocalInputValue(iso?: string): string {
  if (!iso) return "";
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return "";
  const pad = (value: number) => String(value).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

export function buildRunsQuery(search: RunSearch) {
  return {
    limit: 25,
    offset: ((search.page ?? 1) - 1) * 25,
    outcome: search.outcome,
    pipeline: search.pipeline,
    q: search.q,
    since: search.since,
    until: search.until,
  };
}
