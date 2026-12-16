import { useCallback, useEffect, useRef, useState } from "react";
import {
  applyInitialWindow,
  applyOlder,
  applyPolled,
  initialState,
  olderRequest,
  pollRequest,
  type ComponentLogsState,
} from "./component-logs-state";

const LIMIT = 500;
const MAX_RECORDS = 5000;

export function useComponentLogs(componentId: string) {
  const [state, setState] = useState<ComponentLogsState>(initialState);
  const stateRef = useRef(state);
  stateRef.current = state;
  const generation = useRef(0);
  const aborters = useRef(new Set<AbortController>());
  const fetchLogs = async (query: { limit: number; after?: number; before?: number }) => {
    const controller = new AbortController();
    aborters.current.add(controller);
    try {
      const { listComponentLogs } = await import("./client/sdk.gen");
      const { data } = await listComponentLogs({
        path: { id: componentId },
        query,
        signal: controller.signal,
        throwOnError: true,
      });
      return data;
    } finally {
      aborters.current.delete(controller);
    }
  };
  const update = (fn: (value: ComponentLogsState) => ComponentLogsState) =>
    setState((old) => {
      const next = fn(old);
      stateRef.current = next;
      return next;
    });

  useEffect(() => {
    const current = ++generation.current;
    let active = true;
    const valid = () => active && generation.current === current;
    setState(initialState());
    void fetchLogs({ limit: LIMIT })
      .then((lines) => {
        if (valid()) update((old) => applyInitialWindow(old, lines, LIMIT, MAX_RECORDS));
      })
      .catch(() => {
        if (valid()) update((old) => ({ ...old, initialLoading: false, initialError: true }));
      });
    const timer = window.setInterval(async () => {
      try {
        const request = pollRequest(stateRef.current, LIMIT);
        if (!request) return;
        const fresh = await fetchLogs(request);
        if (valid()) update((old) => applyPolled(old, fresh, MAX_RECORDS, request.after));
      } catch {
        if (valid()) update((old) => ({ ...old, pollingError: true }));
      }
    }, 2000);
    return () => {
      active = false;
      aborters.current.forEach((controller) => controller.abort());
      aborters.current.clear();
      clearInterval(timer);
    };
  }, [componentId]);

  const loadOlder = useCallback(async () => {
    const request = olderRequest(stateRef.current, LIMIT);
    if (!request || stateRef.current.loadingOlder || !stateRef.current.hasOlder) return;
    const requestGeneration = generation.current;
    update((old) => ({ ...old, loadingOlder: true, olderError: false }));
    try {
      const older = await fetchLogs(request);
      update((old) => {
        if (generation.current !== requestGeneration) return old;
        return applyOlder(old, older, LIMIT, MAX_RECORDS, request.before);
      });
    } catch {
      if (generation.current === requestGeneration)
        update((old) => ({ ...old, loadingOlder: false, olderError: true }));
    }
  }, [componentId]);

  const reloadLatest = useCallback(async () => {
    const requestGeneration = generation.current;
    try {
      const lines = await fetchLogs({ limit: LIMIT });
      if (generation.current === requestGeneration)
        update((old) => ({
          ...applyInitialWindow(old, lines, LIMIT, MAX_RECORDS),
          tailTrimmed: false,
        }));
    } catch {
      if (generation.current === requestGeneration)
        update((old) => ({ ...old, initialError: true }));
    }
  }, [componentId]);

  return { ...state, loadOlder, reloadLatest };
}
