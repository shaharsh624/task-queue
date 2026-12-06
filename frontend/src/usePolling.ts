import { useCallback, useEffect, useRef, useState } from "react";

// Polls `fetcher` every `intervalMs`, with three properties a naive
// setInterval doesn't have:
//
// 1. No overlapping requests. The next poll is scheduled only after the
//    previous one settles, so a slow API can't pile up requests.
// 2. No stale writes. Changing `key` (filter, page) or calling
//    refresh() tears down the old loop and aborts its in-flight
//    request, so an old response can never overwrite newer data.
// 3. Pausing stops the timer but still fetches once on key change or
//    refresh(), so the view stays consistent with the controls.
export function usePolling<T>(
  fetcher: (signal: AbortSignal) => Promise<T>,
  { intervalMs, enabled, key }: { intervalMs: number; enabled: boolean; key: string }
) {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [lastUpdated, setLastUpdated] = useState<Date | null>(null);
  const [nonce, setNonce] = useState(0);

  // Always call the latest fetcher without restarting the loop every
  // render (fetcher is usually an inline closure).
  const fetcherRef = useRef(fetcher);
  useEffect(() => {
    fetcherRef.current = fetcher;
  });

  useEffect(() => {
    const ctrl = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;

    const run = async () => {
      try {
        const result = await fetcherRef.current(ctrl.signal);
        if (ctrl.signal.aborted) return;
        setData(result);
        setError(null);
        setLastUpdated(new Date());
      } catch (err) {
        if (ctrl.signal.aborted) return;
        setError(err instanceof Error ? err.message : String(err));
      }
      if (enabled && !ctrl.signal.aborted) timer = setTimeout(run, intervalMs);
    };
    void run();

    return () => {
      ctrl.abort();
      clearTimeout(timer);
    };
  }, [key, enabled, intervalMs, nonce]);

  const refresh = useCallback(() => setNonce((n) => n + 1), []);
  return { data, error, lastUpdated, refresh };
}
