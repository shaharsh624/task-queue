// setTimeout as a promise, optionally cancellable. When `signal` aborts,
// the promise rejects with the signal's reason, so a handler that
// awaits it stops at that point instead of running to completion.
export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason);
    const t = setTimeout(resolve, ms);
    signal?.addEventListener(
      "abort",
      () => {
        clearTimeout(t);
        reject(signal.reason);
      },
      { once: true }
    );
  });
}
