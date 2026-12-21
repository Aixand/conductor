import { setTimeout as delay } from "node:timers/promises";

export function readUntilAborted<T>(
  read: () => Promise<T>,
  signal?: AbortSignal,
): Promise<T> {
  signal?.throwIfAborted();
  if (!signal) return read();
  const pending = read();
  return new Promise((resolve, reject) => {
    const abort = () => reject(signal.reason);
    signal.addEventListener("abort", abort, { once: true });
    pending.then(
      (value) => {
        signal.removeEventListener("abort", abort);
        resolve(value);
      },
      (error) => {
        signal.removeEventListener("abort", abort);
        reject(error);
      },
    );
    if (signal.aborted) abort();
  });
}

export async function waitUntil<T>(
  timeout: number,
  initial: T,
  refresh: (previous: T, signal: AbortSignal) => Promise<T>,
  complete: (snapshot: T) => boolean,
) {
  const signal = AbortSignal.timeout(timeout);
  let snapshot = initial;
  while (!signal.aborted) {
    snapshot = await refresh(snapshot, signal);
    if (complete(snapshot)) return { timedOut: false, snapshot };
    try {
      await delay(200, undefined, { signal });
    } catch (error) {
      if (!signal.aborted) throw error;
    }
  }
  return { timedOut: true, snapshot };
}
