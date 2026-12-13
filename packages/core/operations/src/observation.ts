import { setTimeout as delay } from "node:timers/promises";
import { z } from "zod";

export const operationPageSchema = z.strictObject({
  after: z.int().nonnegative().default(0),
  limit: z.int().min(1).max(100).default(50),
});

export const operationWaitTimeout = z.int().min(1).max(30_000).default(5_000);

/** Poll an authoritative read without extending the caller's deadline on slow observations. */
export async function waitForObservation<Observation>(
  observation: () => Promise<Observation>,
  settled: (current: Observation) => boolean,
  timeout: number,
) {
  const deadline = AbortSignal.timeout(operationWaitTimeout.parse(timeout));
  const expired = Symbol("deadline");
  const untilDeadline = new Promise<typeof expired>((resolve) => {
    deadline.addEventListener("abort", () => resolve(expired), { once: true });
  });
  let last: Observation | null = null;
  while (!deadline.aborted) {
    const current = await Promise.race([observation(), untilDeadline]);
    if (current === expired) break;
    last = current;
    if (settled(current)) return { timedOut: false, observation: current };
    await delay(100, undefined, { signal: deadline }).catch(
      (error: unknown) => {
        if (!deadline.aborted) throw error;
      },
    );
  }
  return { timedOut: true, observation: last };
}
