import { z } from "zod";

export const maxAutomationLineage = 16;
export const automationOriginMetadata = "conductor.automation";
export const automationOriginSchema = z
  .strictObject({
    scope: z.string().min(1).max(128),
    scheduleId: z.uuid(),
    occurrenceId: z.uuid(),
    revision: z.int().positive(),
    lineage: z.array(z.uuid()).min(1).max(maxAutomationLineage),
  })
  .refine(({ lineage, scheduleId }) => lineage.at(-1) === scheduleId);

export type AutomationOrigin = z.output<typeof automationOriginSchema>;

export function combineAutomationOrigins(
  ...origins: (AutomationOrigin | null | undefined)[]
): AutomationOrigin | null {
  const available = origins.filter((origin) => origin != null);
  const [primary] = available;
  if (!primary || available.length === 1) return primary ?? null;
  // Keep a saturated branch saturated even when the other branches share IDs.
  const saturated = available.find(
    (origin) => origin.lineage.length === maxAutomationLineage,
  );
  if (saturated) return saturated;
  const ids = new Set(available.flatMap((origin) => origin.lineage));
  ids.delete(primary.scheduleId);
  return {
    ...primary,
    lineage: [
      ...Array.from(ids).slice(0, maxAutomationLineage - 1),
      primary.scheduleId,
    ],
  };
}
