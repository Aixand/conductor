import type { AutomationSource } from "@conductor/automation";
import { OperationViewError, operationViewId } from "@conductor/operations";
import { SentinelPolicyError } from "@conductor/operations/sentinel";
import { z } from "zod";
import type { OperationManagement } from "./index.js";

export function operationEventSource(
  operations: OperationManagement,
): AutomationSource {
  const route = operations.eventBinding;
  const bound = (source: Parameters<AutomationSource["observe"]>[0]) => {
    if (source.route !== route || source.input !== undefined)
      throw new OperationViewError(
        "source_route",
        "Use the retained operation event route.",
      );
    return operationViewId.parse(source.reference);
  };
  return {
    validate(source) {
      const id = operationViewId.parse(source.reference);
      if (
        source.input !== undefined ||
        (source.route && source.route !== route)
      )
        throw new OperationViewError(
          "source_route",
          "Use an exact operation in the configured activity scope.",
        );
      operations.validateReference(id);
      return { ...source, route };
    },
    async observe(source, checkpoint) {
      const after = z
        .int()
        .nonnegative()
        .parse(checkpoint === null ? 0 : Number(checkpoint));
      const id = bound(source);
      const query = { id, after, limit: 32 };
      const { page, origin } = await operations.automationEvents(query);
      return {
        checkpoint: String(page.nextAfter),
        ...(page.gap && { gap: "operation_retention_advanced" }),
        events: page.events.map(({ sequence, type, operation }) => ({
          id: String(sequence),
          lineage:
            operation.eventLineage ??
            (operation.automationOrigin ?? origin)?.lineage ??
            [],
          data: {
            id: operation.id,
            kind: operation.kind,
            phase: operation.phase,
            ownerState: operation.ownerState,
            admitted: operation.admitted,
            settled: operation.settled,
            type,
          },
        })),
      };
    },
    async authorizeDispatch(source, eventId) {
      try {
        const id = bound(source);
        const sequence = z.int().positive().parse(Number(eventId));
        const query = {
          id,
          after: sequence - 1,
          limit: 1,
        };
        return (
          (await operations.readEvents(query)).events[0]?.sequence === sequence
        );
      } catch (error) {
        if (
          (error instanceof SentinelPolicyError &&
            error.code === "policy_denied") ||
          (error instanceof OperationViewError &&
            ["not_found", "source_route"].includes(error.code))
        )
          return false;
        throw error;
      }
    },
  };
}
