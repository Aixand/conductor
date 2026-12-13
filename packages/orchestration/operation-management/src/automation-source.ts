import type { AutomationSource } from "@conductor/automation";
import { OperationViewError, operationViewId } from "@conductor/operations";
import { z } from "zod";
import type { OperationManagement } from "./index.js";

export function operationEventSource(
  operations: OperationManagement,
): AutomationSource {
  const route = operations.eventBinding;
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
      operations.recorded(id);
      return { ...source, route };
    },
    async observe(source, checkpoint) {
      const after = z
        .int()
        .nonnegative()
        .parse(checkpoint === null ? 0 : Number(checkpoint));
      const id = source.reference;
      const read = () => operations.events({ id, after, limit: 32 });
      let page = read();
      if (!page.events.length && !page.gap) {
        const view = operations.recorded(id);
        if (!view.settled || view.reconcilable) {
          await operations.wait({
            id,
            condition: "changed",
            revision: view.revision,
            timeoutMs: 300,
          });
          page = read();
        }
      }
      return {
        checkpoint: String(page.nextAfter),
        ...(page.gap && { gap: "operation_retention_advanced" }),
        events: page.events.map(({ sequence, type, operation }) => ({
          id: String(sequence),
          lineage: [],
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
  };
}
