import {
  type OperationManagement,
  operationCancel,
  operationControlHistoryQuery,
  operationEventsQuery,
  operationOwnerEventsQuery,
  operationQuery,
  operationResultQuery,
  operationSelection,
  operationWait,
} from "@conductor/operation-management";
import {
  followOperations,
  operationFollow,
} from "@conductor/operation-management/local";
import type { McpServer } from "@modelcontextprotocol/server";
import { tool, type WithService } from "./tools.js";

export function registerOperations(
  server: McpServer,
  use: WithService<OperationManagement>,
  canCancel: boolean,
) {
  tool(
    server,
    "list_operations",
    "Page through retained operations across the configured owners.",
    operationQuery,
    (args) => use((service) => service.list(args)),
  );
  tool(
    server,
    "inspect_operation",
    "Refresh one scoped operation and read its owner status and links.",
    operationSelection,
    ({ id }) => use((service) => service.inspect(id)),
  );
  tool(
    server,
    "get_operation_result",
    "Read a bounded result for the exact authorized operation.",
    operationResultQuery,
    (args) => use((service) => service.result(args)),
  );
  tool(
    server,
    "read_operation_events",
    "Read durable Conductor lifecycle events from a retained cursor.",
    operationEventsQuery,
    (args) => use((service) => service.events(args)),
  );
  tool(
    server,
    "follow_operation_events",
    "Wait for another page of operation changes up to the requested deadline.",
    operationFollow,
    (args) => use((service) => followOperations(service, args)),
  );
  tool(
    server,
    "read_operation_owner_events",
    "Read the original owner's independent event cursor.",
    operationOwnerEventsQuery,
    (args) => use((service) => service.ownerEvents(args)),
  );
  tool(
    server,
    "wait_for_operation",
    "Wait for admission, settlement, result or a change to this exact operation.",
    operationWait,
    (args) => use((service) => service.wait(args)),
  );
  tool(
    server,
    "list_operation_controls",
    "Page through the recorded cancellation requests for an authorized operation.",
    operationControlHistoryQuery,
    (args) => use((service) => service.controlHistory(args)),
  );
  if (canCancel)
    tool(
      server,
      "cancel_operation",
      "Request cancellation on the exact owner and retain the request independently of settlement.",
      operationCancel,
      (args) => use((service) => service.cancel(args)),
    );
}
