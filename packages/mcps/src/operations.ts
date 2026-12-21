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
  configuredCrossScopeWorkflowCommand,
  crossScopeWorkflowRequests,
} from "@conductor/operation-management/cross-scope";
import {
  executeLocalOperationRequest,
  executeOperationRequest,
  operationFollow,
} from "@conductor/operation-management/local";
import type { ToolServer } from "./tool-server.js";
import { tool, type WithService } from "./tools.js";

const crossScopeTools = {
  "inspect-cross-scope": {
    name: "inspect_cross_scope_workflow_admission",
    description:
      "Inspect the workflow admission covered by this connection's Sentinel grant.",
  },
  "list-cross-scope": {
    name: "list_cross_scope_workflow_admissions",
    description:
      "List a page of workflow admissions covered by this connection's Sentinel grant.",
  },
  "export-cross-scope": {
    name: "export_cross_scope_workflow_admissions",
    description:
      "Export the workflow admission metadata covered by this connection's Sentinel grant.",
  },
  "inputs-cross-scope": {
    name: "read_cross_scope_workflow_inputs",
    description:
      "Read submitted inputs for the Runner job covered by this connection's Sentinel grant.",
  },
  "result-cross-scope": {
    name: "read_cross_scope_workflow_result",
    description:
      "Read the result for the Runner job covered by this connection's Sentinel grant.",
  },
};

export function registerCrossScopeWorkflowRead(server: ToolServer) {
  const command = configuredCrossScopeWorkflowCommand();
  if (!command) return;
  const { name, description } = crossScopeTools[command];
  tool<unknown>(
    server,
    name,
    description,
    crossScopeWorkflowRequests[command],
    (args) => executeLocalOperationRequest(command, args),
  );
}

export function registerOperations(
  server: ToolServer,
  use: WithService<OperationManagement>,
  canCancel: boolean,
) {
  const request = (command: string, input: unknown) =>
    use((service) => executeOperationRequest(service, command, input));
  tool(
    server,
    "list_operations",
    "Page through retained operations across the configured owners.",
    operationQuery,
    (args) => request("list", args),
  );
  tool(
    server,
    "inspect_operation",
    "Refresh one scoped operation and read its owner status and links.",
    operationSelection,
    (args) => request("inspect", args),
  );
  tool(
    server,
    "get_operation_result",
    "Read a bounded result for the exact authorized operation.",
    operationResultQuery,
    (args) => request("result", args),
  );
  tool(
    server,
    "read_operation_events",
    "Read durable Conductor lifecycle events from a retained cursor.",
    operationEventsQuery,
    (args) => request("events", args),
  );
  tool(
    server,
    "follow_operation_events",
    "Wait for another page of operation changes up to the requested deadline.",
    operationFollow,
    (args) => request("follow", args),
  );
  tool(
    server,
    "read_operation_owner_events",
    "Read the original owner's independent event cursor.",
    operationOwnerEventsQuery,
    (args) => request("owner-events", args),
  );
  tool(
    server,
    "wait_for_operation",
    "Wait for admission, settlement, result or a change to this exact operation.",
    operationWait,
    (args) => request("wait", args),
  );
  tool(
    server,
    "list_operation_controls",
    "Page through the recorded cancellation requests for an authorized operation.",
    operationControlHistoryQuery,
    (args) => request("controls", args),
  );
  if (canCancel)
    tool(
      server,
      "cancel_operation",
      "Request cancellation on the exact owner and retain the request independently of settlement.",
      operationCancel,
      (args) => request("cancel", args),
    );
}
