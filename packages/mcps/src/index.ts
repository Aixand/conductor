import { ConversationError } from "@conductor/conversation";
import {
  commandInputs,
  executeCommand,
} from "@conductor/conversation/commands";
import { openLocalConversationService } from "@conductor/conversation/local";
import {
  assignmentInput,
  delegationCancellationInput,
  delegationCollectionInput,
  delegationEventsInput,
  delegationGroupInput,
  delegationGroupWaitInput,
  delegationIdInput,
  delegationOperationInput,
  delegationReassignmentInput,
  delegationWaitInput,
  peerMessageIdInput,
  peerMessageInput,
} from "@conductor/delegation";
import {
  type commands as delegationCommands,
  executeCommand as executeDelegation,
  openLocalDelegationService,
} from "@conductor/delegation/commands";
import { ManagerHost, ManagerHostError } from "@conductor/manager-suite";
import {
  operationPageSchema,
  operationWaitTimeout,
  waitForObservation,
} from "@conductor/operations";
import { McpServer } from "@modelcontextprotocol/server";
import { z } from "zod";
import { startStdio, tool } from "./tools.js";

const service = await openLocalConversationService();
const descriptor = process.env.CONDUCTOR_MANAGER_DESCRIPTOR;
const names = new Set(
  descriptor && !process.env.CONDUCTOR_CONNECT_FD
    ? await ManagerHost.toolNames(descriptor).catch(() => [])
    : [],
);

function invoke(request: Parameters<typeof executeCommand>[1]) {
  return callTool(() => executeCommand(service, request));
}

function invokeDelegation(request: z.infer<typeof delegationCommands>) {
  return callTool(
    async () => {
      const delegation = await openLocalDelegationService();
      try {
        return await executeDelegation(delegation, request);
      } finally {
        delegation.close();
      }
    },
    request.name === "assign" ||
      request.name === "operation" ||
      request.name === "notify-parent",
  );
}

async function callTool(
  run: () => Promise<unknown>,
  reportAdmissionFailure = true,
) {
  try {
    const value = z.json().parse(await run());
    const data =
      value && typeof value === "object" && !Array.isArray(value)
        ? value
        : { result: value };
    return {
      content: [{ type: "text" as const, text: JSON.stringify(data) }],
      structuredContent: data,
      isError:
        reportAdmissionFailure &&
        (data.status === "failed" || data.status === "unsupported"),
    };
  } catch (error) {
    const known =
      error instanceof ConversationError || error instanceof ManagerHostError;
    const data = {
      code: known ? error.code : "conversation_error",
      message: known
        ? error.message
        : "The orchestration request could not be completed.",
    };
    return {
      content: [{ type: "text" as const, text: JSON.stringify(data) }],
      structuredContent: data,
      isError: true,
    };
  }
}

startStdio(
  () => {
    const server = new McpServer({
      name: "conductor-conversation",
      version: "0.1.0",
    });
    server.registerTool(
      "list_execution_agents",
      {
        description:
          "List local agent environments through the configured manager host.",
        inputSchema: commandInputs.targets,
      },
      (args) => invoke({ name: "targets", ...args }),
    );
    if (names.has("delegate_conversation_task")) {
      server.registerTool(
        "delegate_conversation_task",
        {
          description:
            "Assign an objective to one child conversation in this workspace. Keep the operation ID for recovery.",
          inputSchema: assignmentInput,
        },
        (args) => invokeDelegation({ name: "assign", ...args }),
      );
      server.registerTool(
        "inspect_delegation_operation",
        {
          description: "Recover a delegation using the original operation ID.",
          inputSchema: delegationOperationInput,
        },
        (args) => invokeDelegation({ name: "operation", ...args }),
      );
      server.registerTool(
        "get_delegated_task",
        {
          description:
            "Read the status and report acceptance of an assignment owned by this scope.",
          inputSchema: delegationIdInput,
        },
        (args) => invokeDelegation({ name: "inspect", ...args }),
      );
      server.registerTool(
        "get_delegated_task_result",
        {
          description:
            "Read the canonical Carrier report accepted for the exact assignment attempt.",
          inputSchema: delegationIdInput,
        },
        (args) => invokeDelegation({ name: "result", ...args }),
      );
      server.registerTool(
        "cancel_delegated_task",
        {
          description:
            "Cancel the exact assigned turn for a confirmed assignment and attempt.",
          inputSchema: delegationCancellationInput,
        },
        (args) => invokeDelegation({ name: "cancel", ...args }),
      );
      server.registerTool(
        "inspect_delegation_cancellation",
        {
          description:
            "Recover the cancellation receipt using its original operation ID.",
          inputSchema: delegationOperationInput,
        },
        (args) => invokeDelegation({ name: "cancellation", ...args }),
      );
      server.registerTool(
        "reassign_delegated_task",
        {
          description:
            "Start one linked replacement after the previous assignment and its exact turn settle.",
          inputSchema: delegationReassignmentInput,
        },
        (args) => invokeDelegation({ name: "reassign", ...args }),
      );
      server.registerTool(
        "get_delegation_lineage",
        {
          description:
            "Inspect the previous and replacement attempts linked to an owned assignment.",
          inputSchema: delegationIdInput,
        },
        (args) => invokeDelegation({ name: "lineage", ...args }),
      );
      server.registerTool(
        "notify_delegation_parent",
        {
          description:
            "Queue a report-ready notification for the recorded parent of an accepted assignment report.",
          inputSchema: delegationIdInput,
        },
        (args) => invokeDelegation({ name: "notify-parent", ...args }),
      );
      server.registerTool(
        "inspect_parent_notification",
        {
          description:
            "Read the queue and destination turn receipt for an assignment's parent notification.",
          inputSchema: delegationIdInput,
        },
        (args) => invokeDelegation({ name: "parent-notification", ...args }),
      );
      server.registerTool(
        "send_delegation_peer_message",
        {
          description:
            "Queue a message between two confirmed assignment attempts in an owned delegation group.",
          inputSchema: peerMessageInput,
        },
        (args) => invokeDelegation({ name: "send-peer-message", ...args }),
      );
      server.registerTool(
        "inspect_delegation_peer_message",
        {
          description:
            "Read the queue and the exact receiving turn for a peer message in an owned group.",
          inputSchema: peerMessageIdInput,
        },
        (args) => invokeDelegation({ name: "peer-message", ...args }),
      );
      server.registerTool(
        "read_delegated_task_events",
        {
          description:
            "Read one page of report acceptance events for an owned assignment.",
          inputSchema: delegationEventsInput,
        },
        (args) => invokeDelegation({ name: "events", ...args }),
      );
      server.registerTool(
        "delegate_conversation_group",
        {
          description:
            "Start a bounded group of independent conversation assignments. Submit the same inputs and operation ID to continue queued admissions.",
          inputSchema: delegationGroupInput,
        },
        (args) => invokeDelegation({ name: "assign-group", ...args }),
      );
      server.registerTool(
        "wait_for_delegated_task",
        {
          description:
            "Wait for an assignment to settle and return the last observed state at the deadline.",
          inputSchema: delegationWaitInput,
        },
        (args) => invokeDelegation({ name: "wait", ...args }),
      );
      server.registerTool(
        "wait_for_delegation_group",
        {
          description:
            "Wait for group results or a deadline. Returns all member statuses in assignment order.",
          inputSchema: delegationGroupWaitInput,
        },
        (args) => invokeDelegation({ name: "wait-group", ...args }),
      );
      server.registerTool(
        "collect_delegation_group",
        {
          description:
            "Read an ordered page of group reports, including failed, queued and uncertain members.",
          inputSchema: delegationCollectionInput,
        },
        (args) => invokeDelegation({ name: "collect-group", ...args }),
      );
    }
    server.registerTool(
      "start_conversation",
      {
        description:
          "Start a structured conversation in the authorized workspace. Keep the operation ID for recovery.",
        inputSchema: commandInputs.start,
      },
      (args) => invoke({ name: "start", ...args }),
    );
    server.registerTool(
      "send_conversation_message",
      {
        description:
          "Start a turn in a conversation owned by this scope. Read the exact turn result after acceptance.",
        inputSchema: commandInputs.send,
      },
      (args) => invoke({ name: "send", ...args }),
    );
    server.registerTool(
      "inspect_execution_operation",
      {
        description: "Inspect or reconcile an operation by its original key.",
        inputSchema: commandInputs.operation,
      },
      (args) => invoke({ name: "operation", ...args }),
    );
    tool(
      server,
      "list_execution_operations",
      "Page through recorded operation receipts for this workspace and owner route.",
      operationPageSchema,
      (args) => service.listOperations(args),
    );
    tool(
      server,
      "wait_for_execution_operation",
      "Wait for the original conversation operation receipt. An accepted send still needs its exact turn result.",
      commandInputs.operation.extend({ timeoutMs: operationWaitTimeout }),
      ({ operationId, timeoutMs }) =>
        waitForObservation(
          () => service.inspectOperation(operationId),
          ({ status }) =>
            ["accepted", "completed", "failed", "unsupported"].includes(status),
          timeoutMs,
        ),
    );
    server.registerTool(
      "inspect_conversation",
      {
        description: "Observe the current state of an owned conversation.",
        inputSchema: commandInputs.inspect,
      },
      (args) => invoke({ name: "inspect", ...args }),
    );
    server.registerTool(
      "attach_conversation",
      {
        description:
          "Attach to the captured conversation through its scoped owner.",
        inputSchema: commandInputs.attach,
      },
      (args) => invoke({ name: "attach", ...args }),
    );
    if (names.has("start_terminal_execution"))
      server.registerTool(
        "start_terminal_execution",
        {
          description:
            "Start a native execution through its authorized environment.",
          inputSchema: commandInputs["native-start"],
        },
        (args) => invoke({ name: "native-start", ...args }),
      );
    if (names.has("inspect_terminal_execution"))
      server.registerTool(
        "inspect_terminal_execution",
        {
          description: "Inspect an owned native execution.",
          inputSchema: commandInputs["native-inspect"],
        },
        (args) => invoke({ name: "native-inspect", ...args }),
      );
    if (names.has("read_terminal_output"))
      server.registerTool(
        "read_terminal_output",
        {
          description: "Read terminal output from the requested offset.",
          inputSchema: commandInputs["native-output"],
        },
        (args) => invoke({ name: "native-output", ...args }),
      );
    if (names.has("stop_terminal_execution"))
      server.registerTool(
        "stop_terminal_execution",
        {
          description:
            "Stop the recorded native execution using a stable operation ID.",
          inputSchema: commandInputs["native-stop"],
        },
        (args) => invoke({ name: "native-stop", ...args }),
      );
    server.registerTool(
      "read_conversation_events",
      {
        description:
          "Read one page of retained events for an owned conversation.",
        inputSchema: commandInputs.events,
      },
      (args) => invoke({ name: "events", ...args }),
    );
    server.registerTool(
      "get_conversation_result",
      {
        description: "Read the canonical result of the exact turn.",
        inputSchema: commandInputs.result,
      },
      (args) => invoke({ name: "result", ...args }),
    );
    server.registerTool(
      "queue_conversation_message",
      {
        description:
          "Queue a message against the exact active turn through Conversation Manager.",
        inputSchema: commandInputs.queue,
      },
      (args) => invoke({ name: "queue", ...args }),
    );
    server.registerTool(
      "inspect_conversation_delivery",
      {
        description:
          "Read the retained delivery evidence for a queued message.",
        inputSchema: commandInputs.delivery,
      },
      (args) => invoke({ name: "delivery", ...args }),
    );
    server.registerTool(
      "get_conversation_capabilities",
      {
        description:
          "See the controls available on this conversation's backend.",
        inputSchema: commandInputs.capabilities,
      },
      (args) => invoke({ name: "capabilities", ...args }),
    );
    server.registerTool(
      "resume_conversation",
      {
        description:
          "Explicitly resume the recorded conversation through its owning manager.",
        inputSchema: commandInputs.resume,
      },
      (args) => invoke({ name: "resume", ...args }),
    );
    server.registerTool(
      "cancel_conversation_turn",
      {
        description: "Request interruption of the exact owned turn.",
        inputSchema: commandInputs.interrupt,
      },
      (args) => invoke({ name: "interrupt", ...args }),
    );
    server.registerTool(
      "steer_conversation",
      {
        description:
          "Steer the exact active turn when the backend supports it.",
        inputSchema: commandInputs.steer,
      },
      (args) => invoke({ name: "steer", ...args }),
    );
    server.registerTool(
      "close_conversation",
      {
        description:
          "Close an owned conversation when supported by its backend.",
        inputSchema: commandInputs.close,
      },
      (args) => invoke({ name: "close", ...args }),
    );
    server.registerTool(
      "fork_conversation",
      {
        description:
          "Fork an owned conversation when the backend reports support.",
        inputSchema: commandInputs.fork,
      },
      (args) => invoke({ name: "fork", ...args }),
    );
    server.registerTool(
      "answer_conversation_request",
      {
        description:
          "Answer the exact pending request using the backend's advertised response.",
        inputSchema: commandInputs.answer,
      },
      (args) => invoke({ name: "answer", ...args }),
    );
    return server;
  },
  10 * 1024 * 1024,
);

process.once("exit", () => service.close());
