import { ConversationError, FundedProviderWait } from "@conductor/conversation";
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
  delegationGroupIdInput,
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
  authorizeLocalFollowup,
  type commands as delegationCommands,
  executeCommand as executeDelegation,
  openLocalDelegationService,
} from "@conductor/delegation/commands";
import { ManagerHost, ManagerHostError } from "@conductor/manager-suite";
import {
  operationPageSchema,
  operationWaitTimeout,
} from "@conductor/operations";
import { SentinelPolicyError } from "@conductor/operations/sentinel";
import { openLocalSupervision } from "@conductor/supervision/local";
import { z } from "zod";
import { ToolServer } from "./tool-server.js";
import { startStdio, tool } from "./tools.js";

const descriptor = process.env.CONDUCTOR_MANAGER_DESCRIPTOR;
const service = await openLocalConversationService(
  descriptor && !process.env.CONDUCTOR_CONNECT_FD
    ? {
        followupAuthority: authorizeLocalFollowup,
        supervisedQueueAuthority: async (operationId) => {
          const supervision = await openLocalSupervision();
          try {
            return await supervision.service.authorizeQueuedFollowup(
              operationId,
            );
          } finally {
            supervision.close();
          }
        },
      }
    : undefined,
);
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
      error instanceof ConversationError ||
      error instanceof ManagerHostError ||
      error instanceof SentinelPolicyError;
    const data = {
      code: known ? error.code : "conversation_error",
      message: known
        ? error.message
        : "The orchestration request could not be completed.",
      ...(error instanceof FundedProviderWait && {
        retryAfterSeconds: error.retryAfterSeconds,
      }),
      ...(error instanceof SentinelPolicyError
        ? {
            decisionId: error.decision?.decision_id,
            approvalId: error.decision?.approval_id,
            estimateSubject: error.decision?.estimate_subject,
          }
        : {}),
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
    const server = new ToolServer({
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
    if (descriptor && !process.env.CONDUCTOR_CONNECT_FD) {
      server.registerTool(
        "inspect_named_mcp_reconnect",
        {
          description:
            "Inspect a captured MCP server and its exact local OpenCode owner before reconnecting.",
          inputSchema: commandInputs["mcp-reconnect-impact"],
        },
        (args) => invoke({ name: "mcp-reconnect-impact", ...args }),
      );
      server.registerTool(
        "authorize_named_mcp_reconnect",
        {
          description:
            "Authorize one conversation in this scope for a named MCP reconnect initiated by another enrolled scope.",
          inputSchema: commandInputs["authorize-mcp-reconnect"],
        },
        (args) => invoke({ name: "authorize-mcp-reconnect", ...args }),
      );
      server.registerTool(
        "reconnect_named_mcp_server",
        {
          description:
            "Reconnect one inspected MCP server using a Sentinel decision for its exact owner and selection.",
          inputSchema: commandInputs["mcp-reconnect"],
        },
        (args) => invoke({ name: "mcp-reconnect", ...args }),
      );
      server.registerTool(
        "inspect_shared_process_impact",
        {
          description:
            "Inspect the affected conversations of a locally retained managed shared Codex process.",
          inputSchema: commandInputs["shared-process-impact"],
        },
        (args) => invoke({ name: "shared-process-impact", ...args }),
      );
      server.registerTool(
        "authorize_shared_conversation_process",
        {
          description:
            "Obtain the Sentinel decision for one local conversation in an explicitly enrolled shared process action initiated by another scope.",
          inputSchema: commandInputs["authorize-shared-process"],
        },
        (args) => invoke({ name: "authorize-shared-process", ...args }),
      );
      server.registerTool(
        "reload_shared_conversation_process",
        {
          description:
            "Reload MCP on the exact inspected shared process after Sentinel authorizes every affected conversation.",
          inputSchema: commandInputs["reload-shared-process"],
        },
        (args) => invoke({ name: "reload-shared-process", ...args }),
      );
      server.registerTool(
        "stop_shared_conversation_process",
        {
          description:
            "Gracefully stop the exact inspected shared Codex process after Sentinel authorizes every affected conversation.",
          inputSchema: commandInputs["stop-shared-process"],
        },
        (args) => invoke({ name: "stop-shared-process", ...args }),
      );
      server.registerTool(
        "restart_shared_conversation_process",
        {
          description:
            "Gracefully replace the exact inspected shared Codex process and restore its reviewed conversations.",
          inputSchema: commandInputs["restart-shared-process"],
        },
        (args) => invoke({ name: "restart-shared-process", ...args }),
      );
    }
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
        "inspect_delegation_group_usage",
        {
          description:
            "Read the funded group's lifetime token and cost limits, charges, reservations and remaining amounts. A group balance does not guarantee project capacity.",
          inputSchema: delegationGroupIdInput,
        },
        (args) => invokeDelegation({ name: "group-usage", ...args }),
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
        service.waitOperation(operationId, timeoutMs),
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
          description:
            "Read up to maxBytes of terminal output from fromOffset. Continue at next_offset and handle retention gaps explicitly.",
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
    if (names.has("inspect_conversation_background"))
      server.registerTool(
        "inspect_conversation_background",
        {
          description:
            "Inspect background work owned by the exact conversation under Sentinel policy.",
          inputSchema: commandInputs.background,
        },
        (args) => invoke({ name: "background", ...args }),
      );
    if (names.has("read_conversation_background_agent"))
      server.registerTool(
        "read_conversation_background_agent",
        {
          description:
            "Read one provider-owned descendant agent under Sentinel policy.",
          inputSchema: commandInputs["background-agent"],
        },
        (args) => invoke({ name: "background-agent", ...args }),
      );
    if (names.has("read_conversation_background_process"))
      server.registerTool(
        "read_conversation_background_process",
        {
          description:
            "Read bounded output from one owned background process under Sentinel policy.",
          inputSchema: commandInputs["background-process"],
        },
        (args) => invoke({ name: "background-process", ...args }),
      );
    if (names.has("stop_conversation_background_process"))
      server.registerTool(
        "stop_conversation_background_process",
        {
          description:
            "Stop one owned background process using its exact process and operation IDs.",
          inputSchema: commandInputs["background-stop"],
        },
        (args) => invoke({ name: "background-stop", ...args }),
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
      "read_conversation_history",
      {
        description: "Read a bounded page of retained conversation history.",
        inputSchema: commandInputs.history,
      },
      (args) => invoke({ name: "history", ...args }),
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
      "dispatch_conversation_queue",
      {
        description:
          "Admit the exact guarded queue operation under current Sentinel policy and quota.",
        inputSchema: commandInputs["queue-dispatch"],
      },
      (args) => invoke({ name: "queue-dispatch", ...args }),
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
          'Resume the recorded conversation. Set resumeMode to "attach" to require the same live owner.',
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
      "run_conversation_command",
      {
        description:
          "Run an advertised native command that creates one finite turn under conversation send policy.",
        inputSchema: commandInputs.command,
      },
      (args) => invoke({ name: "command", ...args }),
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
service.startQueueReconciler();
