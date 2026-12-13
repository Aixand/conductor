import { ConversationError } from "@conductor/conversation/scope";
import { ManagerHost, suiteRelayDescriptor } from "@conductor/manager-suite";
import { z } from "zod";
import {
  assignmentInput,
  DelegationService,
  delegationAdoptionInput,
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
} from "./index.js";

export const commands = z.discriminatedUnion("name", [
  assignmentInput.extend({ name: z.literal("assign") }),
  delegationAdoptionInput.extend({ name: z.literal("adopt") }),
  delegationOperationInput.extend({ name: z.literal("operation") }),
  delegationIdInput.extend({ name: z.literal("inspect") }),
  delegationIdInput.extend({ name: z.literal("result") }),
  delegationCancellationInput.extend({ name: z.literal("cancel") }),
  delegationOperationInput.extend({ name: z.literal("cancellation") }),
  delegationReassignmentInput.extend({ name: z.literal("reassign") }),
  delegationIdInput.extend({ name: z.literal("lineage") }),
  delegationEventsInput.extend({ name: z.literal("events") }),
  delegationGroupInput.extend({ name: z.literal("assign-group") }),
  delegationCollectionInput.extend({ name: z.literal("collect-group") }),
  delegationGroupWaitInput.extend({ name: z.literal("wait-group") }),
  delegationWaitInput.extend({ name: z.literal("wait") }),
  delegationIdInput.extend({ name: z.literal("notify-parent") }),
  delegationIdInput.extend({ name: z.literal("parent-notification") }),
  peerMessageInput.extend({ name: z.literal("send-peer-message") }),
  peerMessageIdInput.extend({ name: z.literal("peer-message") }),
]);

const suiteCommand = z.discriminatedUnion("name", [
  assignmentInput
    .pick({
      operationId: true,
      objective: true,
      title: true,
      notifyParent: true,
    })
    .extend({ name: z.literal("assign") }),
  delegationAdoptionInput.extend({ name: z.literal("adopt") }),
  delegationOperationInput.extend({ name: z.literal("operation") }),
  delegationIdInput.extend({ name: z.literal("inspect") }),
  delegationIdInput.extend({ name: z.literal("result") }),
  delegationCancellationInput.extend({ name: z.literal("cancel") }),
  delegationOperationInput.extend({ name: z.literal("cancellation") }),
  delegationReassignmentInput
    .pick({
      operationId: true,
      assignmentId: true,
      attemptId: true,
      objective: true,
      title: true,
    })
    .extend({ name: z.literal("reassign") }),
  delegationIdInput.extend({ name: z.literal("lineage") }),
  delegationIdInput.extend({ name: z.literal("notify-parent") }),
  delegationIdInput.extend({ name: z.literal("parent-notification") }),
  z.strictObject({
    name: z.literal("sweep-parent-notifications"),
    after: z.string().max(256),
  }),
  z.strictObject({
    name: z.literal("approval-children"),
    after: z.number().int().nonnegative(),
  }),
]);

const suiteContext = z.strictObject({
  descriptor: suiteRelayDescriptor,
  chatScope: z.uuid(),
  owner: z.string().regex(/^[0-9a-f]{64}$/),
  stateDirectory: z.string().min(1),
  workspace: assignmentInput.shape.cwd,
  startupOperation: assignmentInput.shape.operationId,
  conversationId: delegationIdInput.shape.assignmentId,
  environmentId: assignmentInput.shape.environmentId,
  existingSuiteChat: z.boolean(),
});

export async function executeSuiteChatCommand(input: unknown) {
  const command = suiteCommand.parse(input);
  const context = suiteContext.parse({
    descriptor: process.env.CONDUCTOR_SUITE_DELEGATION_FD,
    chatScope: process.env.CONDUCTOR_SUITE_CHAT,
    owner: process.env.CONDUCTOR_SUITE_OWNER,
    stateDirectory: process.env.CONDUCTOR_STATE_DIR,
    workspace: process.env.CONDUCTOR_WORKSPACE,
    startupOperation: process.env.CONDUCTOR_SUITE_STARTUP,
    conversationId: process.env.CONDUCTOR_SUITE_CONVERSATION,
    environmentId: process.env.CONDUCTOR_SUITE_ENVIRONMENT,
    existingSuiteChat: process.env.CONDUCTOR_SUITE_EXISTING_CHAT === "1",
  });
  const relay = ManagerHost.embeddedDelegation(
    context.owner,
    context.descriptor,
  );
  try {
    const retainedStart = context.existingSuiteChat
      ? (await relay.owner.lookupDelegation(context.startupOperation)).operation
      : undefined;
    const service = await DelegationService.openSuiteChat({
      ...context,
      owner: relay.owner,
      retainedStart,
    });
    try {
      if (command.name === "approval-children") {
        return service.suiteChildren(command.after);
      }
      if (command.name === "sweep-parent-notifications") {
        return await service.sweepParentNotifications(
          command.after,
          (id, error) => {
            const code =
              error instanceof ConversationError
                ? error.code
                : "notification_error";
            console.error(JSON.stringify({ id, code }));
          },
        );
      }
      const target = {
        cwd: ".",
        provider: "codex" as const,
        environmentId: context.environmentId,
      };
      return await executeCommand(
        service,
        command.name === "assign"
          ? {
              ...command,
              ...target,
              parentConversationId: context.conversationId,
            }
          : command.name === "reassign"
            ? { ...command, ...target }
            : command,
      );
    } finally {
      service.close();
    }
  } finally {
    relay.close();
  }
}

function configured(name: string) {
  const value = process.env[name];
  if (!value) throw new ConversationError("configuration", `Set ${name}.`);
  return value;
}

export async function openLocalDelegationService() {
  return DelegationService.open({
    owner: await ManagerHost.connect(
      configured("CONDUCTOR_MANAGER_DESCRIPTOR"),
    ),
    stateDirectory: configured("CONDUCTOR_STATE_DIR"),
    workspace: configured("CONDUCTOR_WORKSPACE"),
    authority: process.env.CONDUCTOR_AUTHORITY,
  });
}

export function executeCommand(
  service: DelegationService,
  request: z.infer<typeof commands>,
) {
  switch (request.name) {
    case "assign": {
      const { name: _, ...input } = request;
      return service.assign(input);
    }
    case "adopt": {
      const { name: _, ...input } = request;
      return service.adopt(input);
    }
    case "operation":
      return service.inspectOperation(request.operationId);
    case "inspect":
      return service.inspect(request.assignmentId);
    case "result":
      return service.result(request.assignmentId);
    case "cancel": {
      const { name: _, ...input } = request;
      return service.cancelAssignment(input);
    }
    case "cancellation":
      return service.inspectCancellation(request.operationId);
    case "reassign": {
      const { name: _, ...input } = request;
      return service.reassign(input);
    }
    case "lineage":
      return service.lineage(request.assignmentId);
    case "notify-parent":
      return service.notifyParent(request.assignmentId);
    case "parent-notification":
      return service.parentNotification(request.assignmentId);
    case "send-peer-message": {
      const { name: _, ...input } = request;
      return service.sendPeerMessage(input);
    }
    case "peer-message": {
      const { name: _, ...input } = request;
      return service.inspectPeerMessage(input);
    }
    case "events": {
      const { name: _, ...input } = request;
      return service.events(input);
    }
    case "assign-group": {
      const { name: _, ...input } = request;
      return service.assignGroup(input);
    }
    case "collect-group": {
      const { name: _, ...input } = request;
      return service.collectGroup(input);
    }
    case "wait-group": {
      const { name: _, ...input } = request;
      return service.waitGroup(input);
    }
    case "wait": {
      const { name: _, ...input } = request;
      return service.waitAssignment(input);
    }
  }
}
