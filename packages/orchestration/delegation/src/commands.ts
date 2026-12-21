import { ConversationService } from "@conductor/conversation";
import {
  configuredQuotaMaxAge,
  configuredTurnSpend,
} from "@conductor/conversation/local";
import { ConversationError } from "@conductor/conversation/scope";
import type { SuiteOperationTransport } from "@conductor/conversation/suite-stdio";
import { ManagerHost } from "@conductor/manager-suite";
import {
  type AutomationOrigin,
  automationOriginSchema,
} from "@conductor/operations";
import {
  type OperationPolicy,
  openSentinelPolicy,
} from "@conductor/operations/sentinel";
import { z } from "zod";
import {
  assignmentInput,
  DelegationService,
  delegationAdoptionInput,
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
  delegationGroupIdInput.extend({ name: z.literal("group-usage") }),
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
      model: true,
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
      model: true,
      title: true,
    })
    .extend({ name: z.literal("reassign") }),
  delegationIdInput.extend({ name: z.literal("lineage") }),
  delegationIdInput.extend({ name: z.literal("notify-parent") }),
  delegationIdInput.extend({ name: z.literal("parent-notification") }),
  delegationCancellationInput
    .pick({ assignmentId: true, attemptId: true })
    .extend({ name: z.literal("intervention-lineage") }),
  z.strictObject({
    name: z.literal("sweep-parent-notifications"),
    after: z.string().max(256),
  }),
  z.strictObject({
    name: z.literal("approval-children"),
    after: z.number().int().nonnegative(),
  }),
]);

// Only the embedded supervision bridge can wrap a delegation action.
// Public Chat commands have no field for supplying schedule ancestry.
const supervisedAction = z.strictObject({
  name: z.literal("supervision-action"),
  command: suiteCommand,
  automationOrigin: automationOriginSchema,
});
const supervisedReport = delegationCancellationInput
  .pick({ assignmentId: true, attemptId: true })
  .extend({ name: z.literal("supervision-result") });

const suiteContext = z.strictObject({
  descriptor: z.coerce.number().int().min(3).optional(),
  chatScope: z.uuid(),
  owner: z.string().regex(/^[0-9a-f]{64}$/),
  stateDirectory: z.string().min(1),
  workspace: assignmentInput.shape.cwd,
  startupOperation: assignmentInput.shape.operationId,
  conversationId: delegationIdInput.shape.assignmentId,
  environmentId: assignmentInput.shape.environmentId,
  existingSuiteChat: z.boolean(),
});

export async function executeSuiteChatCommand(
  input: unknown,
  transport?: SuiteOperationTransport,
) {
  const envelope = z
    .union([suiteCommand, supervisedAction, supervisedReport])
    .parse(input);
  const command =
    envelope.name === "supervision-action" ? envelope.command : envelope;
  if (
    envelope.name === "supervision-action" &&
    !["assign", "cancel", "reassign"].includes(command.name)
  )
    throw new ConversationError(
      "validation",
      "Only a delegation action can carry an automation origin.",
    );
  const policy = openSentinelPolicy();
  const accessPolicy = delegationAccessPolicy(policy);
  const quotaMaxAge = configuredQuotaMaxAge(policy);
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
  const channel = transport?.request.bind(transport) ?? context.descriptor;
  if (channel === undefined)
    throw new ConversationError(
      "configuration",
      "Configure a private Suite delegation relay.",
    );
  const relay = ManagerHost.embeddedDelegation(context.owner, channel);
  try {
    const retainedStart = context.existingSuiteChat
      ? (await relay.owner.lookupDelegation(context.startupOperation)).operation
      : undefined;
    const service = await DelegationService.openSuiteChat({
      ...context,
      verifyWorkerAccess: process.env.CONDUCTOR_SUITE_DELEGATION_ACCESS === "1",
      owner: relay.owner,
      retainedStart,
      policy,
      accessPolicy,
      quotaMaxAge,
    });
    try {
      if (command.name === "supervision-result")
        return await service.resultForAttempt(
          command.assignmentId,
          command.attemptId,
        );
      if (command.name === "approval-children") {
        return await service.suiteChildren(command.after);
      }
      if (command.name === "intervention-lineage") {
        return service.interventionLineage(
          command.assignmentId,
          command.attemptId,
        );
      }
      if (command.name === "sweep-parent-notifications") {
        const page = await service.sweepParentNotifications(
          command.after,
          (id, error) => {
            const code =
              error instanceof ConversationError
                ? error.code
                : "notification_error";
            console.error(JSON.stringify({ id, code }));
          },
        );
        if (!policy?.enforcementIdentity) return page;
        const queue = await ConversationService.openSuiteDelegationQueue({
          ...context,
          owner: relay.owner,
          policy,
          quotaMaxAge,
          followupAuthority: (id) => service.authorizeFollowupDispatch(id),
        });
        try {
          await queue.reconcileQueue();
          return {
            ...page,
            pending: page.pending || queue.nextQueueCheck() !== null,
          };
        } finally {
          queue.close();
        }
      }
      const target = {
        cwd: ".",
        provider: "codex" as const,
        environmentId: context.environmentId,
      };
      const result = await executeCommand(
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
        envelope.name === "supervision-action"
          ? envelope.automationOrigin
          : undefined,
      );
      if (result && "automationOrigin" in result) {
        const { automationOrigin: _, ...outcome } = result;
        return outcome;
      }
      return result;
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

function delegationAccessPolicy(policy: OperationPolicy | undefined) {
  if (process.env.CONDUCTOR_SENTINEL_DELEGATION_ACCESS !== "1") return;
  if (!policy)
    throw new ConversationError(
      "configuration",
      "Configure a Sentinel credential for delegation access.",
    );
  return policy;
}

export function localDelegationOptions(
  policy: ReturnType<typeof openSentinelPolicy>,
) {
  const meterActor = process.env.CONDUCTOR_SENTINEL_DELEGATION_METER_ACTOR;
  const meterToken = process.env.CONDUCTOR_SENTINEL_DELEGATION_METER_TOKEN;
  if (
    (meterActor !== undefined || meterToken !== undefined) &&
    (!policy?.enforcementIdentity ||
      !meterActor ||
      !/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/u.test(meterActor) ||
      !meterToken ||
      !/^[!-~]+$/u.test(meterToken))
  )
    throw new ConversationError(
      "configuration",
      "Configure Sentinel enforcement and the delegation token meter.",
    );
  return {
    policy,
    turnSpend: configuredTurnSpend(policy, "local"),
    ...(policy && meterActor && meterToken
      ? { spend: { policy, meterActor, meterToken } }
      : {}),
    accessPolicy: delegationAccessPolicy(policy),
    quotaMaxAge: configuredQuotaMaxAge(policy),
  };
}

export async function openLocalDelegationService() {
  const options = localDelegationOptions(openSentinelPolicy());
  return DelegationService.open({
    owner: await ManagerHost.connect(
      configured("CONDUCTOR_MANAGER_DESCRIPTOR"),
    ),
    stateDirectory: configured("CONDUCTOR_STATE_DIR"),
    workspace: configured("CONDUCTOR_WORKSPACE"),
    authority: process.env.CONDUCTOR_AUTHORITY,
    ...options,
  });
}

export async function authorizeLocalFollowup(operationId: string) {
  const delegation = await openLocalDelegationService();
  try {
    return await delegation.authorizeFollowupDispatch(operationId);
  } finally {
    delegation.close();
  }
}

export function executeCommand(
  service: DelegationService,
  request: z.infer<typeof commands>,
  automationOrigin?: AutomationOrigin,
) {
  switch (request.name) {
    case "assign": {
      const { name: _, ...input } = request;
      return service.assign(input, undefined, automationOrigin);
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
      return service.cancelAssignment(input, undefined, automationOrigin);
    }
    case "cancellation":
      return service.inspectCancellation(request.operationId);
    case "reassign": {
      const { name: _, ...input } = request;
      return service.reassign(input, undefined, automationOrigin);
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
    case "group-usage":
      return service.groupUsage({ groupId: request.groupId });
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
