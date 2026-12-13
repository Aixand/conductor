import { isAbsolute } from "node:path";
import { ConversationService } from "@conductor/conversation";
import { ManagerHost } from "@conductor/manager-suite";
import { jobControlReceipt } from "@conductor/runner";
import { z } from "zod";
import {
  activityPageSchema,
  createSchema,
  delegationActionSchema,
  escalationSchema,
  followUpSchema,
  humanEscalationSchema,
  nestedMonitorSchema,
  operatorControlSchema,
  pageSchema,
  providerCheckpointSchema,
  queueFollowUpSchema,
  SupervisionError,
  SupervisionService,
  steerSchema,
  watchSchema,
  workflowInterventionSchema,
  workflowLaunchSchema,
  workReassignmentSchema,
} from "./index.js";
import {
  runSuiteWorkflowLibrary,
  suiteLibraryCommand,
} from "./suite-library.js";
import { suiteWorkflowLaunch } from "./suite-workflow-launch.js";

const target = z.strictObject({ monitorId: z.uuid() });
const offset = z.int().nonnegative().default(0);
const cursor = z.int().nonnegative();
const provider = target.extend({
  conversationId: z.string().min(1).max(256),
  turnId: z.string().min(1).max(256),
  authority: z.uuid(),
});
const suiteCommand = z.discriminatedUnion("name", [
  createSchema.extend({ name: z.literal("create") }),
  z.strictObject({
    name: z.literal("list"),
    before: z.int().positive().optional(),
    limit: pageSchema.shape.limit.optional(),
  }),
  target.extend({ name: z.literal("get") }),
  z.strictObject({
    name: z.literal("conversation-updates"),
    conversationId: z.string().min(1).max(256),
    monitorKeys: z.array(z.string().min(1).max(256)).max(50),
  }),
  activityPageSchema.safeExtend({
    name: z.literal("activity"),
    ...target.shape,
  }),
  target.extend({ name: z.literal("evidence"), evidenceId: z.uuid(), offset }),
  target.extend({
    name: z.literal("action"),
    actionId: z.string().min(1).max(256),
    offset,
  }),
  z.strictObject({
    name: z.literal("control"),
    control: operatorControlSchema,
  }),
  z.strictObject({ name: z.literal("tick"), after: cursor }),
  provider.extend({
    name: z.literal("checkpoint"),
    checkpoint: providerCheckpointSchema,
  }),
  provider.extend({
    name: z.literal("watch"),
    watches: z.array(watchSchema).min(1).max(64),
  }),
  provider.extend({
    name: z.literal("unwatch"),
    watchIds: z.array(z.string().min(1).max(256)).min(1).max(64),
  }),
  provider.extend({ name: z.literal("follow-up"), request: followUpSchema }),
  provider.extend({ name: z.literal("steer"), request: steerSchema }),
  provider.extend({
    name: z.literal("queue-follow-up"),
    request: queueFollowUpSchema,
  }),
  provider.extend({
    name: z.literal("delegation-action"),
    request: delegationActionSchema,
  }),
  provider.extend({ name: z.literal("escalate"), request: escalationSchema }),
  provider.extend({
    name: z.literal("escalate-human"),
    request: humanEscalationSchema,
  }),
  provider.extend({
    name: z.literal("workflow-intervention"),
    request: workflowInterventionSchema,
  }),
  provider.extend({
    name: z.literal("work-reassignment"),
    request: workReassignmentSchema,
  }),
  provider.extend({
    name: z.literal("workflow-launch"),
    request: workflowLaunchSchema,
  }),
  provider.extend({
    name: z.literal("spawn-child"),
    request: nestedMonitorSchema,
  }),
  provider.extend({
    name: z.literal("child-status"),
    childMonitorId: z.uuid(),
  }),
  provider.extend({
    name: z.literal("provider-evidence"),
    evidenceId: z.uuid(),
    offset,
  }),
  provider.extend({
    name: z.literal("provider-action"),
    actionId: z.string().min(1).max(256),
    offset,
  }),
]);

function textPage(value: unknown, offset: number) {
  const body = JSON.stringify(value, null, 2);
  const end = offset + 16_000;
  return {
    text: body.slice(offset, end),
    totalLength: body.length,
    nextOffset: end < body.length ? end : null,
  };
}
const workReceipt = z.strictObject({
  kind: z.literal("work_reassignment"),
  status: z.enum(["completed", "failed"]),
  operationId: z.string(),
  workspaceId: z.uuid(),
  workItemId: z.uuid(),
  assignmentId: z.uuid(),
  newActorId: z.uuid(),
  replacementAssignmentId: z.uuid().nullable(),
  error: z.strictObject({ code: z.string(), message: z.string() }).optional(),
});
const delegationReceipt = z.strictObject({
  kind: z.enum(["delegate", "cancel_delegation", "reassign_delegation"]),
  operationId: z.string().min(1),
  ownerConversationId: z.string().min(1),
  ownerRoute: z.string().min(1),
  assignmentId: z.string().min(1).nullable(),
  attemptId: z.string().min(1).nullable(),
  status: z.enum([
    "pending",
    "uncertain",
    "accepted",
    "completed",
    "failed",
    "unsupported",
  ]),
  error: z.object({ code: z.string(), message: z.string() }).nullish(),
});
const assignmentStatus = z.object({
  assignmentId: z.string(),
  attemptId: z.string(),
  parentConversationId: z.string().nullable(),
  childConversationId: z.string().nullable(),
  turnId: z.string().nullable(),
  status: z.enum([
    "creating",
    "created",
    "running",
    "waiting",
    "awaiting_report",
    "completed",
    "needs_input",
    "failed",
    "cancelled",
    "uncertain",
  ]),
  executionOutcome: z.string().nullable(),
  reportAccepted: z.boolean(),
  carrierMessageId: z.int().nullable(),
  reportAcknowledged: z.boolean().nullable(),
});
const delegationResult = z.object({
  assignmentId: z.string(),
  attemptId: z.string(),
  status: assignmentStatus.shape.status,
  result: z
    .object({
      outcome: z.enum(["completed", "failed"]),
      report: z.string(),
      artifacts: z.array(
        z.object({
          uri: z.string(),
          sha256: z.string().optional(),
          description: z.string().optional(),
        }),
      ),
      carrierMessageId: z.int(),
      acknowledged: z.boolean(),
    })
    .nullable(),
});
const humanReceipt = z.object({
  kind: z.literal("human_escalation"),
  operationId: z.string(),
  status: z.enum(["completed", "failed"]),
  messageId: z.int().positive().nullable(),
});

/** Browser requests enter through Suite's authenticated bridge and its inherited owner socket. */
export async function runSuiteSupervision(input: unknown) {
  const {
    CONDUCTOR_STATE_DIR: directory,
    CONDUCTOR_WORKSPACE: workspace,
    CONDUCTOR_SUITE_OWNER: ownerId,
    CONDUCTOR_SUITE_SUPERVISION_FD: fd,
  } = process.env;
  if (
    !fd ||
    !ownerId ||
    !directory ||
    !isAbsolute(directory) ||
    !workspace ||
    !isAbsolute(workspace)
  )
    throw new SupervisionError(
      "configuration",
      "Open supervision from the private Suite bridge.",
    );
  const descriptor = z.int().min(3).parse(Number(fd));
  const library = suiteLibraryCommand.safeParse(input);
  if (library.success) return runSuiteWorkflowLibrary(library.data);
  const command = suiteCommand.parse(input);
  const embedded = ManagerHost.embedded(ownerId, descriptor);
  const scope = `suite-supervision:${ownerId}`;
  let conversations: ConversationService | undefined;
  let service: SupervisionService | undefined;
  try {
    conversations = await ConversationService.open({
      stateDirectory: directory,
      workspace,
      owner: embedded.owner,
      authority: scope,
      scopedConversationOwner: true,
    });
    service = new SupervisionService({
      directory,
      scope,
      conversations,
      launchOwnerContext: true,
      delegation: {
        lookup: async (input) =>
          delegationReceipt
            .nullable()
            .parse(
              await embedded.request("supervision-delegation-lookup", input),
            ),
        dispatch: async (input) =>
          delegationReceipt.parse(
            await embedded.request(
              "supervision-delegation-action",
              input,
              true,
            ),
          ),
      },
      workflowLaunch: suiteWorkflowLaunch({
        directory,
        scope,
        socket: process.env.CONDUCTOR_SUITE_RUNNER_SOCKET,
        prepare: (args) =>
          embedded.request("supervision-prepare-workflow", args, true),
      }),
      workReassignment: {
        lookup: async (input) =>
          workReceipt
            .nullable()
            .parse(
              await embedded.request(
                "supervision-work-reassignment-status",
                input,
              ),
            ),
        dispatch: async (input) =>
          workReceipt.parse(
            await embedded.request(
              "supervision-work-reassignment",
              input,
              true,
            ),
          ),
      },
      workflowIntervention: {
        lookup: async (input) =>
          jobControlReceipt
            .nullable()
            .parse(
              await embedded.request(
                "supervision-workflow-control-status",
                input,
              ),
            ),
        dispatch: async (input) =>
          jobControlReceipt.parse(
            await embedded.request("supervision-workflow-control", input, true),
          ),
      },
      humanEscalation: {
        lookup: async (delivery) =>
          humanReceipt
            .nullable()
            .parse(
              await embedded.request("carrier-escalation-status", delivery),
            ),
        publish: async (delivery) =>
          humanReceipt.parse(
            await embedded.request(
              "carrier-escalation-publish",
              delivery,
              true,
            ),
          ),
      },
      observationOwners: {
        delegations: {
          inspect: async (assignmentId, parent) =>
            assignmentStatus.parse(
              await embedded.request("supervision-delegation-inspect", {
                assignmentId,
                ...parent,
              }),
            ),
          result: async (assignmentId, parent) =>
            delegationResult.parse(
              await embedded.request("supervision-delegation-result", {
                assignmentId,
                ...parent,
              }),
            ),
        },
        carrier: {
          observations: (input) =>
            embedded.request("carrier-observations", input),
        },
        conversationReceipts: {
          inspect: async (operationId) =>
            z
              .object({
                operationId: z.string(),
                kind: z.literal("send"),
                status: z.enum([
                  "pending",
                  "accepted",
                  "uncertain",
                  "completed",
                  "failed",
                  "unsupported",
                ]),
                conversationId: z.string(),
                turnId: z.string().nullable(),
              })
              .parse(
                await embedded.request("supervision-receipt", { operationId }),
              ),
        },
        workflows: {
          status: async (key) =>
            z
              .object({ reference: z.object({ jobId: z.string() }) })
              .nullable()
              .parse(
                await embedded.request("supervision-workflow-status", { key }),
              ),
          result: async (key) =>
            z
              .looseObject({ id: z.string(), state: z.string() })
              .parse(
                await embedded.request("supervision-workflow-result", { key }),
              ),
        },
      },
    });
    switch (command.name) {
      case "create": {
        const { key, mandate } = command;
        const accepted = await service.create({ key, mandate });
        return service.details(accepted.monitor.id);
      }
      case "get":
        return service.details(command.monitorId);
      case "conversation-updates":
        return service.conversationUpdates(
          command.conversationId,
          command.monitorKeys,
        );
      case "list":
        return service.recent({ before: command.before, limit: command.limit });
      case "activity": {
        if (command.before !== undefined) {
          const page = service.recentActivity(command.monitorId, {
            before: command.before,
            limit: command.limit,
          });
          return { entries: page.items, nextBefore: page.nextBefore };
        }
        const page = service.activity(command.monitorId, {
          after: command.after,
          limit: command.limit,
        });
        return {
          entries: page.items,
          nextAfter: page.hasMore ? page.nextAfter : null,
        };
      }
      case "evidence":
        return textPage(
          service.evidence(command.monitorId, command.evidenceId).data,
          command.offset,
        );
      case "action":
        return textPage(
          await service.inspectAction(command.monitorId, command.actionId),
          command.offset,
        );
      case "control":
        service.operatorControl(command.control);
        return service.details(command.control.monitorId);
      case "tick":
        await service.tick();
        return service.updates(command.after);
      case "checkpoint":
      case "watch":
      case "unwatch":
      case "follow-up":
      case "steer":
      case "queue-follow-up":
      case "delegation-action":
      case "escalate":
      case "escalate-human":
      case "workflow-intervention":
      case "work-reassignment":
      case "workflow-launch":
      case "spawn-child":
      case "child-status":
      case "provider-evidence":
      case "provider-action": {
        const { monitorId, conversationId, turnId, authority } = command;
        const actor = await service.bindProviderActor({
          monitorId,
          conversationId,
          turnId,
          authority,
        });
        switch (command.name) {
          case "checkpoint":
            return await service.providerCheckpoint(actor, command.checkpoint);
          case "watch":
            return await service.watch(actor, command.watches);
          case "unwatch":
            return service.unwatch(actor, command.watchIds);
          case "follow-up":
            return await service.followUp(actor, command.request);
          case "steer":
            return await service.steer(actor, command.request);
          case "queue-follow-up":
            return await service.queueFollowUp(actor, command.request);
          case "delegation-action":
            return await service.delegate(actor, command.request);
          case "escalate":
            return service.escalate(actor, command.request);
          case "escalate-human":
            return await service.escalateHuman(actor, command.request);
          case "workflow-intervention":
            return await service.interveneWorkflow(actor, command.request);
          case "work-reassignment":
            return await service.reassignWork(actor, command.request);
          case "workflow-launch":
            return await service.launchWorkflow(actor, command.request);
          case "spawn-child": {
            const child = await service.spawnChild(actor, command.request);
            return service.childStatus(actor, child.monitor.id);
          }
          case "child-status":
            return service.childStatus(actor, command.childMonitorId);
          case "provider-evidence":
            return textPage(
              service.evidence(monitorId, command.evidenceId).data,
              command.offset,
            );
          case "provider-action":
            return textPage(
              await service.inspectAction(monitorId, command.actionId),
              command.offset,
            );
        }
      }
    }
  } finally {
    service?.close();
    conversations?.close();
    embedded.close();
  }
}
