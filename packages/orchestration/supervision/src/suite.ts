import { isAbsolute } from "node:path";
import { ConversationService } from "@conductor/conversation";
import { configuredQuotaMaxAge } from "@conductor/conversation/local";
import type { SuiteOperationTransport } from "@conductor/conversation/suite-stdio";
import { ManagerHost } from "@conductor/manager-suite";
import { workVerificationProofSchema } from "@conductor/manager-suite/work-manager";
import { automationOriginSchema } from "@conductor/operations";
import {
  delegationInterventionLineageSchema,
  openSentinelPolicy,
} from "@conductor/operations/sentinel";
import { jobControlReceipt, jobControlTarget } from "@conductor/runner";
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
  savedWorkflowLaunchSchema,
  steerSchema,
  watchSchema,
  workflowInterventionSchema,
  workflowRevisionSchema,
  workReassignmentSchema,
} from "./index.js";
import { supervisionAccessPolicy } from "./local.js";
import {
  runSuiteWorkflowLibrary,
  suiteLibraryCommand,
} from "./suite-library.js";
import { suiteWorkReassignment } from "./suite-work-reassignment.js";
import {
  continueSuiteSavedWorkflow,
  suiteSavedContinuation,
  suiteWorkflowLaunch,
} from "./suite-workflow-launch.js";

const target = z.strictObject({ monitorId: z.uuid() });

const supervisorTurnPreview = z
  .strictObject({
    native_thread_id: z.string().min(1),
    meter_actor_id: z.string().min(1),
    estimate_tokens: z.int().positive(),
    cost_estimate: z
      .strictObject({ amount: z.string(), currency: z.string() })
      .optional(),
    provider: z.enum(["codex", "claude", "copilot"]),
    steering_origin: z
      .strictObject({
        chat_scope: z.uuid(),
        owner_attempt_id: z.string().min(1),
        turn_id: z.string().min(1),
      })
      .optional(),
    chat_binding: z.string().regex(/^[a-f0-9]{64}$/u),
  })
  .nullable();

function suiteSupervisorStartupKey(digest: string, kind?: "resume" | "turn") {
  // Preserve the existing UUID Chat identity inside the SDK operation key.
  const variant = (
    8 +
    (Number.parseInt(digest.slice(16, 17), 16) & 3)
  ).toString(16);
  const uuid = [
    digest.slice(0, 8),
    digest.slice(8, 12),
    `8${digest.slice(13, 16)}`,
    `${variant}${digest.slice(17, 20)}`,
    digest.slice(20, 32),
  ].join("-");
  // Existing supervisor effects use a bare UUID. Only launches also create a Chat.
  return kind ? uuid : `suite-create:${uuid}`;
}
const offset = z.int().nonnegative().default(0);
const cursor = z.int().nonnegative();
const workflowBudgetCursor = z
  .strictObject({
    jobs: cursor,
    notices: z.strictObject({ runs: cursor, notices: cursor }),
  })
  .default({ jobs: 0, notices: { runs: 0, notices: 0 } });
const provider = target.extend({
  conversationId: z.string().min(1).max(256),
  turnId: z.string().min(1).max(256),
  authority: z.uuid(),
});
const intervention = provider.extend({ retry: z.literal(true).optional() });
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
  z.strictObject({
    name: z.literal("tick"),
    after: cursor,
    workflowBudgetCursor,
  }),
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
  intervention.extend({
    name: z.literal("follow-up"),
    request: followUpSchema,
  }),
  intervention.extend({ name: z.literal("steer"), request: steerSchema }),
  intervention.extend({
    name: z.literal("queue-follow-up"),
    request: queueFollowUpSchema,
  }),
  intervention.extend({
    name: z.literal("delegation-action"),
    request: delegationActionSchema,
  }),
  provider.extend({ name: z.literal("escalate"), request: escalationSchema }),
  provider.extend({
    name: z.literal("escalate-human"),
    request: humanEscalationSchema,
  }),
  intervention.extend({
    name: z.literal("workflow-intervention"),
    request: workflowInterventionSchema,
  }),
  intervention.extend({
    name: z.literal("work-reassignment"),
    request: workReassignmentSchema,
  }),
  intervention.extend({
    name: z.literal("workflow-revision"),
    request: workflowRevisionSchema,
  }),
  provider.extend({
    name: z.literal("workflow-launch"),
    request: savedWorkflowLaunchSchema,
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
  automationOrigin: automationOriginSchema.optional(),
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

/** Browser requests enter through Suite's authenticated bridge and its inherited owner relay. */
export async function runSuiteSupervision(
  input: unknown,
  transport?: Pick<SuiteOperationTransport, "request">,
) {
  const {
    CONDUCTOR_STATE_DIR: directory,
    CONDUCTOR_WORKSPACE: workspace,
    CONDUCTOR_SUITE_OWNER: ownerId,
    CONDUCTOR_SUITE_SUPERVISION_FD: fd,
  } = process.env;
  if (
    (!transport && !fd) ||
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
  const relay = transport
    ? transport.request.bind(transport)
    : z.int().min(3).parse(Number(fd));
  const library = suiteLibraryCommand.safeParse(input);
  if (library.success) return runSuiteWorkflowLibrary(library.data, directory);
  const connect = () =>
    typeof relay === "number"
      ? ManagerHost.embedded(ownerId, relay, true)
      : {
          owner: ManagerHost.embeddedOwner(ownerId, relay, true),
          request: relay,
        };
  if (
    input &&
    typeof input === "object" &&
    "name" in input &&
    input.name === "workflow-continue-saved"
  ) {
    const request = suiteSavedContinuation.parse(input);
    const embedded = connect();
    try {
      return await continueSuiteSavedWorkflow(request, {
        directory,
        scope: `suite-continuations:${ownerId}`,
        socket: process.env.CONDUCTOR_SUITE_RUNNER_SOCKET,
        prepare: (args) =>
          embedded.request("chat-prepare-saved-continuation", args, true),
      });
    } finally {
      if ("close" in embedded) embedded.close();
    }
  }
  const command = suiteCommand.parse(input);
  const scope = `suite-supervision:${ownerId}`;
  const policy = openSentinelPolicy();
  const accessPolicy = supervisionAccessPolicy(policy);
  const quotaMaxAge = configuredQuotaMaxAge(policy);
  const embedded = connect();
  const workflowLaunch = suiteWorkflowLaunch({
    directory,
    scope,
    socket: process.env.CONDUCTOR_SUITE_RUNNER_SOCKET,
    prepare: (args) =>
      embedded.request("supervision-prepare-workflow", args, true),
  });
  let conversations: ConversationService | undefined;
  let service: SupervisionService | undefined;
  try {
    conversations = await ConversationService.open({
      stateDirectory: directory,
      workspace,
      owner: embedded.owner,
      authority: scope,
      scopedConversationOwner: true,
      suiteSupervisorStartupKey,
      supervisorTurnPreview:
        process.env.CONDUCTOR_SUITE_SUPERVISED_CHAT_METER === "1"
          ? async (conversation_id, operation_id, turn_id) =>
              supervisorTurnPreview.parse(
                await embedded.request(
                  "supervision-chat-meter",
                  {
                    conversation_id,
                    operation_id,
                    ...(turn_id && { turn_id }),
                  },
                  true,
                ),
              )
          : undefined,
      policy,
      quotaMaxAge,
      supervisedQueueAuthority: async (operationId) => {
        if (!service)
          throw new SupervisionError(
            "configuration",
            "No supervision authority is available for queue dispatch.",
          );
        return service.authorizeQueuedFollowup(operationId);
      },
    });
    service = new SupervisionService({
      directory,
      scope,
      conversations,
      policy,
      accessPolicy,
      launchOwnerContext: true,
      delegation: {
        interventionLineage: async (target) =>
          delegationInterventionLineageSchema.parse(
            await embedded.request("supervision-delegation-lineage", target),
          ),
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
      workflowLaunch: workflowLaunch.owner,
      workReassignment: suiteWorkReassignment(
        directory,
        embedded.request.bind(embedded),
      ),
      workflowIntervention: {
        target: async (input) =>
          jobControlTarget.parse(
            await embedded.request(
              "supervision-workflow-control-target",
              input,
            ),
          ),
        lookup: async (input) =>
          jobControlReceipt
            .nullable()
            .parse(
              await embedded.request(
                input.expectedControlRevision
                  ? "supervision-workflow-control-exact-status"
                  : "supervision-workflow-control-status",
                input,
              ),
            ),
        dispatch: async (input, admit, origin) =>
          origin
            ? workflowLaunch.intervene(input, admit, origin)
            : jobControlReceipt.parse(
                await embedded.request(
                  "supervision-workflow-control-exact",
                  input,
                  true,
                ),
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
        workVerification: async (target) =>
          workVerificationProofSchema
            .nullable()
            .parse(
              await embedded.request("supervision-work-verification", target),
            ),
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
          workflowObservationOrigin: workflowLaunch.workflowObservationOrigin,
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
        return await service.createSummary({ key, mandate });
      }
      case "get":
        return await service.readDetails(command.monitorId);
      case "conversation-updates":
        return await service.readConversationUpdates(
          command.conversationId,
          command.monitorKeys,
        );
      case "list":
        return await service.readRecent({
          before: command.before,
          limit: command.limit,
        });
      case "activity": {
        const page = await service.readActivity(command.monitorId, {
          after: command.after,
          before: command.before,
          limit: command.limit,
        });
        if ("nextBefore" in page) {
          return { entries: page.items, nextBefore: page.nextBefore };
        }
        return {
          entries: page.items,
          nextAfter: page.hasMore ? page.nextAfter : null,
        };
      }
      case "evidence":
        return await service.readEvidence(
          command.monitorId,
          command.evidenceId,
          command.offset,
        );
      case "action":
        return await service.readAction(
          command.monitorId,
          command.actionId,
          command.offset,
        );
      case "control": {
        const receipt = await service.applyOperatorControl(command.control);
        return receipt.replayed
          ? await service.readDetails(
              command.control.monitorId,
              command.control.name,
            )
          : service.details(command.control.monitorId);
      }
      case "tick": {
        await service.tick();
        await conversations.reconcileQueue();
        const updates = service.updates(command.after);
        const budgets = await workflowLaunch.reconcile(
          command.workflowBudgetCursor,
        );
        const due = [
          updates.nextReceiptCheck,
          conversations.nextQueueCheck(),
          budgets.nextCheck,
        ].filter((check) => check !== null);
        return {
          ...updates,
          workflowBudgetCursor: budgets.after,
          nextReceiptCheck: due.length ? Math.min(...due) : null,
        };
      }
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
      case "workflow-revision":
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
        if ("retry" in command && command.retry)
          service.requireRetainedIntervention(actor, command.request);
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
          case "workflow-revision":
            return await service.reviseWorkflow(actor, command.request);
          case "workflow-launch":
            return await service.launchWorkflow(actor, command.request);
          case "spawn-child": {
            const child = await service.spawnChild(actor, command.request);
            return service.childStatus(actor, child.monitor.id);
          }
          case "child-status":
            await service.authorizeRead(
              "inspect_child",
              monitorId,
              { child_monitor_id: command.childMonitorId },
              actor,
            );
            return service.childStatus(actor, command.childMonitorId);
          case "provider-evidence":
            return await service.readEvidence(
              monitorId,
              command.evidenceId,
              command.offset,
              actor,
            );
          case "provider-action":
            return await service.readAction(
              monitorId,
              command.actionId,
              command.offset,
              actor,
            );
        }
      }
    }
  } finally {
    service?.close();
    conversations?.close();
    workflowLaunch.close();
    if ("close" in embedded) embedded.close();
  }
}
