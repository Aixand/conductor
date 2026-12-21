import { operationKey } from "@conductor/operations";
import {
  activityPageSchema,
  controlVersion,
  createSchema,
  delegationActionSchema,
  escalationSchema,
  followUpSchema,
  humanEscalationSchema,
  nestedMonitorSchema,
  pageSchema,
  providerCheckpointSchema,
  publishedWorkflowLaunchSchema,
  queueFollowUpSchema,
  revisionSchema,
  type SupervisionService,
  steerSchema,
  watchSchema,
  workflowInterventionSchema,
  workReassignmentSchema,
  workReassignmentSelection,
  workVerificationSelection,
} from "@conductor/supervision";
import { z } from "zod";
import type { ToolServer } from "./tool-server.js";
import { tool, type WithService } from "./tools.js";

const monitor = z.strictObject({ monitorId: z.uuid() });
const control = monitor.extend({ key: operationKey });
const offset = z.int().nonnegative().default(0);
const evidence = z.strictObject({ evidenceId: z.uuid(), offset });
const action = z.strictObject({ actionId: operationKey, offset });

export function registerSupervision(
  server: ToolServer,
  use: WithService<SupervisionService>,
  workReassignment = false,
) {
  if (workReassignment) {
    tool(
      server,
      "capture_supervision_work_assignment",
      "Resolve an active work assignment and its eligible replacement actors for a supervision mandate.",
      workReassignmentSelection,
      (args) => use((service) => service.captureWorkAssignment(args)),
    );
    tool(
      server,
      "capture_supervision_work_verification",
      "Resolve a named Work Manager reviewer and exact Work definition for a supervision mandate.",
      workVerificationSelection,
      (args) => use((service) => service.captureWorkVerification(args)),
    );
  }
  tool(
    server,
    "create_supervision_monitor",
    "Create a monitor for the saved mandate and authorized supervisor.",
    createSchema,
    (args) =>
      use(async (service) => {
        const { monitor, replayed } = await service.create(args);
        return { monitor, replayed };
      }),
  );
  tool(
    server,
    "list_supervision_monitors",
    "Page through monitors owned by the operator's workspace.",
    pageSchema,
    (args) => use((service) => service.readList(args)),
  );
  tool(
    server,
    "inspect_supervision_monitor",
    "Read a monitor summary, current evaluation identity and recent evidence references.",
    monitor,
    ({ monitorId }) => use((service) => service.readDetails(monitorId)),
  );
  tool(
    server,
    "read_supervision_activity",
    "Read one page of activity for an owned monitor.",
    activityPageSchema.safeExtend(monitor.shape),
    ({ monitorId, ...query }) =>
      use((service) => service.readActivity(monitorId, query)),
  );
  tool(
    server,
    "read_supervision_evidence",
    "Read a bounded page of one retained observation.",
    monitor.extend(evidence.shape),
    ({ monitorId, evidenceId, offset }) =>
      use((service) => service.readEvidence(monitorId, evidenceId, offset)),
  );
  tool(
    server,
    "read_supervision_action",
    "Read a bounded page of an action receipt for an owned monitor.",
    monitor.extend(action.shape),
    ({ monitorId, actionId, offset }) =>
      use((service) => service.readAction(monitorId, actionId, offset)),
  );
  for (const [verb, operation] of [
    ["pause", "pause"],
    ["resume", "resume"],
    ["stop", "cancel"],
  ] as const)
    tool(
      server,
      `${verb}_supervision_monitor`,
      `Apply a keyed ${operation} command to an owned monitor.`,
      control.extend(controlVersion),
      (args) =>
        use((service) =>
          service.applyOperatorControl({ ...args, name: operation }),
        ),
    );
  tool(
    server,
    "revise_supervision_monitor",
    "Revise a monitor through its guarded operator controls.",
    control.extend({ revision: revisionSchema }),
    (args) =>
      use((service) =>
        service.applyOperatorControl({ ...args, name: "revise" }),
      ),
  );
}

export const evaluationContext = monitor.extend({
  conversationId: operationKey,
  turnId: operationKey,
  authority: z.uuid(),
});
type EvaluationContext = z.output<typeof evaluationContext>;

export function registerEvaluation(
  server: ToolServer,
  use: WithService<SupervisionService>,
  context: EvaluationContext,
  capabilities: {
    controls: boolean;
    launch: boolean;
    workReassignment?: boolean;
  },
) {
  async function act<Result>(
    run: (
      service: SupervisionService,
      actor: Awaited<ReturnType<SupervisionService["bindProviderActor"]>>,
    ) => Result,
  ) {
    return use(async (service) =>
      run(service, await service.bindProviderActor(context)),
    );
  }
  tool(
    server,
    "checkpoint_supervision_evaluation",
    "Record progress and evidence for this assigned evaluation.",
    providerCheckpointSchema,
    (args) => act((service, actor) => service.providerCheckpoint(actor, args)),
  );
  tool(
    server,
    "watch_supervision_targets",
    "Add observation targets within the saved evaluation mandate.",
    z.strictObject({ watches: z.array(watchSchema).min(1).max(64) }),
    ({ watches }) => act((service, actor) => service.watch(actor, watches)),
  );
  tool(
    server,
    "unwatch_supervision_targets",
    "Remove authorized watch IDs for this evaluation.",
    z.strictObject({ watchIds: z.array(operationKey).min(1).max(64) }),
    ({ watchIds }) => act((service, actor) => service.unwatch(actor, watchIds)),
  );
  tool(
    server,
    "send_supervision_follow_up",
    "Send a keyed follow-up to a conversation allowed by this mandate.",
    followUpSchema,
    (args) => act((service, actor) => service.followUp(actor, args)),
  );
  tool(
    server,
    "steer_supervision_target",
    "Steer the exact allowed turn under this evaluation.",
    steerSchema,
    (args) => act((service, actor) => service.steer(actor, args)),
  );
  tool(
    server,
    "queue_supervision_follow_up",
    "Queue a follow-up on the exact allowed turn.",
    queueFollowUpSchema,
    (args) => act((service, actor) => service.queueFollowUp(actor, args)),
  );
  if (
    process.env.CONDUCTOR_MANAGER_DESCRIPTOR &&
    !process.env.CONDUCTOR_CONNECT_FD
  )
    tool(
      server,
      "manage_supervision_delegation",
      "Assign a helper, cancel an exact watched attempt, or replace a settled attempt within this mandate.",
      z.strictObject({ request: delegationActionSchema }),
      ({ request }) =>
        act((service, actor) => service.delegate(actor, request)),
    );
  tool(
    server,
    "escalate_supervision_evaluation",
    "Record an escalation against the current evaluation.",
    escalationSchema,
    (args) => act((service, actor) => service.escalate(actor, args)),
  );
  tool(
    server,
    "escalate_supervision_to_human",
    "Send an escalation to the human recipient authorized by the current supervision mandate.",
    humanEscalationSchema,
    (args) => act((service, actor) => service.escalateHuman(actor, args)),
  );
  if (capabilities.controls)
    tool(
      server,
      "control_monitored_workflow",
      "Hold, release, cancel, or resume the exact Runner job authorized by the current monitor.",
      workflowInterventionSchema.omit({ kind: true }),
      (args) =>
        act((service, actor) =>
          service.interveneWorkflow(actor, {
            ...args,
            kind: "workflow_intervention",
          }),
        ),
    );
  if (capabilities.launch)
    tool(
      server,
      "run_command_workflow",
      "Run an exact published definition granted to this supervisor.",
      publishedWorkflowLaunchSchema.omit({ kind: true }),
      (args) =>
        act((service, actor) =>
          service.launchWorkflow(actor, { ...args, kind: "workflow_launch" }),
        ),
    );
  if (capabilities.workReassignment)
    tool(
      server,
      "reassign_monitored_work",
      "Replace the exact work assignment at its expected version within the current mandate.",
      workReassignmentSchema.omit({ kind: true }),
      (args) =>
        act((service, actor) =>
          service.reassignWork(actor, { ...args, kind: "work_reassignment" }),
        ),
    );
  tool(
    server,
    "spawn_child_supervision_monitor",
    "Start a child monitor within the current mandate and nesting limits.",
    nestedMonitorSchema,
    (args) =>
      act(async (service, actor) => {
        const child = await service.spawnChild(actor, args);
        return service.childStatus(actor, child.monitor.id);
      }),
  );
  tool(
    server,
    "inspect_child_supervision_monitor",
    "Read a child monitor owned by this evaluation.",
    z.strictObject({ childMonitorId: z.uuid() }),
    ({ childMonitorId }) =>
      act(async (service, actor) => {
        await service.authorizeRead(
          "inspect_child",
          actor.monitorId,
          { child_monitor_id: childMonitorId },
          actor,
        );
        return service.childStatus(actor, childMonitorId);
      }),
  );
  tool(
    server,
    "read_evaluation_evidence",
    "Read a bounded page of evidence from the assigned monitor.",
    evidence,
    ({ evidenceId, offset }) =>
      act((service, actor) =>
        service.readEvidence(actor.monitorId, evidenceId, offset, actor),
      ),
  );
  tool(
    server,
    "read_evaluation_action",
    "Read a bounded page of an action receipt from the assigned monitor.",
    action,
    ({ actionId, offset }) =>
      act((service, actor) =>
        service.readAction(actor.monitorId, actionId, offset, actor),
      ),
  );
}
