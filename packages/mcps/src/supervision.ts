import { operationKey } from "@conductor/operations";
import {
  activityPageSchema,
  createSchema,
  escalationSchema,
  followUpSchema,
  nestedMonitorSchema,
  pageSchema,
  providerCheckpointSchema,
  queueFollowUpSchema,
  revisionSchema,
  type SupervisionService,
  steerSchema,
  watchSchema,
} from "@conductor/supervision";
import type { McpServer } from "@modelcontextprotocol/server";
import { z } from "zod";
import { tool, type WithService } from "./tools.js";

const monitor = z.strictObject({ monitorId: z.uuid() });
const control = monitor.extend({ key: operationKey });
const offset = z.int().nonnegative().default(0);
const evidence = z.strictObject({ evidenceId: z.uuid(), offset });
const action = z.strictObject({ actionId: operationKey, offset });

function pageValue(value: unknown, offset: number) {
  const body = JSON.stringify(value, null, 2);
  const end = offset + 16_000;
  return {
    text: body.slice(offset, end),
    totalLength: body.length,
    nextOffset: end < body.length ? end : null,
  };
}

export function registerSupervision(
  server: McpServer,
  use: WithService<SupervisionService>,
) {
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
    (args) => use((service) => service.list(args)),
  );
  tool(
    server,
    "inspect_supervision_monitor",
    "Read a monitor summary, current evaluation identity and recent evidence references.",
    monitor,
    ({ monitorId }) => use((service) => service.details(monitorId)),
  );
  tool(
    server,
    "read_supervision_activity",
    "Read one page of activity for an owned monitor.",
    activityPageSchema.safeExtend(monitor.shape),
    ({ monitorId, before, after, limit }) =>
      use((service) =>
        before === undefined
          ? service.activity(monitorId, { after, limit })
          : service.recentActivity(monitorId, { before, limit }),
      ),
  );
  tool(
    server,
    "read_supervision_evidence",
    "Read a bounded page of one retained observation.",
    monitor.extend(evidence.shape),
    ({ monitorId, evidenceId, offset }) =>
      use((service) =>
        pageValue(service.evidence(monitorId, evidenceId).data, offset),
      ),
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
      control,
      (args) =>
        use((service) => service.operatorControl({ ...args, name: operation })),
    );
  tool(
    server,
    "revise_supervision_monitor",
    "Revise a monitor through its guarded operator controls.",
    control.extend({ revision: revisionSchema }),
    (args) =>
      use((service) => service.operatorControl({ ...args, name: "revise" })),
  );
}

export const evaluationContext = monitor.extend({
  conversationId: operationKey,
  turnId: operationKey,
  authority: z.uuid(),
});
type EvaluationContext = z.output<typeof evaluationContext>;

export function registerEvaluation(
  server: McpServer,
  use: WithService<SupervisionService>,
  context: EvaluationContext,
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
  tool(
    server,
    "escalate_supervision_evaluation",
    "Record an escalation against the current evaluation.",
    escalationSchema,
    (args) => act((service, actor) => service.escalate(actor, args)),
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
      act((service, actor) => service.childStatus(actor, childMonitorId)),
  );
  tool(
    server,
    "read_evaluation_evidence",
    "Read a bounded page of evidence from the assigned monitor.",
    evidence,
    ({ evidenceId, offset }) =>
      act((service, actor) =>
        pageValue(service.evidence(actor.monitorId, evidenceId).data, offset),
      ),
  );
  tool(
    server,
    "read_evaluation_action",
    "Read a bounded page of an action receipt from the assigned monitor.",
    action,
    ({ actionId, offset }) =>
      act(async (service, actor) =>
        pageValue(
          await service.inspectAction(actor.monitorId, actionId),
          offset,
        ),
      ),
  );
}
