import { setTimeout as delay } from "node:timers/promises";
import { commandInputs } from "@conductor/conversation/commands";
import { FundedProviderWait, hash } from "@conductor/conversation/scope";
import { SuiteOperationStdio } from "@conductor/conversation/suite-stdio";
import { SentinelPolicyError } from "@conductor/operations/sentinel";
import { RunnerError } from "@conductor/runner";
import { z } from "zod";
import { openCarrierHumanEscalation } from "./carrier-escalations.js";
import {
  activityPageSchema,
  actorSchema,
  checkpointSchema,
  controlVersion,
  createSchema,
  delegationActionSchema,
  escalationSchema,
  followUpSchema,
  humanEscalationSchema,
  nestedMonitorSchema,
  operatorControlSchema,
  pageSchema,
  publishedWorkflowLaunchSchema,
  queueFollowUpSchema,
  revisionSchema,
  SupervisionError,
  steerSchema,
  watchSchema,
  workflowInterventionSchema,
  workReassignmentSchema,
  workReassignmentSelection,
  workVerificationSelection,
} from "./index.js";
import { openLocalSupervision } from "./local.js";
import { runSuiteSupervision } from "./suite.js";
import { watchSelection } from "./watch-access.js";

const target = z.strictObject({ monitorId: z.uuid() });
const command = z.discriminatedUnion("name", [
  commandInputs["queue-dispatch"].extend({ name: z.literal("queue-dispatch") }),
  createSchema.extend({ name: z.literal("create") }),
  pageSchema.extend({ name: z.literal("list") }),
  target.extend({ name: z.literal("inspect") }),
  target.extend({
    name: z.literal(["pause", "resume", "cancel"]),
    ...controlVersion,
  }),
  target.extend({
    name: z.literal("activity"),
    page: activityPageSchema.optional(),
  }),
  target.extend({ name: z.literal("evidence"), evidenceId: z.uuid() }),
  target.extend({ name: z.literal("evaluation"), evaluationId: z.uuid() }),
  target.extend({ name: z.literal("action"), actionId: z.string().min(1) }),
  target.extend({ name: z.literal("revise"), revision: revisionSchema }),
  z.strictObject({
    name: z.literal("checkpoint"),
    actor: actorSchema,
    checkpoint: checkpointSchema,
  }),
  z.strictObject({
    name: z.literal("follow-up"),
    actor: actorSchema,
    request: followUpSchema,
  }),
  z.strictObject({
    name: z.literal("spawn-child"),
    actor: actorSchema,
    request: nestedMonitorSchema,
  }),
  z.strictObject({
    name: z.literal("child-status"),
    actor: actorSchema,
    childMonitorId: z.uuid(),
  }),
  z.strictObject({
    name: z.literal("steer"),
    actor: actorSchema,
    request: steerSchema,
  }),
  z.strictObject({
    name: z.literal("queue-follow-up"),
    actor: actorSchema,
    request: queueFollowUpSchema,
  }),
  z.strictObject({
    name: z.literal("escalate"),
    actor: actorSchema,
    request: escalationSchema,
  }),
  z.strictObject({
    name: z.literal("escalate-human"),
    actor: actorSchema,
    request: humanEscalationSchema,
  }),
  z.strictObject({
    name: z.literal("workflow-intervention"),
    actor: actorSchema,
    request: workflowInterventionSchema,
  }),
  z.strictObject({
    name: z.literal("delegation-action"),
    actor: actorSchema,
    request: delegationActionSchema,
  }),
  z.strictObject({
    name: z.literal("workflow-launch"),
    actor: actorSchema,
    request: publishedWorkflowLaunchSchema,
  }),
  workReassignmentSelection.extend({
    name: z.literal("work-assignment-grant"),
  }),
  workVerificationSelection.extend({
    name: z.literal("work-verification-target"),
  }),
  z.strictObject({
    name: z.literal("work-reassignment"),
    actor: actorSchema,
    request: workReassignmentSchema,
  }),
  z.strictObject({ name: z.literal("tick") }),
]);

async function input() {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const data of process.stdin) {
    const chunk = Buffer.from(data);
    size += chunk.length;
    if (size > 1024 * 1024)
      throw new SupervisionError(
        "validation",
        "The input exceeds the request limit.",
      );
    chunks.push(chunk);
  }
  const raw = Buffer.concat(chunks).toString("utf8").trim();
  return raw ? z.record(z.string(), z.unknown()).parse(JSON.parse(raw)) : {};
}

async function serve() {
  const stop = new AbortController();
  const stopLoop = () => stop.abort();
  process.once("SIGTERM", stopLoop);
  process.once("SIGINT", stopLoop);
  const host = await openLocalSupervision();
  try {
    while (!stop.signal.aborted) {
      await host.tick();
      await delay(500, undefined, { signal: stop.signal }).catch(
        (error: unknown) => {
          if (!stop.signal.aborted) throw error;
        },
      );
    }
  } finally {
    host.close();
  }
}

const name = process.argv[2];
const suiteStdio =
  name === "suite" && process.argv[3] === "--stdio-relay-v1"
    ? new SuiteOperationStdio(process.stdin, process.stdout)
    : undefined;

async function main(name: string | undefined) {
  if (!name || name === "--help") {
    console.log(
      "Usage: pnpm supervision <serve|tick|watch-target|create|inspect|list|activity|evidence|evaluation|action|pause|resume|cancel|revise|checkpoint|follow-up|queue-follow-up|queue-dispatch|steer|escalate|escalate-human|escalation-targets|spawn-child|child-status|delegation-action|workflow-intervention|workflow-launch|work-assignment-grant|work-reassignment|work-verification-target>",
    );
    return;
  }
  if (name === "watch-target") {
    const watch = watchSelection(watchSchema.parse(await input()));
    return { resource_id: hash(watch), watch };
  }
  if (name === "serve") return serve();
  if (name === "suite")
    return runSuiteSupervision(
      await (suiteStdio ? suiteStdio.readInput() : input()),
      suiteStdio,
    );
  if (name === "escalation-targets")
    return openCarrierHumanEscalation()?.targets ?? [];
  const request = command.parse({ ...(await input()), name });
  if (
    request.name === "queue-dispatch" &&
    process.env.CONDUCTOR_CONNECT_FD !== undefined
  )
    throw new SupervisionError(
      "unsupported",
      "Supervised queue dispatch requires the standalone Manager route.",
    );
  const { service, dispatchQueue, tick, close } = await openLocalSupervision();
  try {
    switch (request.name) {
      case "queue-dispatch": {
        const { name: _, ...release } = request;
        return await dispatchQueue(release);
      }
      case "create": {
        const { name: _, ...spec } = request;
        return await service.create(spec);
      }
      case "list": {
        const page = pageSchema.parse({
          after: request.after,
          limit: request.limit,
        });
        return await service.readList(page);
      }
      case "inspect":
        return await service.readOperatorSnapshot(request.monitorId);
      case "activity":
        return await service.readActivity(request.monitorId, request.page);
      case "evidence":
        return await service.readEvidence(
          request.monitorId,
          request.evidenceId,
        );
      case "evaluation":
        return await service.readEvaluation(
          request.monitorId,
          request.evaluationId,
        );
      case "action":
        return await service.readAction(request.monitorId, request.actionId);
      case "pause":
      case "resume":
      case "cancel":
      case "revise": {
        const { monitor } = service.inspect(request.monitorId);
        const receipt = await service.applyOperatorControl(
          operatorControlSchema.parse({
            ...request,
            key:
              request.name === "revise" ||
              request.expectedGeneration !== undefined
                ? hash(request)
                : hash([request, monitor.revision, monitor.generation]),
          }),
        );
        return receipt.replayed
          ? await service.readOperatorSnapshot(request.monitorId, request.name)
          : service.operatorSnapshot(request.monitorId);
      }
      case "checkpoint":
        return service.checkpoint(request.actor, request.checkpoint);
      case "follow-up":
        return await service.followUp(request.actor, request.request);
      case "spawn-child":
        return await service.spawnChild(request.actor, request.request);
      case "child-status":
        await service.authorizeRead(
          "inspect_child",
          request.actor.monitorId,
          { child_monitor_id: request.childMonitorId },
          request.actor,
        );
        return service.childStatus(request.actor, request.childMonitorId);
      case "steer":
        return await service.steer(request.actor, request.request);
      case "queue-follow-up":
        return await service.queueFollowUp(request.actor, request.request);
      case "escalate":
        return service.escalate(request.actor, request.request);
      case "escalate-human":
        return await service.escalateHuman(request.actor, request.request);
      case "workflow-intervention":
        return await service.interveneWorkflow(request.actor, request.request);
      case "delegation-action":
        return await service.delegate(request.actor, request.request);
      case "workflow-launch":
        return await service.launchWorkflow(request.actor, request.request);
      case "work-assignment-grant": {
        const { name: _, ...selection } = request;
        return await service.captureWorkAssignment(selection);
      }
      case "work-reassignment":
        return await service.reassignWork(request.actor, request.request);
      case "work-verification-target": {
        const { name: _, ...selection } = request;
        return await service.captureWorkVerification(selection);
      }
      case "tick":
        await tick();
        return { ticked: true };
    }
  } finally {
    close();
  }
}

try {
  const result = await main(name);
  if (result !== undefined) {
    if (suiteStdio) await suiteStdio.writeResult(result);
    else console.log(JSON.stringify(result));
  }
} catch (error) {
  const known =
    error instanceof Error && "code" in error && typeof error.code === "string";
  const invalid = error instanceof z.ZodError || error instanceof SyntaxError;
  const runnerPolicy =
    error instanceof RunnerError
      ? z
          .object({
            decision_id: z.string().optional(),
            approval_id: z.string().optional(),
          })
          .safeParse(error.details).data
      : undefined;
  console.error(
    JSON.stringify({
      code: known ? error.code : invalid ? "validation" : "supervision_error",
      message: known
        ? error.message
        : invalid
          ? "The request is invalid."
          : "The local supervision request could not be completed.",
      ...(error instanceof FundedProviderWait && {
        retryAfterSeconds: error.retryAfterSeconds,
      }),
      ...(error instanceof SentinelPolicyError
        ? {
            decisionId: error.decision?.decision_id,
            approvalId: error.decision?.approval_id,
            estimateSubject: error.decision?.estimate_subject,
          }
        : runnerPolicy
          ? {
              decisionId: runnerPolicy.decision_id,
              approvalId: runnerPolicy.approval_id,
            }
          : {}),
    }),
  );
  process.exitCode = 1;
} finally {
  suiteStdio?.close();
}
