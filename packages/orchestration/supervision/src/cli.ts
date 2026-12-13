import { setTimeout as delay } from "node:timers/promises";
import { z } from "zod";
import {
  activityPageSchema,
  actorSchema,
  checkpointSchema,
  createSchema,
  escalationSchema,
  followUpSchema,
  nestedMonitorSchema,
  pageSchema,
  queueFollowUpSchema,
  revisionSchema,
  SupervisionError,
  steerSchema,
} from "./index.js";
import { openLocalSupervision } from "./local.js";
import { runSuiteSupervision } from "./suite.js";

const target = z.strictObject({ monitorId: z.uuid() });
const command = z.discriminatedUnion("name", [
  createSchema.extend({ name: z.literal("create") }),
  pageSchema.extend({ name: z.literal("list") }),
  target.extend({ name: z.literal(["inspect", "pause", "resume", "cancel"]) }),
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
      await host.service.tick();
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

async function main(name: string | undefined) {
  if (!name || name === "--help") {
    console.log(
      "Usage: pnpm supervision <serve|tick|create|inspect|list|activity|evidence|evaluation|action|pause|resume|cancel|revise|checkpoint|follow-up|queue-follow-up|steer|escalate|spawn-child|child-status>",
    );
    return;
  }
  if (name === "serve") return serve();
  if (name === "suite") return runSuiteSupervision(await input());
  const request = command.parse({ ...(await input()), name });
  const { service, close } = await openLocalSupervision();
  try {
    switch (request.name) {
      case "create": {
        const { name: _, ...spec } = request;
        return await service.create(spec);
      }
      case "list": {
        const { name: _, ...page } = request;
        return service.list(page);
      }
      case "inspect":
        return service.inspect(request.monitorId);
      case "activity": {
        const { after, before, limit } = request.page ?? {};
        return before === undefined
          ? service.activity(request.monitorId, { after, limit })
          : service.recentActivity(request.monitorId, { before, limit });
      }
      case "evidence":
        return service.evidence(request.monitorId, request.evidenceId);
      case "evaluation":
        return service.evaluation(request.monitorId, request.evaluationId);
      case "action":
        return await service.inspectAction(request.monitorId, request.actionId);
      case "pause":
        return service.pause(request.monitorId);
      case "resume":
        return service.resume(request.monitorId);
      case "cancel":
        return service.cancel(request.monitorId);
      case "revise":
        return service.revise(request.monitorId, request.revision);
      case "checkpoint":
        return service.checkpoint(request.actor, request.checkpoint);
      case "follow-up":
        return await service.followUp(request.actor, request.request);
      case "spawn-child":
        return await service.spawnChild(request.actor, request.request);
      case "child-status":
        return service.childStatus(request.actor, request.childMonitorId);
      case "steer":
        return await service.steer(request.actor, request.request);
      case "queue-follow-up":
        return await service.queueFollowUp(request.actor, request.request);
      case "escalate":
        return service.escalate(request.actor, request.request);
      case "tick":
        await service.tick();
        return { ticked: true };
    }
  } finally {
    close();
  }
}

try {
  const result = await main(process.argv[2]);
  if (result !== undefined) console.log(JSON.stringify(result));
} catch (error) {
  const known =
    error instanceof Error && "code" in error && typeof error.code === "string";
  const invalid = error instanceof z.ZodError || error instanceof SyntaxError;
  console.error(
    JSON.stringify({
      code: known ? error.code : invalid ? "validation" : "supervision_error",
      message: known
        ? error.message
        : invalid
          ? "The request is invalid."
          : "The local supervision request could not be completed.",
    }),
  );
  process.exitCode = 1;
}
