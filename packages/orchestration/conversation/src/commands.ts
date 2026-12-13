import { z } from "zod";
import { conversationControls } from "./contracts.js";
import {
  batchSchema,
  type ConversationService,
  nativeStopSchema,
  sendConversationSchema,
  startConversationSchema,
  startNativeSchema,
} from "./index.js";

const id = z.string().min(1).max(256);

export const commandInputs = {
  targets: z.strictObject({ provider: z.enum(["codex", "opencode"]) }),
  start: startConversationSchema,
  send: sendConversationSchema,
  operation: z.strictObject({ operationId: id }),
  inspect: z.strictObject({ conversationId: id }),
  events: z.strictObject({
    conversationId: id,
    afterSequence: z.number().int().nonnegative().optional(),
  }),
  result: z.strictObject({ conversationId: id, turnId: id }),
  delivery: z.strictObject({ conversationId: id, queueId: id }),
  attach: z.strictObject({ conversationId: id }),
  capabilities: z.strictObject({ conversationId: id }),
  ...conversationControls,
  "native-start": startNativeSchema,
  "native-inspect": z.strictObject({ executionId: id }),
  "native-output": z.strictObject({
    executionId: id,
    fromOffset: z.number().int().nonnegative().optional(),
  }),
  "native-stop": nativeStopSchema,
  batch: batchSchema,
};

export const commands = z.discriminatedUnion("name", [
  commandInputs.targets.extend({ name: z.literal("targets") }),
  commandInputs.start.extend({ name: z.literal("start") }),
  commandInputs.send.extend({ name: z.literal("send") }),
  commandInputs.operation.extend({ name: z.literal("operation") }),
  commandInputs.inspect.extend({ name: z.literal("inspect") }),
  commandInputs.events.extend({ name: z.literal("events") }),
  commandInputs.result.extend({ name: z.literal("result") }),
  commandInputs.delivery.extend({ name: z.literal("delivery") }),
  commandInputs.attach.extend({ name: z.literal("attach") }),
  commandInputs.capabilities.extend({ name: z.literal("capabilities") }),
  commandInputs.resume.extend({ name: z.literal("resume") }),
  commandInputs.fork.extend({ name: z.literal("fork") }),
  commandInputs.close.extend({ name: z.literal("close") }),
  commandInputs.interrupt.extend({ name: z.literal("interrupt") }),
  commandInputs.steer.extend({ name: z.literal("steer") }),
  commandInputs.queue.extend({ name: z.literal("queue") }),
  commandInputs.answer.extend({ name: z.literal("answer") }),
  commandInputs["native-start"].extend({ name: z.literal("native-start") }),
  commandInputs["native-inspect"].extend({ name: z.literal("native-inspect") }),
  commandInputs["native-output"].extend({ name: z.literal("native-output") }),
  commandInputs["native-stop"].extend({ name: z.literal("native-stop") }),
  commandInputs.batch.extend({ name: z.literal("batch") }),
]);

export async function executeCommand(
  service: ConversationService,
  request: z.infer<typeof commands>,
) {
  switch (request.name) {
    case "targets":
      return service.listTargets(request.provider);
    case "start": {
      const { name: _, ...input } = request;
      return service.start(input);
    }
    case "send": {
      const { name: _, ...input } = request;
      return service.send(input);
    }
    case "operation":
      return service.inspectOperation(request.operationId);
    case "inspect":
    case "attach":
      return service.inspect(request.conversationId);
    case "events":
      return service.events(request.conversationId, request.afterSequence);
    case "result":
      return service.result(request.conversationId, request.turnId);
    case "delivery":
      return service.delivery(request.conversationId, request.queueId);
    case "capabilities":
      return service.capabilities(request.conversationId);
    case "resume":
    case "fork":
    case "close":
    case "interrupt":
    case "steer":
    case "queue":
    case "answer": {
      const { name: action, ...input } = request;
      return service.control({ ...input, action } as Parameters<
        ConversationService["control"]
      >[0]);
    }
    case "native-start": {
      const { name: _, ...input } = request;
      return service.startNative(input);
    }
    case "native-inspect":
      return service.inspectNative(request.executionId);
    case "native-output":
      return service.nativeOutput(request.executionId, request.fromOffset);
    case "native-stop": {
      const { name: _, ...input } = request;
      return service.stopNative(input);
    }
    case "batch": {
      const { name: _, ...input } = request;
      return service.startParallel(input);
    }
  }
}
