import { z } from "zod";
import { conversationControls, dispatchQueueSchema } from "./contracts.js";
import {
  batchSchema,
  type ConversationService,
  nativeStopSchema,
  sendConversationSchema,
  startConversationSchema,
  startNativeSchema,
} from "./index.js";
import {
  authorizeMcpReconnectInput,
  mcpReconnectImpactInput,
  mcpReconnectInput,
} from "./mcp-reconnect.js";
import {
  authorizeSharedProcessInput,
  sharedProcessActionInput,
  sharedProcessImpactInput,
} from "./shared-process.js";

const id = z.string().min(1).max(256);

export const commandInputs = {
  targets: z.strictObject({ provider: z.enum(["codex", "opencode"]) }),
  start: startConversationSchema,
  send: sendConversationSchema,
  operation: z.strictObject({ operationId: id }),
  inspect: z.strictObject({ conversationId: id }),
  "shared-process-impact": sharedProcessImpactInput,
  "mcp-reconnect-impact": mcpReconnectImpactInput,
  "authorize-mcp-reconnect": authorizeMcpReconnectInput,
  "mcp-reconnect": mcpReconnectInput,
  "authorize-shared-process": authorizeSharedProcessInput,
  "reload-shared-process": sharedProcessActionInput,
  "stop-shared-process": sharedProcessActionInput,
  "restart-shared-process": sharedProcessActionInput,
  events: z.strictObject({
    conversationId: id,
    afterSequence: z.number().int().nonnegative().optional(),
  }),
  history: z.strictObject({
    conversationId: id,
    cursor: z.int().nonnegative().optional(),
    limit: z.int().min(1).max(500).optional(),
  }),
  result: z.strictObject({ conversationId: id, turnId: id }),
  delivery: z.strictObject({ conversationId: id, queueId: id }),
  "queue-dispatch": dispatchQueueSchema,
  "queue-reconcile": z.strictObject({}),
  attach: z.strictObject({ conversationId: id }),
  capabilities: z.strictObject({ conversationId: id }),
  ...conversationControls,
  "native-start": startNativeSchema,
  "native-inspect": z.strictObject({ executionId: id }),
  "native-output": z.strictObject({
    executionId: id,
    fromOffset: z.int().nonnegative().optional(),
    maxBytes: z.int().min(1).max(65536).optional(),
  }),
  "native-stop": nativeStopSchema,
  background: z.strictObject({ conversationId: id }),
  "background-agent": z.strictObject({ conversationId: id, agentId: id }),
  "background-process": z.strictObject({ conversationId: id, processId: id }),
  "background-stop": z.strictObject({
    conversationId: id,
    processId: id,
    operationId: id,
  }),
  batch: batchSchema,
};

export const commands = z.discriminatedUnion("name", [
  commandInputs.targets.extend({ name: z.literal("targets") }),
  commandInputs.start.extend({ name: z.literal("start") }),
  commandInputs.send.extend({ name: z.literal("send") }),
  commandInputs.operation.extend({ name: z.literal("operation") }),
  commandInputs.inspect.extend({ name: z.literal("inspect") }),
  commandInputs["shared-process-impact"].extend({
    name: z.literal("shared-process-impact"),
  }),
  commandInputs["mcp-reconnect-impact"].extend({
    name: z.literal("mcp-reconnect-impact"),
  }),
  commandInputs["mcp-reconnect"].extend({ name: z.literal("mcp-reconnect") }),
  commandInputs["authorize-mcp-reconnect"].extend({
    name: z.literal("authorize-mcp-reconnect"),
  }),
  commandInputs["authorize-shared-process"].extend({
    name: z.literal("authorize-shared-process"),
  }),
  commandInputs["reload-shared-process"].extend({
    name: z.literal("reload-shared-process"),
  }),
  commandInputs["stop-shared-process"].extend({
    name: z.literal("stop-shared-process"),
  }),
  commandInputs["restart-shared-process"].extend({
    name: z.literal("restart-shared-process"),
  }),
  commandInputs.events.extend({ name: z.literal("events") }),
  commandInputs.history.extend({ name: z.literal("history") }),
  commandInputs.result.extend({ name: z.literal("result") }),
  commandInputs.delivery.extend({ name: z.literal("delivery") }),
  commandInputs["queue-dispatch"].extend({ name: z.literal("queue-dispatch") }),
  commandInputs["queue-reconcile"].extend({
    name: z.literal("queue-reconcile"),
  }),
  commandInputs.attach.extend({ name: z.literal("attach") }),
  commandInputs.capabilities.extend({ name: z.literal("capabilities") }),
  commandInputs.resume.extend({ name: z.literal("resume") }),
  commandInputs.fork.extend({ name: z.literal("fork") }),
  commandInputs.close.extend({ name: z.literal("close") }),
  commandInputs.interrupt.extend({ name: z.literal("interrupt") }),
  commandInputs.steer.extend({ name: z.literal("steer") }),
  commandInputs.queue.extend({ name: z.literal("queue") }),
  commandInputs.answer.extend({ name: z.literal("answer") }),
  commandInputs.command.extend({ name: z.literal("command") }),
  commandInputs["native-start"].extend({ name: z.literal("native-start") }),
  commandInputs["native-inspect"].extend({ name: z.literal("native-inspect") }),
  commandInputs["native-output"].extend({ name: z.literal("native-output") }),
  commandInputs["native-stop"].extend({ name: z.literal("native-stop") }),
  commandInputs.background.extend({ name: z.literal("background") }),
  commandInputs["background-agent"].extend({
    name: z.literal("background-agent"),
  }),
  commandInputs["background-process"].extend({
    name: z.literal("background-process"),
  }),
  commandInputs["background-stop"].extend({
    name: z.literal("background-stop"),
  }),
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
    case "shared-process-impact":
      return service.inspectSharedProcess(request.conversationId);
    case "mcp-reconnect-impact": {
      const { name: _, ...input } = request;
      return service.inspectNamedMcpReconnect(input);
    }
    case "mcp-reconnect": {
      const { name: _, ...input } = request;
      return service.reconnectNamedMcpServer(input);
    }
    case "authorize-mcp-reconnect": {
      const { name: _, ...input } = request;
      return service.authorizeNamedMcpReconnect(input);
    }
    case "authorize-shared-process": {
      const { name: _, ...input } = request;
      return service.authorizeSharedProcess(input);
    }
    case "reload-shared-process": {
      const { name: _, ...input } = request;
      return service.reloadSharedProcess(input);
    }
    case "stop-shared-process": {
      const { name: _, ...input } = request;
      return service.stopSharedProcess(input);
    }
    case "restart-shared-process": {
      const { name: _, ...input } = request;
      return service.restartSharedProcess(input);
    }
    case "inspect":
    case "attach":
      return service.inspect(request.conversationId);
    case "events":
      return service.events(request.conversationId, request.afterSequence);
    case "history":
      return service.history(
        request.conversationId,
        request.cursor,
        request.limit,
      );
    case "result":
      return service.result(request.conversationId, request.turnId);
    case "delivery":
      return service.delivery(request.conversationId, request.queueId);
    case "queue-dispatch": {
      const { name: _, ...input } = request;
      return service.dispatchQueue(input);
    }
    case "queue-reconcile":
      return service.reconcileQueue();
    case "capabilities":
      return service.capabilities(request.conversationId);
    case "resume":
    case "fork":
    case "close":
    case "interrupt":
    case "steer":
    case "queue":
    case "command":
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
      return service.nativeOutput(
        request.executionId,
        request.fromOffset,
        request.maxBytes,
      );
    case "native-stop": {
      const { name: _, ...input } = request;
      return service.stopNative(input);
    }
    case "background":
      return service.inspectBackground(request.conversationId);
    case "background-agent":
      return service.inspectBackground(request.conversationId, {
        kind: "agent",
        id: request.agentId,
      });
    case "background-process":
      return service.inspectBackground(request.conversationId, {
        kind: "process",
        id: request.processId,
      });
    case "background-stop": {
      const { name: _, ...input } = request;
      return service.stopBackgroundProcess(input);
    }
    case "batch": {
      const { name: _, ...input } = request;
      return service.startParallel(input);
    }
  }
}
