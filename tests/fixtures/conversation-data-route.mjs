import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { hash } from "../../packages/orchestration/conversation/dist/scope.js";
import { coordinateSuiteOperation } from "../../packages/orchestration/conversation/dist/suite-operation.js";

const root = process.argv[2];
const file = join(root, "data-route.json");
const owner = "f".repeat(64);
const destination = {
  ownerRoute: `suite-embedded:${owner}`,
  provider: "codex",
  environmentId: "work",
};
const device = { id: randomUUID(), instance: randomUUID() };
const workspace = {
  projectId: "fixture-project",
  workingDirectory: hash(root),
  classification: "internal",
};
const write = async (...workspaces) =>
  writeFile(file, JSON.stringify({ workspaces }));
const allow = (...destinations) => write({ ...workspace, destinations });
Object.assign(process.env, {
  CONDUCTOR_SUITE_CHAT: randomUUID(),
  CONDUCTOR_SUITE_OWNER: owner,
  CONDUCTOR_STATE_DIR: join(root, "state"),
  CONDUCTOR_SENTINEL_PROJECT: workspace.projectId,
  CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
  CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE: file,
});
const conversationId = randomUUID();
function send(paired = false) {
  return {
    operationId: randomUUID(),
    intent: hash(randomUUID()),
    startup: {
      provider: "codex",
      environmentId: "work",
      cwd: root,
      kind: "send",
      conversationId,
      ...(paired ? { source: "suite_chat_paired", device } : {}),
    },
  };
}
const replies = new Map();
const transport = {
  async request(name, args) {
    if (name === "inspect_delegation_parent_target") {
      assert.equal(args.conversation_id, conversationId);
      assert.equal(args.operation_id, "original-chat");
      return { ...args, provider: "codex", environment_id: "work", cwd: root };
    }
    if (name === "inspect_conversation_turn_model")
      return { model: "fixture-model" };
    if (name === "lookup") return replies.get(args.operationId);
    assert.equal(name, "dispatch");
    assert.equal(replies.has(args.operationId), false);
    const result = {
      operation_id: args.operationId,
      child_operation_id: randomUUID(),
      status: "completed",
      conversation_id: conversationId,
      turn_id: randomUUID(),
    };
    replies.set(args.operationId, result);
    return result;
  },
  async receive() {
    throw new Error("Unexpected unclassified handoff");
  },
};
const run = (request) => coordinateSuiteOperation(request, transport);
const denied = (request = send(), code = "data_classification_denied") =>
  assert.rejects(run(request), { code });
await allow(destination);
process.env.CONDUCTOR_SENTINEL_MODE = "observe";
await denied(send(), "policy_unavailable");
process.env.CONDUCTOR_SENTINEL_MODE = "enforce";
await writeFile(file, "{}");
await denied(send(), "configuration");
await write(...Array(2).fill({ ...workspace, destinations: [destination] }));
await denied();
await allow(destination, destination);
await denied();
for (const field of ["provider", "environmentId", "ownerRoute"]) {
  await allow({ ...destination, [field]: "other" });
  await denied();
}
await allow(destination);
await denied(send(true));
await allow({ ...destination, device: { ...device, instance: randomUUID() } });
await denied(send(true));
await denied();
assert.equal(replies.size, 0);
await allow(destination, { ...destination, device });
const originalFetch = globalThis.fetch;
let classified = 0;
let verified = 0;
globalThis.fetch = async (url, options) => {
  const response = await originalFetch(url, options);
  if (new URL(url).pathname === "/v1/decision-principal") {
    assert.equal(JSON.parse(options.body).operation, "conversation.send");
    assert(response.ok);
    verified++;
    return response;
  }
  const context = JSON.parse(options.body).request.context;
  assert.equal(context.conversation_data.classification, "internal");
  assert.equal(
    context.conversation_data.runtime,
    context.device_id ? "paired" : "local",
  );
  classified++;
  if (classified === 1)
    await write({
      ...workspace,
      classification: "restricted",
      destinations: [destination],
    });
  return response;
};
const first = send();
await denied(first);
assert.equal(replies.size, 0);
await allow(destination, { ...destination, device });
assert.equal((await run(first)).status, "completed");
assert.equal((await run(send(true))).status, "completed");
await allow();
await denied();
assert.equal((await run(first)).status, "completed");
assert.equal(replies.size, 2);
assert.equal(classified, 3);
assert.equal(verified, 1);
globalThis.fetch = originalFetch;
const child = join(root, "other-workspace");
await mkdir(child);
const receiving = { ...destination, environmentId: "fixture-env" };
const childGrant = {
  ...workspace,
  workingDirectory: hash(child),
  destinations: [receiving],
};
const parentGrant = { ...workspace, destinations: [receiving] };
const captured = () => ({
  operationId: `suite-tool:${randomUUID()}`,
  intent: hash(randomUUID()),
  startup: {
    source: "suite_chat_tool",
    kind: "terminal_delegation",
    provider: "codex",
    profile: "work",
    environmentId: "fixture-env",
    cwd: child,
    permissionMode: "full-access",
    parentConversationId: conversationId,
    parentLaunchOperation: "original-chat",
  },
});
await write(childGrant);
await denied(captured());
await write(childGrant, { ...parentGrant, destinations: [destination] });
await denied(captured());
await write(childGrant, { ...parentGrant, classification: "restricted" });
await denied(captured());
assert.equal(replies.size, 2);
await write(childGrant, parentGrant);
const missing = captured();
delete missing.startup.parentLaunchOperation;
await denied(missing);
let inspected = false;
globalThis.fetch = async (url, options) => {
  const response = await originalFetch(url, options);
  const body = options?.body && JSON.parse(options.body);
  if (body?.request?.operation === "delegation.assign") {
    assert.deepEqual(body.request.context.conversation_data.sources, {
      parent: hash(root),
      predecessor: null,
    });
    inspected = true;
    await write(childGrant);
  }
  return response;
};
await denied(captured());
assert(inspected);
assert.equal(replies.size, 2);
globalThis.fetch = originalFetch;
await write(childGrant, parentGrant);
const accepted = captured();
assert.equal((await run(accepted)).status, "completed");
assert.equal(replies.size, 3);
await write(childGrant);
assert.equal((await run(accepted)).status, "completed");
assert.equal(replies.size, 3);
