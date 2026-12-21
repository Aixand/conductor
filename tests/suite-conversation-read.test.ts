import { randomUUID } from "node:crypto";
import { dirname } from "node:path";
import { afterEach, expect, test, vi } from "vitest";
import { authorizeSuiteConversationRead as authorize } from "../packages/orchestration/conversation/dist/suite-conversation-read.js";

afterEach(() => vi.unstubAllEnvs());

function request() {
  const cwd = process.cwd();
  vi.stubEnv("CONDUCTOR_WORKSPACE", cwd);
  vi.stubEnv("CONDUCTOR_SENTINEL_MODE", undefined);
  vi.stubEnv("CONDUCTOR_SENTINEL_URL", undefined);
  const executionId = randomUUID();
  return {
    cwd,
    readerCwd: cwd,
    parent: executionId,
    executionId,
    relationship: "self",
    readerProjectId: null,
    projectId: null,
    provider: "codex",
    environmentId: "work",
    owner: "a".repeat(64),
    toolFingerprint: "b".repeat(64),
    referenceDigest: `sha256:${"c".repeat(64)}`,
    operationId: randomUUID(),
    scope: randomUUID(),
    phase: "release",
    providerTranscript: false,
    responseMac: "d".repeat(64),
    responseBytes: 16,
    query: { tool: "read_conversation_events", after_sequence: 0 },
  };
}

test("requires both retained directories and enforcing credentials", async () => {
  const read = request();
  await expect(authorize(read)).rejects.toMatchObject({
    code: "policy_unavailable",
  });
  for (const key of ["cwd", "readerCwd"]) {
    await expect(
      authorize({ ...read, [key]: dirname(read.cwd) }),
    ).rejects.toMatchObject({ code: "workspace_scope" });
  }
});

test("rejects inconsistent sharing, transcript and identity evidence before contacting Sentinel", async () => {
  const { responseMac, responseBytes, providerTranscript, ...base } = request();
  const read = { ...base, responseMac, responseBytes, providerTranscript };
  for (const input of [
    { ...base, phase: "share" },
    { ...base, phase: "transcript" },
    { ...read, providerTranscript: true },
    { ...read, relationship: "other_chat" },
    { ...read, projectId: "other" },
    { ...read, parent: randomUUID() },
  ]) {
    await expect(authorize(input)).rejects.toMatchObject({
      code: "validation",
    });
  }
});

test("rejects extra content, out-of-range sizes and selectors for other tools", async () => {
  const read = request();
  for (const change of [
    { responseBytes: 262145 },
    { responseMac: "unverified" },
    { transcript: "private" },
    { query: { ...read.query, turn_id: "other" } },
    { query: { ...read.query, after_sequence: -1 } },
    { query: { tool: "inspect_conversation_delivery", queue_id: "../other" } },
  ]) {
    await expect(authorize({ ...read, ...change })).rejects.toMatchObject({
      name: "ZodError",
    });
  }
});

test("the Suite panel cannot impersonate a captured reader or access another Chat", async () => {
  const panel = { ...request(), source: "suite_chat" };
  await expect(authorize(panel)).rejects.toMatchObject({ code: "validation" });
  const read = {
    ...panel,
    query: { tool: "read_conversation_background_agent", agent_id: "child" },
  };
  await expect(authorize(read)).rejects.toMatchObject({
    code: "policy_unavailable",
  });
  await expect(
    authorize({ ...read, parent: randomUUID(), relationship: "owned" }),
  ).rejects.toMatchObject({ code: "validation" });
  await expect(authorize({ ...read, source: "unknown" })).rejects.toMatchObject(
    { name: "ZodError" },
  );
});

test("paired views require a matching device and a self-scoped companion path", async () => {
  const cwd = "C:\\workspace\\fixture";
  const read = {
    ...request(),
    cwd,
    readerCwd: cwd,
    source: "suite_chat_paired",
    device: { id: randomUUID(), instance: randomUUID() },
    query: { tool: "inspect_conversation_background" },
  };
  await expect(authorize(read)).rejects.toMatchObject({
    code: "policy_unavailable",
  });
  for (const change of [
    { device: undefined },
    { source: "suite_chat" },
    { source: undefined },
    { cwd: "relative" },
    { cwd: "C:\\workspace\\..\\other" },
    { provider: "unknown" },
  ])
    await expect(authorize({ ...read, ...change })).rejects.toMatchObject({
      code: "workspace_scope",
    });
  for (const change of [
    { readerCwd: "C:\\other" },
    { query: { tool: "inspect_conversation" } },
    { relationship: "owned", parent: randomUUID() },
  ])
    await expect(authorize({ ...read, ...change })).rejects.toMatchObject({
      code: "validation",
    });
});
