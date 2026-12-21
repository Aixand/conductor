import { execFile, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, it, vi } from "vitest";
import {
  SentinelPolicy,
  SentinelPolicyError,
} from "../packages/core/operations/dist/sentinel.js";
import { ManagerHost } from "../packages/integrations/manager-suite/dist/index.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const execute = promisify(execFile);
const fixture = (name: string) => fileURLToPath(new URL(name, import.meta.url));
const fingerprint = (value: string) =>
  createHash("sha256").update(value).digest("hex");

it.for([
  "managed Codex",
  "native Codex",
  "handoff drift",
  "changed prompt",
  "untrusted store",
  "Suite Chat",
  "Suite Chat drift",
  "Suite Chat revised skill",
  "Suite Chat OpenCode",
  "Suite Chat native Codex",
])(
  "binds the reviewed skill and prompt selection for %s",
  async (scenario, context) => {
    const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
    const suite = process.env.CONDUCTOR_SUITE_ROOT;
    const openCode = scenario === "Suite Chat OpenCode";
    const executable = process.env.CONDUCTOR_NATIVE_OPENCODE_BINARY;
    const real = scenario.endsWith("native Codex");
    const binary = real
      ? process.env.CONDUCTOR_NATIVE_CODEX_BINARY
      : process.env.CONDUCTOR_MANAGED_CODEX_FIXTURE;
    if (
      !python ||
      !suite ||
      !sentinelPython ||
      !binary ||
      (openCode && !executable) ||
      (!real &&
        process.platform === "win32" &&
        !process.env.CM_TEST_COMMAND_LAUNCHER)
    )
      return context.skip();
    const root = await mkdtemp(join(await realpath(tmpdir()), "mr-"));
    const sentinel = await startSentinel(root);
    const host = spawn(
      python,
      openCode && executable
        ? [
            fixture("./fixtures/openrouter-conversation-start.py"),
            root,
            suite,
            executable,
            dirname(binary),
            "chat",
          ]
        : [
            fixture("./fixtures/turn-spend-owner.py"),
            root,
            suite,
            binary,
            ...(real ? ["--native-codex-binary"] : []),
          ],
      {
        stdio: ["pipe", "pipe", "inherit"],
        env: {
          ...process.env,
          ...(real && { CONVERSATION_MANAGER_RUNTIME_CAPABILITIES: "1" }),
        },
      },
    );
    const exited = new Promise((resolve) => host.once("close", resolve));
    const lines = createInterface({ input: host.stdout });
    let service: ConversationService | undefined;
    let chat: ((op: string) => Promise<unknown>) | undefined;
    try {
      const first = await lines[Symbol.asyncIterator]().next();
      if (first.done) throw new Error("No retained owner");
      const {
        descriptor,
        workspace,
        environmentId,
        modelProxy,
        native = join(root, "native"),
      } = JSON.parse(first.value);
      const configure = async (action: string) =>
        JSON.parse(
          (
            await execute(python, [
              fixture("./fixtures/managed-launch-resources.py"),
              root,
              native,
              action,
            ])
          ).stdout,
        );
      const { store, revision, skill, skillTarget } = await configure(
        openCode ? "setup-opencode" : "setup",
      );
      const owner = await ManagerHost.connect(descriptor);
      const headers = {
        authorization: `Bearer ${sentinel.operator}`,
        "content-type": "application/json",
      };
      let snapshot = "";
      const approve = async (id: string) => {
        const url = `${sentinel.url}/v1/approvals/${id}`;
        const saved = await (await fetch(url, { headers })).json();
        expect(JSON.stringify(saved)).not.toContain("private-");
        expect(saved.request.context.managed_resources).toMatchObject({
          instructions: [
            {
              publisher: "local",
              package: "review",
              prompt: "review",
              revision,
            },
          ],
          render_digest: `sha256:${fingerprint(JSON.stringify("[user]\nprivate-instructions\n"))}`,
          skills: openCode
            ? []
            : scenario.startsWith("Suite Chat")
              ? [
                  {
                    name: "audit",
                    digest: skill.digest,
                    publisher: "example",
                    skill_id: "security-review",
                    revision: skillTarget.revision,
                  },
                ]
              : [{ name: "audit", digest: skill.digest }],
        });
        snapshot = saved.request.context.managed_resources.snapshot_digest;
        expect(snapshot).toMatch(/^sha256:[0-9a-f]{64}$/);
        const review = await fetch(`${url}/review`, {
          method: "POST",
          headers,
          body: JSON.stringify({ resolution: "approved" }),
        });
        expect(review.status).toBe(200);
        await review.body?.cancel();
      };
      const creations = join(native, "creations.jsonl");
      if (scenario.startsWith("Suite Chat")) {
        let key = randomUUID();
        const args = {
          key,
          provider: openCode ? "opencode" : "codex",
          profile: "work",
          cwd: workspace,
          model: openCode
            ? "openrouter/openai/gpt-4o"
            : real
              ? "gpt-5.4"
              : "fixture-model",
          ...(!openCode && { permissionMode: "read-only" }),
          resources: {
            ...(!openCode && {
              skills: { add: [{ target: skillTarget, required: true }] },
            }),
            instructions: {
              mode: "replace",
              required: true,
              target: {
                kind: "managed",
                store,
                publisher_id: "local",
                package_id: "review",
                prompt: "review",
              },
            },
          },
        };
        const call = async (
          op: string,
          probe?: "actor" | "instructions" | "missing",
        ) =>
          JSON.parse(
            (
              await execute(
                python,
                [
                  fixture("./fixtures/suite-embedded-chat-owner.py"),
                  root,
                  suite,
                  op,
                  JSON.stringify(
                    op === "cleanup"
                      ? {}
                      : op === "chat-send"
                        ? {
                            chatId: key,
                            key: randomUUID(),
                            text: "use audit",
                            fixtureNativeThread: real,
                          }
                        : args,
                  ),
                ],
                {
                  env: {
                    ...process.env,
                    ...(openCode && {
                      HTTPS_PROXY: modelProxy,
                      https_proxy: modelProxy,
                      NO_PROXY: "127.0.0.1,localhost",
                      no_proxy: "127.0.0.1,localhost",
                      NODE_EXTRA_CA_CERTS: join(root, "model.pem"),
                      SSL_CERT_FILE: join(root, "model.pem"),
                      CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "180",
                    }),
                    ...((openCode || real) && {
                      CONDUCTOR_SENTINEL_MCP_TOOL_INVENTORY:
                        probe === "missing" ? "0" : "1",
                      CONDUCTOR_FIXTURE_DRIFT_CHAT_INSTRUCTIONS:
                        probe === "instructions" ? "1" : "0",
                      CONVERSATION_MANAGER_RUNTIME_CAPABILITIES: "1",
                      CONVERSATION_MANAGER_OPENCODE_MCP_INVENTORY: "1",
                    }),
                    SUITE_CONDUCTOR_CHAT_ROUTE: "1",
                    SUITE_CONDUCTOR_NODE: process.execPath,
                    SUITE_CONDUCTOR_CLI: fixture(
                      "../packages/orchestration/conversation/dist/cli.js",
                    ),
                    CONDUCTOR_STATE_DIR: join(root, "state"),
                    CONDUCTOR_SENTINEL_URL: sentinel.url,
                    CONDUCTOR_SENTINEL_MODE: "enforce",
                    CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
                    CONDUCTOR_SENTINEL_ACTOR:
                      probe === "actor" ? "other-actor" : "fixture-actor",
                    CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
                  },
                },
              )
            ).stdout,
          );
        chat = call;
        const held = await call("chat-create");
        expect(held, JSON.stringify(held)).toMatchObject({
          error: { code: "policy_approval_required" },
          owner: null,
        });
        const [pending] = await configure("pending");
        await approve(pending.approval_id);
        if (scenario === "Suite Chat drift") {
          await writeFile(
            join(skill.export, "SKILL.md"),
            "changed-after-review",
          );
          const result = await call("chat-create");
          expect(result).toMatchObject({
            error: { code: "resource_changed" },
            owner: null,
          });
          await expect(readFile(creations)).rejects.toMatchObject({
            code: "ENOENT",
          });
          return;
        }
        if (scenario === "Suite Chat revised skill") {
          const updated = await configure("update-skill");
          expect(updated.digest).not.toBe(skill.digest);
          expect(updated.revision).not.toBe(skillTarget.revision);
          expect(await call("chat-create")).toMatchObject({
            error: { code: "resource_changed" },
            owner: null,
          });
          key = randomUUID();
          args.key = key;
          skillTarget.revision = updated.revision;
          skill.digest = updated.digest;
          expect(await call("chat-create")).toMatchObject({
            error: { code: "policy_approval_required" },
            owner: null,
          });
          await expect(readFile(creations)).rejects.toMatchObject({
            code: "ENOENT",
          });
          const next = (await configure("pending")).find(
            (item: { approval_id: string }) =>
              item.approval_id !== pending.approval_id,
          );
          expect(next).toBeDefined();
          await approve(next.approval_id);
        }
        await configure("change");
        const launch = await call("chat-create");
        expect(launch, JSON.stringify(launch)).toMatchObject({
          response: { sessionConfirmed: true },
        });
        if (real || openCode) {
          await execute(sentinelPython, [
            "-c",
            `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
trusted = dict(all=[
    dict(field="context.runtime_launch_snapshot", op="eq", value=sys.argv[2]),
    dict(field="context.runtime_capabilities.instruction_delivery", op="eq", value=sys.argv[3])])
key = "test-chat-resources"
saved = s.save_draft(dict(schema_version=1, id=key, operation="conversation.send",
    scope=dict(type="project", id="fixture-project"), rules=[
        dict(id="deny", effect="DENY", reason="Require the reviewed resources.", when={"not": trusted}),
        dict(id="allow", effect="ALLOW", reason="The worker retained the approved selection.", when=trusted)]))
s.publish(key, expected_generation=saved["draft_generation"])`,
            join(root, "sentinel.sqlite3"),
            snapshot,
            real ? "thread_accepted" : "entry_readback",
          ]);
          for (const probe of ["actor", "instructions", "missing"] as const) {
            const rejected = await call("chat-send", probe);
            expect(rejected, JSON.stringify(rejected)).toMatchObject({
              error: {
                code:
                  probe === "missing" ? "policy_denied" : "resource_changed",
              },
            });
          }
        }
        const sent = await call("chat-send");
        expect(sent.error, JSON.stringify(sent)).toBeUndefined();
        if (real) {
          expect(sent.status).toBe("completed");
          const requests = (
            await readFile(join(root, "model-requests.jsonl"), "utf8")
          )
            .trim()
            .split("\n");
          expect(JSON.parse(requests[0])).toMatchObject({
            instructions: true,
            skill: true,
          });
          return;
        }
        if (openCode) {
          expect(sent.status).toBe("completed");
          expect(
            JSON.parse(
              await readFile(join(workspace, "prompt-delivery"), "utf8"),
            ),
          ).toEqual({
            reviewed: true,
            replacement: false,
          });
          return;
        }
        await vi.waitFor(
          async () => {
            const turn = JSON.parse(
              (await readFile(join(native, "turns.jsonl"), "utf8")).trim(),
            );
            expect(turn.input).toContainEqual({
              type: "skill",
              name: "audit",
              path: join(skill.export, "SKILL.md"),
            });
          },
          { timeout: 10000 },
        );
      } else {
        const operationKey = "start";
        const open = async (approvalId?: string, actor = "fixture-actor") => {
          service?.close();
          service = await ConversationService.open({
            owner,
            workspace,
            stateDirectory: join(root, "state"),
            mcpToolInventory: real,
            policy: new SentinelPolicy({
              url: sentinel.url,
              token: sentinel.client,
              actor,
              project: "fixture-project",
              ...(approvalId && { approval: { operationKey, approvalId } }),
            }),
          });
          return service;
        };
        const request = {
          operationId: operationKey,
          provider: "codex" as const,
          environmentId,
          cwd: workspace,
          model: real ? "gpt-5.4" : "fixture-model",
          resources: {
            instructions: {
              store,
              publisher: "local",
              package: "review",
              prompt: "review",
            },
            skills: [skill],
          },
        };
        const original = await open();
        if (scenario === "untrusted store") {
          request.resources.instructions.store = await configure("other-store");
          await expect(original.start(request)).rejects.toMatchObject({
            code: "policy_denied",
          });
          expect(await configure("pending")).toHaveLength(0);
          await expect(readFile(creations)).rejects.toMatchObject({
            code: "ENOENT",
          });
          return;
        }
        const held = await original
          .start(request)
          .catch((value: unknown) => value);
        expect(held).toBeInstanceOf(SentinelPolicyError);
        expect(held, JSON.stringify(held)).toMatchObject({
          code: "policy_approval_required",
        });
        const id = (held as SentinelPolicyError).decision?.approval_id;
        if (!id) throw new Error("Missing resource review");
        await expect(readFile(creations)).rejects.toMatchObject({
          code: "ENOENT",
        });
        await approve(id);
        const reviewed = await open(id);
        if (scenario === "changed prompt") {
          await configure("change");
          await expect(reviewed.start(request)).rejects.toBeInstanceOf(
            SentinelPolicyError,
          );
          await expect(readFile(creations)).rejects.toMatchObject({
            code: "ENOENT",
          });
          return;
        }
        if (scenario === "handoff drift") {
          const submit = owner.start.bind(owner);
          vi.spyOn(owner, "start").mockImplementationOnce(async (input) => {
            await configure("change");
            return submit(input);
          });
          const rejected = await reviewed.start(request);
          expect(rejected).toMatchObject({
            error: { code: "resource_changed" },
          });
          await expect(readFile(creations)).rejects.toMatchObject({
            code: "ENOENT",
          });
          return;
        }
        const started = await reviewed.start(request);
        expect(started).toMatchObject({
          status: "completed",
          conversationId: expect.any(String),
        });
        const conversationId = started.conversationId;
        if (!conversationId) throw new Error("Missing launched conversation");
        expect((await reviewed.start(request)).conversationId).toBe(
          conversationId,
        );
        if (real) {
          const inspect = owner.inspectConversationMcpTurnInventory.bind(owner);
          for (const key of ["instruction_digest", "skill_digest"]) {
            const spy = vi
              .spyOn(owner, "inspectConversationMcpTurnInventory")
              .mockImplementationOnce(async (id) => {
                const result = (await inspect(id)) as {
                  runtime_capabilities: Record<string, string>;
                };
                result.runtime_capabilities[key] = `sha256:${"1".repeat(64)}`;
                return result;
              });
            try {
              await expect(
                reviewed.send({
                  conversationId,
                  text: "block substituted resources",
                  operationId: `drift-${key}`,
                }),
              ).rejects.toMatchObject({ code: "resource_changed" });
            } finally {
              spy.mockRestore();
            }
          }
        }
        const sent = await reviewed.send({
          conversationId,
          text: "use audit",
          operationId: "use",
        });
        expect(sent.status).toBe("accepted");
        await vi.waitFor(
          async () =>
            expect(await owner.inspect(conversationId)).toMatchObject({
              active_turn: null,
            }),
          { timeout: 15000 },
        );
        expect(
          await owner.result(conversationId, sent.turnId as string),
        ).toMatchObject({ status: "completed" });
        if (real) {
          const observed = JSON.parse(
            (await readFile(join(root, "model-requests.jsonl"), "utf8"))
              .trim()
              .split("\n")[0],
          );
          expect(observed).toMatchObject({ instructions: true, skill: true });
          // Require the original decision's resource snapshot on a real fork.
          await execute(sentinelPython, [
            "-c",
            `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
for operation in ("conversation.send", "conversation.fork"):
    key = "test-resource-" + operation.split(".")[-1]
    rules = [dict(id="allow", effect="ALLOW", reason="Exercise the trusted fixture.",
                  when=dict(field="actor_id", op="eq", value="fixture-actor"))]
    rules.append(dict(id="require-origin", effect="DENY", reason="Keep the approved resources.",
        when={"not":dict(field="context.runtime_launch_snapshot", op="eq", value=sys.argv[2])}))
    saved = s.save_draft(dict(schema_version=1, id=key, operation=operation,
                              scope=dict(type="project", id="fixture-project"), rules=rules))
    s.publish(key, expected_generation=saved["draft_generation"])`,
            join(root, "sentinel.sqlite3"),
            started.resourceSnapshotRef ?? "missing",
          ]);
          const other = await open(undefined, "other-actor");
          await expect(
            other.send({
              conversationId,
              operationId: "other-actor",
              text: "different authority",
            }),
          ).rejects.toMatchObject({ code: "resource_changed" });
          await expect(
            other.control({
              conversationId,
              operationId: "other-actor-fork",
              action: "fork",
            }),
          ).rejects.toMatchObject({ code: "resource_changed" });
          const fresh = await open();
          const control = owner.control.bind(owner);
          for (const field of [
            "expectedMcpInventory",
            "expectedResourceSnapshot",
          ] as const) {
            const stale = vi
              .spyOn(owner, "control")
              .mockImplementationOnce((id, key, command) => {
                if (command.action !== "fork")
                  throw new Error("Expected a fork");
                expect(command.expectedResourceSnapshot).toBe(
                  started.resourceSnapshotRef,
                );
                expect(command.expectedMcpInventory).toMatch(/^sha256:/);
                return control(id, key, {
                  ...command,
                  [field]: `sha256:${"f".repeat(64)}`,
                });
              });
            try {
              expect(
                await fresh.control({
                  conversationId,
                  operationId: `stale-${field}`,
                  action: "fork",
                }),
              ).toMatchObject({
                status: "failed",
                error: {
                  code:
                    field === "expectedMcpInventory"
                      ? "mcp_inventory_changed"
                      : "resource_changed",
                },
              });
            } finally {
              stale.mockRestore();
            }
          }
          const child = await fresh.control({
            operationId: "fork-review",
            action: "fork",
            conversationId,
          });
          expect(child).toMatchObject({
            status: "completed",
            conversationId: expect.any(String),
          });
          if (!child.conversationId) throw new Error("No child");
          expect(child.resourceSnapshotRef).toBe(started.resourceSnapshotRef);
          const follow = await fresh.send({
            conversationId: child.conversationId,
            operationId: "use-child",
            text: "use audit",
          });
          expect(follow).toMatchObject({ status: "accepted" });
          await expect
            .poll(
              () =>
                owner.result(child.conversationId ?? "", follow.turnId ?? ""),
              { timeout: 20000 },
            )
            .toMatchObject({ status: "completed" });

          // The live render still matches, but an inconsistent intermediate
          // receipt cannot provide a chain of custody for another generation.
          const corrupt = vi
            .spyOn(owner, "control")
            .mockImplementationOnce(async (...args) => {
              const receipt = await control(...args);
              return {
                ...receipt,
                result: {
                  ...(receipt.result as object),
                  resource_snapshot_ref: `sha256:${"f".repeat(64)}`,
                },
              };
            });
          try {
            const next = await fresh.control({
              operationId: "fork-substituted",
              action: "fork",
              conversationId: child.conversationId,
            });
            if (!next.conversationId)
              throw new Error("No second-generation fork");
            await expect(
              fresh.send({
                conversationId: next.conversationId,
                operationId: "refuse-substituted",
                text: "block an inconsistent receipt",
              }),
            ).rejects.toMatchObject({ code: "resource_changed" });
            await expect(
              fresh.control({
                conversationId: next.conversationId,
                operationId: "refuse-grandchild",
                action: "fork",
              }),
            ).rejects.toMatchObject({ code: "resource_changed" });
          } finally {
            corrupt.mockRestore();
          }
          return;
        }
        const turns = join(native, "turns.jsonl");
        expect(
          JSON.parse((await readFile(turns, "utf8")).trim()).input,
        ).toContainEqual({
          type: "skill",
          name: "audit",
          path: join(skill.export, "SKILL.md"),
        });
        const catalog = join(native, "fixture-skills.json");
        const installed = await readFile(catalog);
        await writeFile(catalog, "[]");
        const disabled = await reviewed.send({
          conversationId,
          text: "disabled",
          operationId: "disabled",
        });
        await vi.waitFor(
          async () =>
            expect(await owner.inspect(conversationId)).toMatchObject({
              active_turn: null,
            }),
          { timeout: 10000 },
        );
        expect(
          await owner.result(conversationId, disabled.turnId as string),
        ).toMatchObject({ status: "failed" });
        await writeFile(catalog, installed);
        await writeFile(join(skill.export, "SKILL.md"), "private-tampered");
        await expect(
          reviewed.start({ ...request, operationId: "tampered" }),
        ).rejects.toMatchObject({ code: "resource_unavailable" });
        const refused = await reviewed.send({
          conversationId,
          text: "changed",
          operationId: "changed",
        });
        await vi.waitFor(
          async () =>
            expect(await owner.inspect(conversationId)).toMatchObject({
              active_turn: null,
            }),
          { timeout: 10000 },
        );
        expect(
          await owner.result(conversationId, refused.turnId as string),
        ).toMatchObject({ status: "failed" });
        expect((await readFile(turns, "utf8")).trim().split("\n")).toHaveLength(
          1,
        );
      }
      expect(
        (await readFile(creations, "utf8")).trim().split("\n"),
      ).toHaveLength(1);
      expect(
        (await readFile(join(native, "instruction-digests"), "utf8")).trim(),
      ).toBe(fingerprint("[user]\nprivate-instructions\n"));
    } finally {
      service?.close();
      try {
        await chat?.("cleanup");
      } finally {
        lines.close();
        host.stdin.end();
        await exited;
        await sentinel.close();
        await rm(root, { recursive: true, force: true });
      }
    }
  },
  120000,
);
