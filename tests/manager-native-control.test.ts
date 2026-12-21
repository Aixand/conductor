import { execFile, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, test } from "vitest";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const managerPython = process.env.CONDUCTOR_FIXTURE_PYTHON;
const fixture = fileURLToPath(
  new URL("./fixtures/manager-native-control.py", import.meta.url),
);
const cli = fileURLToPath(
  new URL(
    "../packages/orchestration/conversation/dist/cli.js",
    import.meta.url,
  ),
);
const exec = promisify(execFile);

test.skipIf(process.platform !== "linux" || !managerPython || !sentinelPython)(
  "binds Manager CLI attach and stop to the reviewed native backend",
  async () => {
    if (!managerPython || !sentinelPython)
      throw new Error("Configure integration interpreters.");
    const root = await mkdtemp(join(tmpdir(), "manager-native-control-"));
    const sentinel = await startSentinel(root);
    const host = spawn(managerPython, [fixture, "host", root], {
      stdio: ["pipe", "pipe", "inherit"],
    });
    const hostClosed = once(host, "close");
    const lines = createInterface({ input: host.stdout });
    let replaceBackend = false;
    const allowed: Record<string, string> = {};
    const proxy = createServer((request, response) => {
      void (async () => {
        const chunks: Buffer[] = [];
        for await (const chunk of request) chunks.push(Buffer.from(chunk));
        const body = Buffer.concat(chunks).toString();
        const upstream = await fetch(
          new URL(request.url ?? "/", sentinel.url),
          {
            method: request.method,
            headers: {
              authorization: String(request.headers.authorization),
              "content-type": "application/json",
            },
            ...(body ? { body } : {}),
          },
        );
        const reply = await upstream.text();
        if (request.url === "/v1/evaluate" && upstream.ok) {
          const decision = JSON.parse(reply);
          const { context } = JSON.parse(body).request;
          if (decision.effect === "ALLOW") {
            allowed[context.native_action] = decision.decision_id;
            expect(context.quota_state).toBe("not_required");
            if (replaceBackend && context.native_action === "attach") {
              replaceBackend = false;
              await exec(managerPython, [fixture, "replace", root]);
            }
          }
        }
        response
          .writeHead(upstream.status, { "content-type": "application/json" })
          .end(reply);
      })().catch(() => response.destroy());
    });
    try {
      const first = await lines[Symbol.asyncIterator]().next();
      if (first.done)
        throw new Error("The native backend fixture exited before readiness.");
      const { run, thread, directThread, directPid, environmentId } =
        JSON.parse(first.value);
      const publish = (denyDirect: boolean, generation: number) =>
        exec(sentinelPython, [
          "-c",
          `
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
deny = {"id":"deny-direct-stop","effect":"DENY","reason":"Block direct writer stop.",
        "when":{"field":"context.runtime","op":"eq","value":"direct"}}
for action, operation in (("attach","conversation.resume"),("stop","conversation.native_stop")):
    if action == "attach" and sys.argv[3] != "0":
        continue
    rules = [{"id":"review-"+action,"effect":"REQUIRE_APPROVAL","independent_reviewer":True,
              "reason":"Review exact native control.","when":{"field":"context.source","op":"eq","value":"manager_cli"}}]
    if action == "stop" and sys.argv[2] == "true":
        rules.insert(0, deny)
    spec = {"schema_version":1,"id":"native-control-"+action,"scope":{"type":"instance"},
            "operation":operation,"rules":rules}
    draft = sentinel.save_draft(spec, expected_generation=int(sys.argv[3]))
    sentinel.publish(spec["id"], expected_generation=draft["draft_generation"])
`,
          join(root, "sentinel.sqlite3"),
          String(denyDirect),
          String(generation),
        ]);
      await publish(true, 0);
      const listening = once(proxy, "listening");
      proxy.listen(0, "127.0.0.1");
      await listening;
      const file = join(root, "routes.json");
      const grant = JSON.stringify({
        workspaces: [
          {
            projectId: "fixture-project",
            workingDirectory: createHash("sha256")
              .update(JSON.stringify(join(root, "workspace")))
              .digest("hex"),
            classification: "internal",
            destinations: [
              {
                ownerRoute: "manager-native-cli",
                provider: "codex",
                environmentId,
                native: { profile: "work", runtime: "codex-live" },
              },
            ],
          },
        ],
      });
      const env = {
        ...process.env,
        AGENT_MANAGER_CONDUCTOR_CLI: cli,
        CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE: file,
        CONDUCTOR_WORKSPACE: join(root, "workspace"),
        CONDUCTOR_SENTINEL_MODE: "enforce",
        CONDUCTOR_SENTINEL_URL: `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`,
        CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
        CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
        CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
        CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "120",
      };
      const invoke = (...args: string[]) =>
        exec(managerPython, [fixture, "cli", root, ...args], {
          env,
          timeout: 18_000,
        });
      const blocked = async (...args: string[]) => {
        try {
          await invoke(...args);
        } catch (error) {
          expect(error).toMatchObject({ code: 2 });
          return (error as { stderr: string }).stderr;
        }
        throw new Error("Native control unexpectedly succeeded.");
      };
      const approval = (message: string) => {
        const id = /Sentinel approval (\S+) is required/.exec(message)?.[1];
        expect(id).toEqual(expect.any(String));
        return String(id);
      };
      const review = async (id: string, operation: string) => {
        const headers = {
          authorization: `Bearer ${sentinel.operator}`,
          "content-type": "application/json",
        };
        const request = await fetch(`${sentinel.url}/v1/approvals/${id}`, {
          headers,
        });
        expect(await request.json()).toMatchObject({ request: { operation } });
        const reply = await fetch(`${sentinel.url}/v1/approvals/${id}/review`, {
          method: "POST",
          headers,
          body: JSON.stringify({ resolution: "approved" }),
        });
        expect(reply.status).toBe(200);
      };

      const observed = join(root, "attachments.jsonl");
      const open = ["open", thread];
      await writeFile(file, '{"workspaces":[]}');
      expect(await blocked(...open)).toContain("unique grant");
      await writeFile(file, grant);
      const firstReview = approval(await blocked(...open));
      expect(approval(await blocked(...open))).toBe(firstReview);
      await review(firstReview, "conversation.resume");
      replaceBackend = true;
      expect(await blocked(...open)).toContain("live conversation changed");
      await expect(readFile(observed)).rejects.toMatchObject({
        code: "ENOENT",
      });
      const secondReview = approval(await blocked(...open));
      expect(secondReview).not.toBe(firstReview);
      await review(secondReview, "conversation.resume");
      await writeFile(file, '{"workspaces":[]}');
      expect(await blocked(...open)).toContain("unique grant");
      await expect(readFile(observed)).rejects.toMatchObject({
        code: "ENOENT",
      });
      await writeFile(file, grant);
      // Continue and open reach the same attachment to this live session.
      await invoke("continue", thread, "--profile", "work");
      expect(JSON.parse(await readFile(observed, "utf8"))).toMatchObject({
        args: [
          "--remote",
          `unix://${join(root, "app.sock")}`,
          "resume",
          thread,
        ],
        program: join(root, "replacement"),
        secrets: [],
      });
      expect(approval(await blocked(...open))).not.toBe(secondReview);

      await rm(file);
      expect(await blocked("stop", directThread)).toContain("Sentinel denied");
      expect(() => process.kill(directPid, 0)).not.toThrow();
      const stop = ["stop", run, "--json"];
      await review(
        approval(await blocked(...stop)),
        "conversation.native_stop",
      );
      const stopped = JSON.parse((await invoke(...stop)).stdout);
      expect(stopped).toMatchObject({
        status: "stopped",
        policy_decision_id: allowed.stop,
      });
      const retained = await readFile(
        join(root, "manager", "codex", "sdk-runs", `${run}.json`),
        "utf8",
      );
      expect(JSON.parse(retained)).toMatchObject({
        status: "finished",
        attach_policy_decision_id: allowed.attach,
        stop_policy_decision_id: allowed.stop,
      });
      expect(JSON.parse((await invoke(...stop)).stdout)).toMatchObject({
        status: "already_closed",
        policy_decision_id: stopped.policy_decision_id,
      });
      await publish(false, 1);
      await review(
        approval(await blocked("stop", directThread)),
        "conversation.native_stop",
      );
      const direct = JSON.parse(
        (await invoke("stop", directThread, "--json")).stdout,
      );
      expect(direct).toMatchObject({
        status: "stopped",
        policy_decision_id: allowed.stop,
      });
    } finally {
      if (proxy.listening) {
        const closed = once(proxy, "close");
        proxy.close();
        proxy.closeAllConnections();
        await closed;
      }
      lines.close();
      host.stdin.end();
      await hostClosed;
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  45_000,
);
