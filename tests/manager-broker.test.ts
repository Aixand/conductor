import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { expect, it, vi } from "vitest";
import type { GovernedOperation } from "../packages/core/operations/dist/sentinel.js";
import { ManagerHost } from "../packages/integrations/manager-suite/dist/index.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";

const python = process.env.CONDUCTOR_MANAGER_BROKER_FIXTURE_PYTHON;
const fixture = fileURLToPath(
  new URL("./fixtures/manager-broker.py", import.meta.url),
);

it.skipIf(!python)(
  "connects to the Suite broker over its private local endpoint",
  async () => {
    if (!python)
      throw new Error("Configure the Suite broker fixture interpreter.");
    const home = await mkdtemp(resolve(tmpdir(), "manager-broker-"));
    const child = spawn(python, ["-B", fixture, home], {
      stdio: ["pipe", "pipe", "inherit"],
    });
    const closed = once(child, "close");
    const output = createInterface({ input: child.stdout });
    try {
      const lines = output[Symbol.asyncIterator]();
      const ready = await lines.next();
      if (ready.done)
        throw new Error("The Suite broker exited before becoming ready.");
      const { descriptor } = JSON.parse(ready.value);
      expect(await ManagerHost.toolNames(descriptor, 5_000)).toEqual([
        "conversation_send",
      ]);
      if (process.platform === "win32") {
        const socket = resolve(home, "orchestration.sock");
        const endpoint = JSON.parse(await readFile(socket, "utf8"));
        expect(endpoint.schema).toBe("aixand.local/2");
        const observed: string[] = [];
        const replacement = createServer((peer) => {
          let received = "";
          peer.setEncoding("utf8");
          peer.on("data", (part) => {
            received += part;
            if (observed.length === 0 && received.includes("\n")) {
              observed.push(received);
              peer.write(
                `${JSON.stringify({ nonce: "1".repeat(64), proof: "0".repeat(64) })}\n`,
              );
            } else if (observed.length > 0) {
              observed.push(part);
            }
          });
        });
        replacement.listen(0, "127.0.0.1");
        await once(replacement, "listening");
        try {
          const host = replacement.address();
          if (!host || typeof host === "string")
            throw new Error("Expected a loopback port.");
          await writeFile(
            socket,
            JSON.stringify({
              ...endpoint,
              port: host.port,
              schema: "aixand.local/1",
            }),
          );
          await expect(ManagerHost.toolNames(descriptor)).rejects.toMatchObject(
            { code: "host_descriptor" },
          );
          expect(observed).toEqual([]);
          await writeFile(
            socket,
            JSON.stringify({ ...endpoint, port: host.port }),
          );
          await expect(ManagerHost.toolNames(descriptor)).rejects.toMatchObject(
            { code: "host_unavailable", uncertain: false },
          );
        } finally {
          replacement.close();
          await once(replacement, "close");
          await writeFile(socket, JSON.stringify(endpoint));
        }
        expect(observed).toHaveLength(1);
        expect(JSON.parse(observed[0])).toEqual({
          nonce: expect.stringMatching(/^[0-9a-f]{64}$/),
        });
        const owner = await ManagerHost.connect(descriptor, 5_000);
        expect(await owner.listTargets("codex")).toEqual({
          provider: "codex",
          targets: [],
        });
        child.stdin.write("restart\n");
        const restarted = await lines.next();
        if (restarted.done)
          throw new Error("The Suite broker failed to restart.");
        const successor = JSON.parse(await readFile(socket, "utf8"));
        expect(successor.token).not.toBe(endpoint.token);
        expect(await owner.listTargets("codex")).toEqual({
          provider: "codex",
          targets: [],
        });
      }
    } finally {
      output.close();
      child.stdin.end();
      await closed;
      await rm(home, { recursive: true, force: true });
    }
  },
  20_000,
);

it.skipIf(!python)(
  "binds native terminal policy to the exact live Suite tool inventory",
  async () => {
    if (!python)
      throw new Error("Configure the Suite broker fixture interpreter.");
    const home = await mkdtemp(resolve(tmpdir(), "manager-inventory-"));
    const workspace = resolve(home, "workspace");
    await mkdir(workspace);
    const child = spawn(python, ["-B", fixture, home, "--native"], {
      stdio: ["pipe", "pipe", "inherit"],
    });
    const closed = once(child, "close");
    const output = createInterface({ input: child.stdout });
    const marker = resolve(home, "tool-revision");
    const dispatches = resolve(home, "native-dispatches");
    let service: ConversationService | undefined;
    try {
      const ready = await output[Symbol.asyncIterator]().next();
      if (ready.done) throw new Error("The Suite broker failed to start.");
      const { descriptor } = JSON.parse(ready.value);
      const owner = await ManagerHost.connect(descriptor, 5_000);
      const authorize = vi.fn(
        async (_request: GovernedOperation) => "fixture-decision",
      );
      authorize.mockImplementationOnce(async () => {
        await writeFile(marker, "changed-after-authorization");
        return "fixture-decision";
      });
      const verifyDecisionPrincipal = vi.fn(async () => {});
      const policy = {
        enforcementIdentity: "native-inventory-fixture",
        authorize,
        verifyDecisionPrincipal,
      };
      service = await ConversationService.open({
        owner,
        workspace,
        stateDirectory: resolve(home, "state"),
        policy,
        accessPolicy: policy,
        nativeToolInventory: true,
      });
      const start = {
        operationId: "stale",
        provider: "codex",
        profile: "work",
        environmentId: "env",
        cwd: ".",
      };
      const rejected = await service.startNative(start);
      expect(rejected).toMatchObject({
        status: "failed",
        error: { code: "tool_inventory_changed" },
      });
      const foreign = new Error("Not the original principal");
      verifyDecisionPrincipal.mockRejectedValueOnce(foreign);
      await expect(service.startNative(start)).rejects.toBe(foreign);
      expect(await service.startNative(start)).toEqual(rejected);
      expect(verifyDecisionPrincipal).toHaveBeenCalledTimes(2);
      for (const call of [1, 2]) {
        expect(verifyDecisionPrincipal).toHaveBeenNthCalledWith(
          call,
          "fixture-decision",
          expect.objectContaining({
            scope: authorize.mock.calls[0]?.[0].scope,
            route: owner.routeId,
            operation: "conversation.native_start",
          }),
        );
      }
      expect(authorize).toHaveBeenCalledTimes(1);
      await expect(readFile(dispatches)).rejects.toMatchObject({
        code: "ENOENT",
      });

      const current = await service.startNative({
        ...start,
        operationId: "fresh",
      });
      expect(current).toMatchObject({
        status: "completed",
        executionId: "native-execution",
      });
      const digests = authorize.mock.calls.map(
        ([request]) => request.context?.tool_fingerprint,
      );
      expect(digests).toEqual(
        Array(2).fill(expect.stringMatching(/^[a-f0-9]{64}$/u)),
      );
      expect(digests[0]).not.toBe(digests[1]);
      await writeFile(marker, "missing");
      const stop = { operationId: "stop", executionId: "native-execution" };
      await expect(service.stopNative(stop)).rejects.toMatchObject({
        code: "tool_inventory",
      });
      expect(authorize).toHaveBeenCalledTimes(2);
      expect(await readFile(dispatches, "ascii")).toBe(
        "start_terminal_execution\n",
      );

      await writeFile(marker, "restored");
      await expect(service.inspectNative(stop.executionId)).resolves.toEqual({
        lifecycle: "running",
      });
      expect(authorize.mock.calls.at(-1)?.[0]).toMatchObject({
        operation: "conversation.inspect_native",
        context: {
          tool: "inspect_terminal_execution",
          tool_fingerprint: expect.stringMatching(/^[a-f0-9]{64}$/u),
        },
      });
      authorize.mockImplementationOnce(async () => {
        await writeFile(marker, "changed-during-read");
        return "fixture-decision";
      });
      await expect(
        service.nativeOutput(stop.executionId, 17, 4),
      ).rejects.toMatchObject({ code: "tool_inventory_changed" });
      expect(authorize.mock.calls.at(-1)?.[0]).toMatchObject({
        operation: "conversation.read_native_output",
        context: {
          tool: "read_terminal_output",
          from_offset: 17,
          max_bytes: 4,
          tool_fingerprint: expect.stringMatching(/^[a-f0-9]{64}$/u),
        },
      });
      await expect(service.stopNative(stop)).resolves.toMatchObject({
        status: "completed",
      });
      expect(await readFile(dispatches, "ascii")).toBe(
        "start_terminal_execution\nstop_terminal_execution\n",
      );
    } finally {
      service?.close();
      output.close();
      child.stdin.end();
      await closed;
      await rm(home, { recursive: true, force: true });
    }
  },
  30_000,
);
