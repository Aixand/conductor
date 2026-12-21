import { execFile, spawn } from "node:child_process";
import { mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, it, vi } from "vitest";
import { SentinelPolicy } from "../packages/core/operations/dist/sentinel.js";
import {
  type DelegationOwner,
  ManagerHost,
  ManagerHostError,
  type OwnerReceipt,
} from "../packages/integrations/manager-suite/dist/index.js";
import { DelegationService } from "../packages/orchestration/delegation/dist/index.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const execute = promisify(execFile);
const project = "fixture-project";
const windows = process.platform === "win32";
const timeout = windows ? 20_000 : 8_000;
type Admission = Awaited<
  ReturnType<DelegationService["assignGroup"]>
>["members"][number];
type Assigned = ReturnType<typeof assigned>;

function assigned(member: Admission) {
  const { assignmentId, attemptId, childConversationId, turnId } = member;
  if (!assignmentId || !attemptId || !childConversationId || !turnId)
    throw new Error("The owner did not confirm the exact delegation attempt.");
  return {
    assignmentId,
    attemptId,
    conversationId: childConversationId,
    turnId,
  };
}

function deterministicOwner(workspace: string) {
  const operations = new Map<string, OwnerReceipt>();
  const tasks = new Map<
    string,
    {
      schema: "orchestration-mcp/delegated-task-2";
      mode: "conversation";
      report_transport: "carrier";
      task_id: string;
      attempt_id: string;
      execution_id: string;
      turn_id: string;
      assigned_operation_id: string;
      status: "running" | "cancelled";
      control_revision: string;
      execution_outcome?: "cancelled";
      result: null;
    }
  >();
  const owner: DelegationOwner = {
    routeId: "delegation-start-rate-fixture",
    async delegateConversation({ operationId, replacement }) {
      const retained = operations.get(operationId);
      if (retained) return retained;
      if (replacement)
        expect(tasks.get(replacement.assignmentId)).toMatchObject({
          attempt_id: replacement.attemptId,
          execution_id: replacement.conversationId,
          turn_id: replacement.turnId,
          control_revision: replacement.expectedControlRevision,
          status: "cancelled",
        });
      const id = operations.size + 1;
      const task = {
        schema: "orchestration-mcp/delegated-task-2",
        mode: "conversation",
        report_transport: "carrier",
        task_id: `task-${id}`,
        attempt_id: `attempt-${id}`,
        execution_id: `conversation-${id}`,
        turn_id: `turn-${id}`,
        assigned_operation_id: `send-${id}`,
        status: "running",
        control_revision: `sha256:${"a".repeat(64)}`,
        result: null,
      } as const;
      tasks.set(task.task_id, task);
      const receipt: OwnerReceipt = {
        operation_id: operationId,
        tool: "delegate_conversation_task",
        child_operation_id: task.task_id,
        status: "completed",
        result: task,
      };
      operations.set(operationId, receipt);
      return receipt;
    },
    async lookupDelegation(operationId) {
      const operation = operations.get(operationId);
      if (!operation)
        throw new ManagerHostError("not_found", "No retained operation.");
      return { operation };
    },
    async inspectDelegation(id) {
      const task = tasks.get(id);
      if (!task)
        throw new ManagerHostError("not_found", "No retained assignment.");
      return task;
    },
    async result(conversationId, turnId) {
      const task = [...tasks.values()].find(
        (task) =>
          task.execution_id === conversationId && task.turn_id === turnId,
      );
      return {
        schema: "conversation-manager/turn-result-1",
        turn_id: turnId,
        operation_id: task?.assigned_operation_id ?? "unknown",
        status: task?.status ?? "unknown",
      };
    },
    async delegationEvents() {
      throw new Error("Unexpected event read.");
    },
  };
  return {
    owner,
    workspace,
    async settle(attempt: Assigned) {
      const task = tasks.get(attempt.assignmentId);
      if (!task || task.attempt_id !== attempt.attemptId)
        throw new Error("No exact attempt to settle.");
      tasks.set(attempt.assignmentId, {
        ...task,
        status: "cancelled",
        execution_outcome: "cancelled",
        control_revision: `sha256:${"b".repeat(64)}`,
      });
    },
  };
}

async function suiteOwner(
  interpreter: string,
  suite: string,
  cleanups: (() => void | Promise<void>)[],
) {
  const fixture = fileURLToPath(
    new URL("./fixtures/manager-host.py", import.meta.url),
  );
  const child = spawn(interpreter, ["-B", fixture, suite, "--delegation"], {
    stdio: ["pipe", "pipe", "inherit"],
  });
  const lines = createInterface({ input: child.stdout });
  const exited = new Promise<number | null>((resolve) =>
    child.once("close", resolve),
  );
  cleanups.unshift(async () => {
    lines.close();
    child.stdin.end();
    expect(await exited).toBe(0);
  });
  const first = await Promise.race([
    lines[Symbol.asyncIterator]().next(),
    new Promise<never>((_, reject) => child.once("error", reject)),
  ]);
  if (first.done)
    throw new Error("The Suite delegation host exited during startup.");
  const { descriptor, workspace } = JSON.parse(first.value) as {
    descriptor: string;
    workspace: string;
  };
  const owner = await ManagerHost.connect(descriptor, 5_000);
  return {
    owner,
    workspace,
    async settle(attempt: Assigned) {
      const task = (await owner.inspectDelegation(attempt.assignmentId)) as {
        control_revision?: string;
      };
      expect(
        await owner.cancelDelegation({
          ...attempt,
          operationId: `settle-${attempt.attemptId}`,
          expectedControlRevision: task.control_revision,
        }),
      ).toMatchObject({ status: "completed" });
      await vi.waitFor(
        async () => {
          expect(
            await owner.inspectDelegation(attempt.assignmentId),
          ).toMatchObject({
            status: "cancelled",
            execution_outcome: "cancelled",
          });
        },
        { timeout },
      );
    },
  };
}

it.for(["deterministic owner", "Suite owner"] as const)(
  "enforces a rolling start limit for each delegation group with the %s",
  { timeout: windows ? 115_000 : 55_000 },
  async (kind, context) => {
    const python = sentinelPython;
    const interpreter = process.env.CONDUCTOR_FIXTURE_PYTHON;
    const suite = process.env.CONDUCTOR_SUITE_ROOT;
    if (!python || (kind === "Suite owner" && (!interpreter || !suite)))
      return context.skip();
    const root = await mkdtemp(join(await realpath(tmpdir()), "ds-"));
    const cleanups: (() => void | Promise<void>)[] = [];
    let service: DelegationService | undefined;
    try {
      const now = Date.now();
      const marker = join(root, "advance-clock");
      const sentinel = await startSentinel(root, undefined, {
        clock: {
          before: new Date(now).toISOString(),
          after: new Date(now + 121_000).toISOString(),
          marker,
        },
      });
      cleanups.unshift(sentinel.close);
      await execute(python, [
        "-c",
        `
from pathlib import Path
import sys
from sentinel import Sentinel

sentinel = Sentinel(Path(sys.argv[1]) / "sentinel.sqlite3")
project = "fixture-project"
sentinel.set_delegation_capacity(project, project_active=4, group_active=2, members=2, attempts=6, reason="Keep concurrency separate from rolling starts.")
for action in ("assign_group", "assign", "reassign"):
    document = {
        "schema_version": 1, "id": "verify-start-rate-" + action,
        "scope": {"type": "project", "id": project}, "operation": "delegation." + action,
        "rules": [{"id": "allow-scoped-delegation", "effect": "ALLOW",
                   "reason": "Authorize the disposable fixture.",
                   "when": {"field": "resource_id", "op": "exists"}}],
    }
    draft = sentinel.save_draft(document)
    sentinel.publish(document["id"], expected_generation=draft["draft_generation"])
`,
        root,
      ]);
      const setStarts = (max: number) =>
        execute(python, [
          "-m",
          "sentinel.cli",
          "--db",
          join(root, "sentinel.sqlite3"),
          "budget",
          "delegation-starts",
          "set",
          project,
          "--window-seconds",
          "120",
          "--max-starts",
          String(max),
          "--reason",
          "Review fixture group starts.",
        ]);
      await setStarts(1);
      const harness =
        kind === "Suite owner" && interpreter && suite
          ? await suiteOwner(interpreter, suite, cleanups)
          : deterministicOwner(root);
      const native = harness.owner;
      const dispatches: string[] = [];
      let hidden: string | undefined;
      let loseFirstReply = true;
      const owner: DelegationOwner = {
        routeId: native.routeId,
        async delegateConversation(input) {
          dispatches.push(input.operationId);
          const receipt = await native.delegateConversation(input);
          if (loseFirstReply) {
            loseFirstReply = false;
            expect(receipt.status).toBe("completed");
            hidden = input.operationId;
            throw new ManagerHostError(
              "host_unavailable",
              "Assignment reply was lost.",
              true,
            );
          }
          return receipt;
        },
        async lookupDelegation(operationId, signal) {
          if (operationId === hidden)
            throw new ManagerHostError(
              "host_unavailable",
              "Assignment lookup is unavailable.",
            );
          return native.lookupDelegation(operationId, signal);
        },
        inspectDelegation: native.inspectDelegation.bind(native),
        result: native.result?.bind(native),
        delegationEvents: native.delegationEvents.bind(native),
      };
      const policy = new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      });
      const options = {
        owner,
        stateDirectory: root,
        workspace: harness.workspace,
        policy,
      };
      service = await DelegationService.open(options);
      const capacity = async () => {
        const response = await fetch(`${sentinel.url}/v1/delegation-capacity`, {
          headers: { authorization: `Bearer ${sentinel.operator}` },
        });
        expect(response.status).toBe(200);
        return (await response.json()) as { active: number };
      };
      const member = {
        provider: "codex",
        environmentId: "fixture-env",
        cwd: ".",
        objective: "hold",
      } as const;
      const group = {
        operationId: "limited-delegation-group",
        concurrency: 2,
        assignments: [member, member],
      };
      const independent = {
        operationId: "independent-delegation-group",
        concurrency: 1,
        assignments: [member],
      };
      const initial = await service.assignGroup(group);
      expect(initial.members.map(({ status }) => status).sort()).toEqual([
        "queued",
        "uncertain",
      ]);
      expect(dispatches).toHaveLength(1);
      const uncertain = initial.members.find(
        ({ status }) => status === "uncertain",
      );
      const queued = initial.members.find(({ status }) => status === "queued");
      if (!uncertain || !queued)
        throw new Error("Expected one unsettled and one queued member.");
      expect(await capacity()).toMatchObject({ active: 1 });

      service.close();
      service = await DelegationService.open(options);
      expect(
        (await service.assignGroup(group)).members
          .map(({ status }) => status)
          .sort(),
      ).toEqual(["queued", "uncertain"]);
      expect(dispatches).toHaveLength(1);
      const other = (await service.assignGroup(independent)).members[0];
      expect(other.status).toBe("completed");
      expect(dispatches).toHaveLength(2);
      expect(await capacity()).toMatchObject({ active: 2 });

      hidden = undefined;
      const recovered = (await service.assignGroup(group)).members;
      const first = recovered.find(
        ({ operationId }) => operationId === uncertain.operationId,
      );
      if (!first) throw new Error("The original operation disappeared.");
      expect(first.status).toBe("completed");
      expect(
        recovered.find(({ operationId }) => operationId === queued.operationId)
          ?.status,
      ).toBe("queued");
      const replay = (await service.assignGroup(group)).members;
      expect(
        replay.find(({ operationId }) => operationId === first.operationId),
      ).toEqual(first);
      expect(
        replay.find(({ operationId }) => operationId === queued.operationId),
      ).toMatchObject({ status: "queued", assignmentId: null });
      expect(dispatches).toHaveLength(2);
      await harness.settle(assigned(first));
      const afterSettlement = await service.assignGroup(group);
      expect(
        afterSettlement.members.find(
          ({ operationId }) => operationId === queued.operationId,
        )?.status,
      ).toBe("queued");
      expect(await capacity()).toMatchObject({ active: 1 });

      const target = assigned(first);
      const replace = {
        ...member,
        operationId: "replace-after-window",
        assignmentId: target.assignmentId,
        attemptId: target.attemptId,
      };
      const original = await native.inspectDelegation(target.assignmentId);
      if (
        !original ||
        typeof original !== "object" ||
        Array.isArray(original) ||
        !owner.result
      )
        throw new Error("Missing predecessor evidence.");
      const terminal = await owner.result(
        String(original.execution_id),
        String(original.turn_id),
      );
      if (!terminal || typeof terminal !== "object" || Array.isArray(terminal))
        throw new Error("Missing turn result.");
      const read = vi.spyOn(owner, "result");
      const inspect = vi.spyOn(owner, "inspectDelegation");
      try {
        for (const [field, value] of [
          ["operation_id", "different-send"],
          ["status", "failed"],
        ] as const) {
          read.mockResolvedValueOnce({ ...terminal, [field]: value });
          await expect(service.reassign(replace)).rejects.toMatchObject({
            code: "receipt_mismatch",
          });
        }
        for (const [field, value] of [
          ["spend_reservation_id", "other"],
          ["control_revision", `sha256:${"f".repeat(64)}`],
        ] as const) {
          read.mockImplementationOnce(async () => {
            inspect.mockResolvedValueOnce({ ...original, [field]: value });
            return terminal;
          });
          await expect(service.reassign(replace)).rejects.toMatchObject({
            code: "state_changed",
          });
        }
        expect(dispatches).toHaveLength(2);
      } finally {
        read.mockRestore();
        inspect.mockRestore();
      }
      await expect(service.reassign(replace)).rejects.toMatchObject({
        code: "delegation_start_rate_waiting",
      });
      expect(dispatches).toHaveLength(2);

      await setStarts(2);
      const filled = (await service.assignGroup(group)).members;
      const second = filled.find(
        ({ operationId }) => operationId === queued.operationId,
      );
      if (!second) throw new Error("The second group member disappeared.");
      expect(second.status).toBe("completed");
      expect(dispatches).toHaveLength(3);
      expect((await service.assignGroup(group)).members).toEqual(filled);
      await harness.settle(assigned(second));
      await expect(service.reassign(replace)).rejects.toMatchObject({
        code: "delegation_start_rate_waiting",
      });
      expect(dispatches).toHaveLength(3);

      await writeFile(marker, "");
      const replaced = await service.reassign(replace);
      expect(replaced).toMatchObject({
        status: "completed",
        previousAssignmentId: target.assignmentId,
        previousAttemptId: target.attemptId,
      });
      expect(replaced.assignmentId).not.toBe(target.assignmentId);
      expect(await service.reassign(replace)).toEqual(replaced);
      expect(dispatches).toHaveLength(4);
      expect(new Set(dispatches).size).toBe(4);

      await harness.settle(assigned(replaced));
      await harness.settle(assigned(other));
    } finally {
      service?.close();
      try {
        for (const cleanup of cleanups) await cleanup();
      } finally {
        await rm(root, { recursive: true, force: true });
      }
    }
  },
);
