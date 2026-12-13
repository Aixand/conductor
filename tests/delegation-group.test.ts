import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import {
  type DelegationOwner,
  type JsonValue,
  ManagerHostError,
  type OwnerReceipt,
} from "../packages/integrations/manager-suite/dist/index.js";
import { DelegationService } from "../packages/orchestration/delegation/dist/index.js";

it.skipIf(process.platform === "win32")(
  "retains group order, outstanding slots, and partial reports across concurrent retries",
  async () => {
    const root = await mkdtemp(join(tmpdir(), "delegation-group-"));
    const receipts = new Map<string, OwnerReceipt>();
    const tasks = new Map<string, JsonValue>();
    const calls: string[] = [];
    let active = 0;
    let peak = 0;
    let recoverLost = false;
    let stallRead = true;
    let releaseFirst = () => {};
    const firstWave = new Promise<void>((release) => {
      releaseFirst = release;
    });
    const owner: DelegationOwner = {
      routeId: "fixture",
      async delegateConversation({ operationId, objective, concurrent }) {
        calls.push(objective);
        active++;
        peak = Math.max(active, peak);
        try {
          expect(concurrent).toBe(true);
          if (objective === "alpha" || objective === "lost") await firstWave;
          const base = {
            tool: "delegate_conversation_task",
            operation_id: operationId,
            child_operation_id: `task-${objective}`,
          };
          if (objective === "denied") {
            return {
              ...base,
              status: "failed",
              error: {
                code: "carrier_unavailable",
                message: "Channel unavailable.",
              },
            };
          }
          const taskId = base.child_operation_id;
          const attemptId = `attempt-${objective}`;
          const task = {
            schema: "orchestration-mcp/delegated-task-2",
            mode: "conversation",
            report_transport: "carrier",
            task_id: taskId,
            attempt_id: attemptId,
            execution_id: `conversation-${objective}`,
            turn_id: `turn-${objective}`,
            status: "completed",
            carrier_receipt: {
              message_id: calls.indexOf(objective) + 1,
              acknowledged: true,
            },
            result: {
              schema: "orchestration-mcp/task-result-1",
              task_id: taskId,
              attempt_id: attemptId,
              outcome: "completed",
              report: `Report from ${objective}`,
            },
          };
          const receipt: OwnerReceipt = {
            ...base,
            status: "completed",
            result: task,
          };
          receipts.set(operationId, receipt);
          tasks.set(taskId, task);
          if (objective === "lost")
            throw new ManagerHostError("uncertain", "Reply lost.", true);
          return receipt;
        } finally {
          active--;
        }
      },
      async lookupDelegation(operationId) {
        const operation = receipts.get(operationId);
        if (
          !operation ||
          (operation.child_operation_id === "task-lost" && !recoverLost)
        ) {
          throw new ManagerHostError("not_found", "No confirmed receipt.");
        }
        return { operation };
      },
      async inspectDelegation(assignmentId) {
        if (assignmentId === "task-later" && stallRead)
          return new Promise(() => {});
        const task = tasks.get(assignmentId);
        if (!task)
          throw new ManagerHostError("not_found", "Assignment unavailable.");
        return task;
      },
      async delegationEvents() {
        throw new Error("Unexpected event request.");
      },
    };
    const options = { owner, stateDirectory: root, workspace: root };
    const service = await DelegationService.open(options);
    const contender = await DelegationService.open(options);
    const group = {
      operationId: "group",
      concurrency: 2,
      assignments: ["alpha", "lost", "denied", "later"].map((objective) => ({
        objective,
        cwd: ".",
        provider: "codex" as const,
        environmentId: "fixture-env",
      })),
    };
    let starting: ReturnType<typeof service.assignGroup> | undefined;
    try {
      starting = service.assignGroup(group);
      await expect.poll(() => active).toBe(2);
      let competing: Awaited<typeof starting>;
      try {
        competing = await contender.assignGroup(group);
        expect(competing.members.map(({ status }) => status)).toEqual([
          "uncertain",
          "uncertain",
          "queued",
          "queued",
        ]);
        const queued = competing.members[2];
        const third = group.assignments[2];
        if (!queued || !third)
          throw new Error("The expected queued member was unavailable.");
        expect(
          await contender.assign({ ...third, operationId: queued.operationId }),
        ).toMatchObject({ status: "queued", assignmentId: null });
      } finally {
        releaseFirst();
      }
      const started = await starting;
      expect(started.members.map(({ status }) => status)).toEqual([
        "completed",
        "uncertain",
        "failed",
        "completed",
      ]);
      expect(started.members.map(({ operationId }) => operationId)).toEqual(
        competing.members.map(({ operationId }) => operationId),
      );
      expect(started.admissionStatus).toBe("pending");
      expect(peak).toBe(2);
      expect(calls.slice(0, 2).sort()).toEqual(["alpha", "lost"]);
      expect(calls.slice(2)).toEqual(["denied", "later"]);
      const dispatched = calls.slice();
      const before = performance.now();
      const waiting = await service.waitGroup({
        groupId: "group",
        timeoutMs: 75,
      });
      expect(performance.now() - before).toBeLessThan(1000);
      expect(waiting).toMatchObject({
        timedOut: true,
        members: [
          { assignment: { reportAccepted: true } },
          { admission: { status: "uncertain" }, assignment: null },
          { admission: { status: "failed" }, assignment: null },
          { admission: { status: "completed" }, assignment: null },
        ],
      });
      expect(
        await service.waitAssignment({
          assignmentId: "task-alpha",
          timeoutMs: 1000,
        }),
      ).toMatchObject({
        timedOut: false,
        result: { report: "Report from alpha" },
      });
      await expect(
        service.assignGroup({ ...group, concurrency: 1 }),
      ).rejects.toMatchObject({ code: "conflict" });
      const otherScope = await DelegationService.open({
        ...options,
        authority: "other",
      });
      try {
        await expect(
          otherScope.collectGroup({ groupId: "group" }),
        ).rejects.toMatchObject({ code: "not_found" });
      } finally {
        otherScope.close();
      }

      stallRead = false;
      recoverLost = true;
      const reopened = await DelegationService.open(options);
      try {
        const recovered = await reopened.assignGroup(group);
        expect(recovered.admissionStatus).toBe("completed");
        expect(recovered.members.map(({ operationId }) => operationId)).toEqual(
          started.members.map(({ operationId }) => operationId),
        );
        expect(
          await reopened.waitGroup({ groupId: "group", timeoutMs: 1000 }),
        ).toMatchObject({ timedOut: false });
        const first = await reopened.collectGroup({
          groupId: "group",
          limit: 2,
        });
        expect(first.nextOffset).toBe(2);
        const last = await reopened.collectGroup({
          groupId: "group",
          offset: 2,
        });
        expect(last.nextOffset).toBeNull();
        expect(
          [...first.members, ...last.members].map(
            ({ result }) => result?.report ?? null,
          ),
        ).toEqual([
          "Report from alpha",
          "Report from lost",
          null,
          "Report from later",
        ]);
      } finally {
        reopened.close();
      }
      expect(calls).toEqual(dispatched);
    } finally {
      releaseFirst();
      await starting?.catch(() => {});
      service.close();
      contender.close();
      await rm(root, { recursive: true, force: true });
    }
  },
);
