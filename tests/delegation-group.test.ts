import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import {
  type OperationPolicy,
  SentinelPolicyError,
} from "../packages/core/operations/dist/sentinel.js";
import {
  type DelegationOwner,
  type JsonValue,
  ManagerHostError,
  type OwnerReceipt,
} from "../packages/integrations/manager-suite/dist/index.js";
import { DelegationService } from "../packages/orchestration/delegation/dist/index.js";

it("seals Work delegation before handoff and retains an uncertain native request", async () => {
  const root = await mkdtemp(join(tmpdir(), "work-delegation-"));
  const policyEntered = Promise.withResolvers<void>();
  const releasePolicy = Promise.withResolvers<void>();
  const handoffEntered = Promise.withResolvers<void>();
  const releaseOwner = Promise.withResolvers<void>();
  let receipt: OwnerReceipt | undefined;
  let calls = 0;
  const owner: DelegationOwner = {
    routeId: "work-fixture",
    async delegateConversation({ operationId }) {
      calls++;
      handoffEntered.resolve();
      await releaseOwner.promise;
      receipt = {
        tool: "delegate_conversation_task",
        operation_id: operationId,
        child_operation_id: "task",
        status: "completed",
        result: {
          schema: "orchestration-mcp/delegated-task-2",
          mode: "conversation",
          report_transport: "carrier",
          task_id: "task",
          attempt_id: "attempt",
          execution_id: "conversation",
          turn_id: "turn",
          status: "running",
        },
      };
      throw new ManagerHostError("uncertain", "Reply lost.", true);
    },
    async lookupDelegation(operationId) {
      if (receipt?.operation_id === operationId) return { operation: receipt };
      throw new ManagerHostError("not_found", "Awaiting receipt.");
    },
    async inspectDelegation() {
      throw new Error("Unexpected assignment lookup.");
    },
    async delegationEvents() {
      throw new Error("Unexpected event request.");
    },
  };
  const open = () =>
    DelegationService.open({
      owner,
      stateDirectory: root,
      workspace: root,
      policy: {
        async authorize({ operation, operationKey }) {
          if (operation === "delegation.assign" && operationKey === "expired") {
            policyEntered.resolve();
            await releasePolicy.promise;
          }
          return undefined;
        },
      },
    });
  const service = await open();
  const peer = await open();
  const input = {
    objective: "Report the result.",
    provider: "codex" as const,
    environmentId: "fixture",
    cwd: ".",
  };
  let canDispatch = true;
  try {
    const expired = service.assign(
      { ...input, operationId: "expired" },
      () => canDispatch,
    );
    const expiredResult = expect(expired).rejects.toMatchObject({
      code: "authority_revoked",
    });
    try {
      await Promise.race([policyEntered.promise, expired]);
      canDispatch = false;
      expect(peer.confirmUnsubmittedAssignment("expired")).toBe(true);
    } finally {
      releasePolicy.resolve();
      await expiredResult;
    }
    expect(
      await peer.assign({ ...input, operationId: "expired" }),
    ).toMatchObject({
      status: "failed",
      error: { code: "admission_expired" },
    });
    expect(calls).toBe(0);

    canDispatch = true;
    const handedOff = service.assign(
      { ...input, operationId: "handed-off" },
      () => canDispatch,
    );
    try {
      await Promise.race([handoffEntered.promise, handedOff]);
      canDispatch = false;
      expect(peer.confirmUnsubmittedAssignment("handed-off")).toBe(false);
      expect(await peer.inspectOperation("handed-off")).toMatchObject({
        status: "uncertain",
      });
    } finally {
      releaseOwner.resolve();
      await handedOff;
    }
    expect(await peer.inspectOperation("handed-off")).toMatchObject({
      status: "completed",
      assignmentId: "task",
      turnId: "turn",
    });
    expect(peer.confirmUnsubmittedAssignment("handed-off")).toBe(false);
    expect(calls).toBe(1);
  } finally {
    peer.close();
    service.close();
    await rm(root, { recursive: true, force: true });
  }
});

it(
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
      const alpha = tasks.get("task-alpha");
      if (!alpha || typeof alpha !== "object" || Array.isArray(alpha))
        throw new Error("The original task is missing.");
      const signal = { code: "provider_rate_limited", retry_after_ms: 12000 };
      const withoutReceipt: Record<string, JsonValue> = {
        ...alpha,
        status: "failed",
        execution_outcome: "failed",
        failure_source: "execution",
        result: null,
        turn_failure: signal,
      };
      delete withoutReceipt.carrier_receipt;
      tasks.set("task-alpha", { ...alpha, turn_failure: signal });
      expect(await service.inspect("task-alpha")).not.toHaveProperty(
        "turnFailure",
      );
      tasks.set("task-alpha", {
        ...withoutReceipt,
        failure_source: "report_channel",
      });
      expect(await service.inspect("task-alpha")).not.toHaveProperty(
        "turnFailure",
      );
      tasks.set("task-alpha", { ...withoutReceipt, turn_id: "other-turn" });
      await expect(service.inspect("task-alpha")).rejects.toMatchObject({
        code: "receipt_mismatch",
      });
      tasks.set("task-alpha", withoutReceipt);
      expect(await service.inspect("task-alpha")).toMatchObject({
        turnFailure: { code: signal.code, retryAfterMs: 12000 },
      });
      tasks.set("task-alpha", alpha);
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
  process.platform === "win32" ? 30_000 : 5_000,
);

it("confirms a started group member after a failed first turn and retries its exact rolling reservation", async () => {
  const root = await mkdtemp(join(tmpdir(), "delegation-start-rate-"));
  const ownerKeys: string[] = [];
  let ownerEvidenceAvailable = false;
  let sentinelAvailable = false;
  let windowOpen = false;
  type ConfirmStart = NonNullable<OperationPolicy["confirmDelegationStart"]>;
  const confirmed: Parameters<ConfirmStart>[0][] = [];
  const settled: string[] = [];
  const failedTask = {
    schema: "orchestration-mcp/delegated-task-2",
    mode: "conversation",
    report_transport: "carrier",
    task_id: "failed-task",
    attempt_id: "failed-attempt",
    execution_id: "started-conversation",
    turn_id: null,
    status: "failed",
    result: null,
  };
  const firstReceipt = (operationId: string): OwnerReceipt => ({
    tool: "delegate_conversation_task",
    operation_id: operationId,
    child_operation_id: failedTask.task_id,
    status: "failed",
    error: { code: "turn_failed", message: "The first turn failed." },
  });
  const owner: DelegationOwner = {
    routeId: "fixture",
    async delegateConversation({ operationId, objective }) {
      ownerKeys.push(operationId);
      if (objective === "first") return firstReceipt(operationId);
      return {
        tool: "delegate_conversation_task",
        operation_id: operationId,
        child_operation_id: "second-task",
        status: "completed",
        result: {
          ...failedTask,
          task_id: "second-task",
          attempt_id: "second-attempt",
          execution_id: "second-conversation",
          turn_id: "second-turn",
          status: "running",
        },
      };
    },
    async lookupDelegation(operationId) {
      const sdk_evidence: JsonValue = ownerEvidenceAvailable
        ? { source: "recorded-task", task: failedTask }
        : { available: false, code: "unavailable" };
      return { operation: firstReceipt(operationId), sdk_evidence };
    },
    async inspectDelegation() {
      return failedTask;
    },
    async delegationEvents() {
      throw new Error("Unexpected event request.");
    },
  };
  const policy: OperationPolicy = {
    enforcementIdentity: "fixture-capacity",
    async verifyDecisionPrincipal(decisionId, owner) {
      expect(decisionId).toBe("group-decision");
      expect(owner).toMatchObject({
        operation: "delegation.assign_group",
        route: "fixture",
      });
    },
    async authorize() {
      return "member-decision";
    },
    async authorizeDelegationGroup() {
      return { decisionId: "group-decision", capacityRequired: true };
    },
    async reserveDelegationCapacity({ key }) {
      if (ownerKeys.length > 0 && key !== ownerKeys[0] && !windowOpen) {
        return {
          state: "start_waiting",
          reason: "budget_delegation_start_rate_exhausted",
          group_id: "group",
          start_rate_budgets: [
            { window_seconds: 60, max_starts: 1, started: 1, reserved: 0 },
          ],
        };
      }
      return {
        state: "reserved",
        group_id: "group",
        start_rate_required: true,
      };
    },
    async confirmDelegationStart(input) {
      if (!sentinelAvailable)
        throw new SentinelPolicyError(
          "policy_unavailable",
          "Reply unavailable.",
        );
      confirmed.push(input);
      return {
        state: "started",
        group_id: "group",
        started_at: "2026-01-01T00:00:00Z",
      };
    },
    async settleDelegationCapacity({ key }) {
      if (!sentinelAvailable)
        throw new SentinelPolicyError(
          "policy_unavailable",
          "Settlement unavailable.",
        );
      settled.push(key);
      return { state: "settled", group_id: "group" };
    },
  };
  const options = { owner, policy, stateDirectory: root, workspace: root };
  const group = {
    operationId: "rate-group",
    concurrency: 1,
    assignments: ["first", "second"].map((objective) => ({
      objective,
      cwd: ".",
      provider: "codex" as const,
      environmentId: "fixture-env",
    })),
  };
  let service = await DelegationService.open(options);
  try {
    const first = await service.assignGroup(group);
    expect(first.members.map(({ status }) => status)).toEqual([
      "uncertain",
      "queued",
    ]);
    expect(ownerKeys).toHaveLength(1);
    expect(settled).toEqual([]);

    service.close();
    service = await DelegationService.open(options);
    ownerEvidenceAvailable = true;
    const unavailable = await service.assignGroup(group);
    expect(unavailable.members.map(({ status }) => status)).toEqual([
      "failed",
      "queued",
    ]);
    expect(unavailable.members[0]).toMatchObject({
      childConversationId: "started-conversation",
      turnId: null,
    });
    expect(ownerKeys).toHaveLength(1);
    expect(confirmed).toEqual([]);
    expect(settled).toEqual([]);

    service.close();
    service = await DelegationService.open(options);
    sentinelAvailable = true;
    const waiting = await service.assignGroup(group);
    expect(waiting.members.map(({ status }) => status)).toEqual([
      "failed",
      "queued",
    ]);
    expect(confirmed).toEqual([
      {
        scope: expect.any(String),
        route: "fixture",
        group_decision: "group-decision",
        key: ownerKeys[0],
        assignment: "failed-task",
        attempt: "failed-attempt",
        execution: "started-conversation",
      },
    ]);
    expect(settled).toEqual([ownerKeys[0]]);

    windowOpen = true;
    const reopened = await service.assignGroup(group);
    expect(reopened.members.map(({ status }) => status)).toEqual([
      "failed",
      "completed",
    ]);
    expect(reopened.members[1]?.operationId).toBe(
      first.members[1]?.operationId,
    );
    expect(ownerKeys).toHaveLength(2);
    expect(confirmed.map(({ key }) => key)).toEqual(ownerKeys);
  } finally {
    service.close();
    await rm(root, { force: true, recursive: true });
  }
});
