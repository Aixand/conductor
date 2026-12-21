import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { expect, it, vi } from "vitest";
import {
  SentinelPolicy,
  SentinelPolicyError,
} from "../packages/core/operations/dist/sentinel.js";
import {
  type ConversationOwner,
  ManagerHostError,
  type OwnerReceipt,
  type SharedProcessControl,
  type SharedProcessRestartContinuation,
} from "../packages/integrations/manager-suite/dist/index.js";
import {
  commands,
  executeCommand,
} from "../packages/orchestration/conversation/dist/commands.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const execute = promisify(execFile);
const project = "fixture-project";
const actions = ["reload", "stop", "restart"] as const;
type Approval = { conversationId: string; approvalId: string };
type Action = (typeof actions)[number];

function roster(
  generation: number,
  conversations: string[],
  epoch = "fixture-epoch",
) {
  const names = [...conversations].sort();
  const workers = names.map((name) => ({
    connection_id: `worker-${name}`,
    native_thread_ids: [`thread-${name}`],
  }));
  const members = names.map((name) => ({
    conversation_id: name,
    native_thread_id: `thread-${name}`,
  }));
  const digest = (operation: "stop" | "restart") =>
    createHash("sha256")
      .update(
        JSON.stringify([
          `codex-shared-${operation}-v1`,
          epoch,
          generation,
          workers.map((worker) => [
            worker.connection_id,
            worker.native_thread_ids,
          ]),
          members.map((member) => [
            member.conversation_id,
            member.native_thread_id,
          ]),
        ]),
      )
      .digest("hex");
  return {
    schema: "suite/shared-conversation-process-1",
    ready: true,
    proof: { epoch, generation, workers },
    conversations: members,
    stop_impact_digest: digest("stop"),
    restart_impact_digest: digest("restart"),
  };
}

it.skipIf(!sentinelPython).each(actions)(
  "authorizes every affected conversation and recovers the exact shared %s with Sentinel",
  async (action) => {
    if (!sentinelPython) throw new Error("Configure the Sentinel fixture.");
    const python = sentinelPython;
    const root = await realpath(
      await mkdtemp(join(tmpdir(), "conductor-shared-process-")),
    );
    const workspace = join(root, "workspace");
    const otherWorkspace = join(root, "other-workspace");
    const stateDirectory = join(root, "state");
    await Promise.all([mkdir(workspace), mkdir(otherWorkspace)]);
    const sentinel = await startSentinel(root);
    const services = new Set<ConversationService>();
    try {
      const runSentinel = async (...args: string[]) => {
        const { stdout } = await execute(python, [
          "-m",
          "sentinel.cli",
          "--db",
          join(root, "sentinel.sqlite3"),
          ...args,
        ]);
        return JSON.parse(stdout);
      };
      const otherActions = actions.slice(0, actions.indexOf(action));
      for (const reviewedAction of [...otherActions, action]) {
        const policyId = `review-shared-${reviewedAction}`;
        const policyPath = join(root, `${policyId}.json`);
        await writeFile(
          policyPath,
          JSON.stringify({
            schema_version: 1,
            id: policyId,
            scope: { type: "project", id: project },
            operation: `conversation.shared_process_${reviewedAction}`,
            rules: [
              {
                id: "review-each-affected-conversation",
                effect: "REQUIRE_APPROVAL",
                independent_reviewer: true,
                reason: `Review the impact of this shared process ${reviewedAction}.`,
                when: { field: "resource_id", op: "exists" },
              },
            ],
          }),
        );
        const draft = await runSentinel("policy", "draft", policyPath);
        await runSentinel(
          "policy",
          "publish",
          policyId,
          "--expected-generation",
          String(draft.draft_generation),
        );
      }

      const post = (path: string, token: string, body: unknown) =>
        fetch(`${sentinel.url}/v1/${path}`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${token}`,
            "content-type": "application/json",
          },
          body: JSON.stringify(body),
        });
      let impact = roster(1, ["first", "foreign"]);
      let lookupOffline = false;
      let pendingRestart:
        | {
            request: SharedProcessRestartContinuation;
            receipt: OwnerReceipt;
            replacement: ReturnType<typeof roster>;
          }
        | undefined;
      const effects = new Map<string, OwnerReceipt>();
      const check = (operation: Action, request: SharedProcessControl) =>
        post(
          `conversation-shared-process/${operation}/check`,
          sentinel.operator,
          { operation_id: request.operation_id, ...request.policy_grant },
        );
      const dispatch = (operation: Action) =>
        vi.fn(async (request: SharedProcessControl) => {
          expect(request.expected_roster).toEqual(impact.proof);
          expect(request.expected_conversations).toEqual(impact.conversations);
          expect(
            request.policy_grant.decisions.map(
              (decision) => decision.conversation_id,
            ),
          ).toEqual(
            impact.conversations.map((member) => member.conversation_id),
          );
          if (operation !== "reload")
            expect(request.policy_grant.impact_digest).toBe(
              impact[`${operation}_impact_digest`],
            );
          const response = await check(operation, request);
          expect(response.status, await response.clone().text()).toBe(200);
          const result = await response.json();
          expect(result).toMatchObject({
            impact_digest: request.policy_grant.impact_digest,
          });
          if (operation !== action)
            throw new ManagerHostError(
              "host_unavailable",
              "Fixture withheld the comparison action after checking its grants.",
              true,
            );
          const replacement =
            operation === "restart"
              ? roster(
                  0,
                  impact.conversations.map((member) => member.conversation_id),
                  "fixture-replacement-epoch",
                )
              : undefined;
          const receipt = {
            operation_id: request.operation_id,
            child_operation_id: `retained-native-${operation}`,
            target_id: request.conversation_id,
            tool: `${operation}_shared_conversation_process`,
            status: "completed",
            result: replacement
              ? {
                  ...result,
                  previous_epoch: impact.proof.epoch,
                  replacement_epoch: replacement.proof.epoch,
                  restored_conversation_ids: replacement.conversations.map(
                    (member) => member.conversation_id,
                  ),
                }
              : result,
          } satisfies OwnerReceipt;
          if (replacement) {
            pendingRestart = {
              request: {
                conversation_id: request.conversation_id,
                operation_id: request.operation_id,
                expected_impact_digest: request.policy_grant.impact_digest,
              },
              receipt,
              replacement,
            };
            const { result: _, ...identity } = receipt;
            effects.set(request.operation_id, {
              ...identity,
              status: "uncertain",
            });
          } else {
            effects.set(request.operation_id, receipt);
          }
          throw new ManagerHostError(
            "host_unavailable",
            "Fixture lost the reply.",
            true,
          );
        });
      const reloadSharedProcess = dispatch("reload");
      const stopSharedProcess = dispatch("stop");
      const restartSharedProcess = dispatch("restart");
      const continueSharedProcessRestart = vi.fn(
        async (request: SharedProcessRestartContinuation) => {
          if (!pendingRestart)
            throw new Error("No retained restart to continue.");
          expect(request).toEqual(pendingRestart.request);
          const { receipt, replacement } = pendingRestart;
          pendingRestart = undefined;
          impact = replacement;
          effects.set(request.operation_id, receipt);
          return receipt;
        },
      );
      const dispatches = {
        reload: reloadSharedProcess,
        stop: stopSharedProcess,
        restart: restartSharedProcess,
      };
      const selectedDispatch = dispatches[action];
      const selectedEffects = () =>
        [...effects.values()].filter(
          (receipt) => receipt.tool === `${action}_shared_conversation_process`,
        );
      const unexpected = () => {
        throw new Error(
          "The shared process test called an unexpected owner method.",
        );
      };
      const owner: ConversationOwner = {
        routeId: "fixture-shared-owner",
        async start(input) {
          return {
            operation_id: input.operationId,
            child_operation_id: input.operationId,
            tool: "start_conversation",
            status: "completed",
            result: { conversation_id: input.title ?? "unexpected" },
          };
        },
        async lookup(operationId) {
          if (lookupOffline)
            throw new ManagerHostError(
              "host_unavailable",
              "Fixture owner is temporarily unavailable.",
              true,
            );
          const operation = effects.get(operationId);
          if (!operation)
            throw new ManagerHostError(
              "not_found",
              "Unknown fixture operation.",
            );
          return { operation };
        },
        inspectNamedMcpReconnect: async (_, server_name) => ({
          server_name,
          impact_digest: "a".repeat(64),
          affected_conversation_ids: ["first", "second"],
        }),
        inspectSharedProcess: async () =>
          pendingRestart
            ? { schema: "suite/shared-conversation-process-1", ready: false }
            : impact,
        reloadSharedProcess,
        stopSharedProcess,
        restartSharedProcess,
        continueSharedProcessRestart,
        listTargets: unexpected,
        send: unexpected,
        capabilities: unexpected,
        delivery: unexpected,
        control: unexpected,
        startNative: unexpected,
        inspectNative: unexpected,
        nativeOutput: unexpected,
        stopNative: unexpected,
        inspect: unexpected,
        events: unexpected,
        result: unexpected,
      };
      const openService = async (cwd: string, policy?: SentinelPolicy) => {
        const service = await ConversationService.open({
          owner,
          workspace: cwd,
          stateDirectory,
          policy,
        });
        services.add(service);
        return service;
      };
      const bind = async (cwd: string, ...names: string[]) => {
        const service = await openService(cwd);
        for (const conversationId of names)
          expect(
            await service.start({
              operationId: `start-${conversationId}`,
              provider: "codex",
              environmentId: "fixture-environment",
              codexServerMode: "shared",
              cwd,
              title: conversationId,
            }),
          ).toMatchObject({ status: "completed", conversationId });
        service.close();
        services.delete(service);
      };
      await bind(workspace, "first", "second");
      await bind(otherWorkspace, "foreign");
      const policy = new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: "fixture-actor",
        token: sentinel.client,
      });
      const service = await openService(workspace, policy);
      const foreign = await openService(otherWorkspace, policy);
      const preview = () =>
        executeCommand(
          service,
          commands.parse({
            name: "shared-process-impact",
            conversationId: "first",
          }),
        );
      const maintenanceInput = (
        expectedImpactDigest: string,
        approvals?: Approval[],
      ) => ({
        conversationId: "first",
        operationId: "reviewed-maintenance",
        expectedImpactDigest,
        approvals,
      });
      const request = (
        expectedImpactDigest: string,
        approvals?: Approval[],
        requestedAction = action,
      ) =>
        executeCommand(
          service,
          commands.parse({
            name: `${requestedAction}-shared-process`,
            ...maintenanceInput(expectedImpactDigest, approvals),
          }),
        );
      const actionDigest = (
        evidence: Awaited<
          ReturnType<ConversationService["inspectSharedProcess"]>
        >,
        operation = action,
      ) => {
        const value =
          operation === "reload"
            ? evidence.impact_digest
            : evidence[`${operation}_impact_digest`];
        if (!value) throw new Error("Expected the exact impact digest.");
        return value;
      };

      await expect(preview()).rejects.toMatchObject({ code: "not_found" });
      await expect(
        foreign.inspectSharedProcess("foreign"),
      ).rejects.toMatchObject({
        code: "not_found",
      });
      await expect(request("a".repeat(64))).rejects.toMatchObject({
        code: "not_found",
      });
      impact = roster(2, ["first"]);
      const stale = await service.inspectSharedProcess("first");
      impact = roster(3, ["first", "second"]);
      await expect(request(actionDigest(stale))).rejects.toMatchObject({
        code: "shared_process_impact_changed",
      });
      expect(selectedDispatch).not.toHaveBeenCalled();
      const current = await service.inspectSharedProcess("first");
      expect(await preview()).toEqual(current);
      expect(actionDigest(current)).not.toEqual(actionDigest(stale));
      expect(
        new Set(actions.map((operation) => actionDigest(current, operation)))
          .size,
      ).toBe(actions.length);

      const authorize = vi.fn(policy.authorize.bind(policy));
      const protectedReads = await ConversationService.open({
        owner,
        workspace,
        stateDirectory,
        policy,
        accessPolicy: { authorize },
      });
      services.add(protectedReads);
      for (const [name, action] of [
        ["shared-process-impact", "inspect_shared_process_impact"],
        ["mcp-reconnect-impact", "inspect_mcp_reconnect_impact"],
      ] as const) {
        const read = () =>
          executeCommand(
            protectedReads,
            commands.parse({
              name,
              conversationId: "first",
              ...(name === "mcp-reconnect-impact" && { serverName: "notes" }),
            }),
          );
        authorize.mockRejectedValueOnce(new Error("Read denied"));
        await expect(read()).rejects.toThrow("Read denied");
        const decision = authorize.mock.calls.at(-1)?.[0];
        expect(decision).toMatchObject({
          operation: `conversation.${action}`,
          target: "first",
          context: {
            read_phase: "release",
            roster_class: "local",
            affected_count: 2,
            scope_count: 1,
            project_count: 1,
            roster_revision: expect.stringMatching(/^[0-9a-f]{64}$/u),
            ...(name === "mcp-reconnect-impact" && { server_name: "notes" }),
          },
        });
        expect(JSON.stringify(decision)).not.toContain("second");
        authorize.mockResolvedValueOnce("read-grant");
        await expect(read()).resolves.toBeDefined();
      }
      authorize.mockImplementationOnce(async () => {
        impact = roster(4, ["first", "second"]);
        return "stale-grant";
      });
      await expect(
        protectedReads.inspectSharedProcess("first"),
      ).rejects.toMatchObject({ code: "state_changed" });
      impact = roster(3, ["first", "second"]);
      protectedReads.close();
      services.delete(protectedReads);

      const requireReview = async (
        conversationId: string,
        attempt: Promise<unknown>,
      ) => {
        const error = await attempt.catch((reason: unknown) => reason);
        if (!(error instanceof SentinelPolicyError))
          throw new Error(
            "The shared process request did not require Sentinel review.",
            { cause: error },
          );
        expect(error).toMatchObject({
          code: "policy_approval_required",
          message: expect.stringContaining(
            `Affected conversation ${conversationId}.`,
          ),
        });
        const approvalId = error.decision?.approval_id;
        if (!approvalId) throw new Error("Sentinel returned no approval ID.");
        const reviewed = await post(
          `approvals/${approvalId}/review`,
          sentinel.operator,
          { resolution: "approved" },
        );
        expect(reviewed.status, await reviewed.text()).toBe(200);
        return { conversationId, approvalId };
      };
      const impactDigest = actionDigest(current);
      for (const otherAction of otherActions) {
        const otherDigest = actionDigest(current, otherAction);
        await expect(request(otherDigest)).rejects.toMatchObject({
          code: "shared_process_impact_changed",
        });
        const otherFirst = await requireReview(
          "first",
          request(otherDigest, undefined, otherAction),
        );
        const otherSecond = await requireReview(
          "second",
          request(otherDigest, [otherFirst], otherAction),
        );
        const otherApprovals = [otherFirst, otherSecond];
        await expect(
          request(otherDigest, otherApprovals, otherAction),
        ).rejects.toMatchObject({ code: "host_unavailable", uncertain: true });
        expect(dispatches[otherAction]).toHaveBeenCalledTimes(1);
        const [otherGrant] = dispatches[otherAction].mock.calls[0];
        const rejected = await check(action, otherGrant);
        expect(rejected.status, await rejected.text()).toBe(403);
        await expect(
          request(impactDigest, otherApprovals),
        ).rejects.toMatchObject({
          code: "policy_denied",
          message: expect.stringContaining("Affected conversation first."),
        });
        expect(selectedDispatch).not.toHaveBeenCalled();
      }

      const first = await requireReview("first", request(impactDigest));
      await expect(
        request(impactDigest, [first, { ...first, conversationId: "second" }]),
      ).rejects.toMatchObject({
        code: "policy_denied",
        message: expect.stringContaining("Affected conversation second."),
      });
      expect(selectedDispatch).not.toHaveBeenCalled();
      const second = await requireReview(
        "second",
        request(impactDigest, [first]),
      );
      expect(second.approvalId).not.toBe(first.approvalId);
      expect(selectedDispatch).not.toHaveBeenCalled();
      expect(selectedEffects()).toHaveLength(0);

      await expect(
        request(impactDigest, [first, second]),
      ).rejects.toMatchObject({
        code: "host_unavailable",
        uncertain: true,
      });
      expect(selectedDispatch).toHaveBeenCalledTimes(1);
      expect(selectedEffects()).toHaveLength(1);
      const [initialReceipt] = selectedEffects();
      if (action === "restart") {
        expect(initialReceipt).toMatchObject({ status: "uncertain" });
        expect(await owner.lookup(initialReceipt.operation_id)).toEqual({
          operation: initialReceipt,
        });
        expect(continueSharedProcessRestart).not.toHaveBeenCalled();
      }
      service.close();
      services.delete(service);
      const reopened = await openService(workspace, policy);
      const retry = {
        reload: reopened.reloadSharedProcess,
        stop: reopened.stopSharedProcess,
        restart: reopened.restartSharedProcess,
      }[action].bind(reopened);
      if (action !== "restart") {
        impact = roster(4, ["first", "second", "foreign"]);
      }
      if (action !== "reload") {
        lookupOffline = true;
        await expect(
          retry(maintenanceInput(impactDigest)),
        ).rejects.toMatchObject({
          code: "host_unavailable",
          uncertain: true,
        });
        expect(selectedDispatch).toHaveBeenCalledTimes(1);
        expect(continueSharedProcessRestart).not.toHaveBeenCalled();
        lookupOffline = false;
      }
      const retained = await retry(maintenanceInput(impactDigest));
      if (action === "restart") {
        expect(retained).toMatchObject({
          ...initialReceipt,
          status: "completed",
          result: {
            impact_digest: impactDigest,
            previous_epoch: current.proof.epoch,
            replacement_epoch: "fixture-replacement-epoch",
            restored_conversation_ids: ["first", "second"],
          },
        });
        const replacement = await reopened.inspectSharedProcess("first");
        expect(replacement.proof.epoch).toBe("fixture-replacement-epoch");
        await expect(
          retry({
            ...maintenanceInput(impactDigest),
            operationId: "new-request-after-replacement",
          }),
        ).rejects.toMatchObject({ code: "shared_process_impact_changed" });
        await expect(
          retry(maintenanceInput(actionDigest(replacement))),
        ).rejects.toMatchObject({ code: "conflict" });
      } else {
        expect(retained).toEqual(initialReceipt);
      }
      expect(await retry(maintenanceInput(impactDigest))).toEqual(retained);
      await expect(
        retry(maintenanceInput(actionDigest(stale))),
      ).rejects.toMatchObject({
        code: "conflict",
      });
      expect(selectedDispatch).toHaveBeenCalledTimes(1);
      expect(continueSharedProcessRestart).toHaveBeenCalledTimes(
        action === "restart" ? 1 : 0,
      );
      expect(selectedEffects()).toHaveLength(1);
    } finally {
      for (const service of services) service.close();
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  90_000,
);
