import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { openPrivateDatabase } from "../packages/core/operations/dist/index.js";
import {
  type OperationPolicy,
  SentinelPolicy,
  SentinelPolicyError,
} from "../packages/core/operations/dist/sentinel.js";
import {
  type ConversationOwner,
  type DelegationOwner,
  type JsonValue,
  ManagerHostError,
  type OwnerReceipt,
} from "../packages/integrations/manager-suite/dist/index.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import { ConversationJournal } from "../packages/orchestration/conversation/dist/journal.js";
import {
  hash,
  openWorkspaceScope,
} from "../packages/orchestration/conversation/dist/scope.js";
import { DelegationService } from "../packages/orchestration/delegation/dist/index.js";

it.each([10, 11, 12, 13, 14, 15])(
  "migrates delegation control evidence from conversation journal version %i",
  async (version) => {
    const directory = await mkdtemp(join(tmpdir(), "delegation-cancellation-"));
    const revision = `sha256:${"a".repeat(64)}`;
    const stale = `sha256:${"b".repeat(64)}`;
    try {
      const original = new ConversationJournal(directory);
      try {
        original.claim({
          scope: "test-scope",
          routeId: "owner",
          operationId: "cancel",
          ownerOperationId: "owner-cancel",
          kind: "delegate-cancel",
          digest: "request",
          status: "pending",
          cancellationControlRevision: version >= 11 ? revision : null,
        });
        const base = { scope: "test-scope", routeId: "owner", digest: "plan" };
        original.claimGroup(
          {
            ...base,
            operationId: "old-group",
            ownerOperationId: "owner-group",
            kind: "delegation-group",
            status: "pending",
            memberOperationIds: ["old-member"],
          },
          [
            {
              ...base,
              operationId: "old-member",
              ownerOperationId: "owner-member",
              kind: "delegate",
              status: "completed",
              groupCapacityState: version >= 13 ? "reserved" : null,
              groupStartState: version >= 14 ? "confirmed" : null,
            },
          ],
        );
        original.claim({
          ...base,
          operationId: "old-replacement",
          ownerOperationId: "owner-old-replacement",
          kind: "delegate",
          status: "pending",
          predecessorOperationId: "old-member",
          groupOperationId: version >= 13 ? "old-group" : null,
        });
      } finally {
        original.close();
      }
      const database = openPrivateDatabase(directory, "conversations.sqlite3");
      try {
        database.exec(`
          DROP TRIGGER conversation_operations_operation_insert;
          DROP TRIGGER conversation_operations_operation_update;
          ALTER TABLE conversation_operations DROP COLUMN withdrawn_grant_id; ALTER TABLE conversation_operations DROP COLUMN delegation_policy_authority; ALTER TABLE conversation_operations DROP COLUMN suite_admission; ALTER TABLE conversation_queue_releases DROP COLUMN estimate_payer_revision;
          ALTER TABLE conversation_operations DROP COLUMN queue_meter_authority;
          ALTER TABLE conversation_operations DROP COLUMN batch_policy_authority;
          ALTER TABLE conversation_operations DROP COLUMN close_session_id;
          ALTER TABLE conversation_operations DROP COLUMN delegation_route_authority;
          ALTER TABLE conversation_operations DROP COLUMN delegation_route_started;
          ALTER TABLE conversation_operations DROP COLUMN delegation_funded;
          ALTER TABLE conversation_queue_releases DROP COLUMN estimate_subject;
          ALTER TABLE conversation_operations DROP COLUMN automation_origin;
          ALTER TABLE conversation_operations DROP COLUMN delegation_handoff;
          ALTER TABLE conversation_operations DROP COLUMN batch_provider_authority;
          ALTER TABLE conversation_operations DROP COLUMN provider_start_unsubmitted;
          ALTER TABLE conversation_operations DROP COLUMN provider_start_reported;
          ALTER TABLE conversation_operations DROP COLUMN provider_start_authority;
        `);
        if (version < 15)
          database.exec("DROP TABLE delegation_provider_proofs");
        if (version < 14)
          database.exec(
            "ALTER TABLE conversation_operations DROP COLUMN group_start_state",
          );
        if (version < 13)
          database.exec(`
            DROP INDEX delegation_capacity_members;
            ALTER TABLE conversation_operations DROP COLUMN group_operation_id;
            ALTER TABLE conversation_operations DROP COLUMN group_policy_authority;
            ALTER TABLE conversation_operations DROP COLUMN group_capacity_state;
          `);
        if (version < 12)
          database.exec(
            "ALTER TABLE conversation_operations DROP COLUMN replacement_control_revision",
          );
        if (version === 10)
          database.exec(
            "ALTER TABLE conversation_operations DROP COLUMN cancellation_control_revision",
          );
        database.pragma(`user_version=${version}`);
      } finally {
        database.close();
      }
      const migrated = new ConversationJournal(directory);
      const peer = new ConversationJournal(directory);
      try {
        const saved = migrated.get("test-scope", "cancel");
        if (!saved) throw new Error("Expected the pre-upgrade cancellation");
        expect(saved).toMatchObject({
          cancellationControlRevision: version >= 11 ? revision : null,
          ownerOperationId: "owner-cancel",
          closeSessionId: null,
          batchPolicyAuthority: null,
        });
        migrated.recordCancellationRevision(
          saved,
          revision,
          "original-decision",
        );
        expect(
          peer.recordCancellationRevision(saved, stale, "late-decision"),
        ).toMatchObject({
          cancellationControlRevision: revision,
          policyDecisionId: "original-decision",
        });
        const { entry: replacement } = migrated.claim({
          scope: "test-scope",
          routeId: "owner",
          operationId: "replace",
          ownerOperationId: "owner-replace",
          kind: "delegate",
          digest: "replace-request",
          status: "pending",
          predecessorOperationId: "predecessor",
        });
        migrated.recordReplacementRevision(replacement, revision);
        expect(
          peer.recordReplacementRevision(replacement, stale)
            .replacementControlRevision,
        ).toBe(revision);
        for (const operationId of ["old-member", "old-replacement"])
          expect(migrated.get("test-scope", operationId)).toMatchObject({
            groupOperationId: "old-group",
            groupStartState:
              version >= 14 && operationId === "old-member"
                ? "confirmed"
                : null,
          });
        expect(
          migrated.get("test-scope", "old-member")?.groupCapacityState,
        ).toBe(version >= 13 ? "reserved" : null);
        const oldMember = migrated.get("test-scope", "old-member");
        if (!oldMember) throw new Error("Expected the pre-upgrade member");
        migrated.retainProviderStartProof(
          oldMember,
          "proof-one",
          '{"scope":1}',
        );
        migrated.retainProviderStartProof(
          oldMember,
          "proof-two",
          '{"scope":2}',
        );
        expect(peer.providerStartProof(oldMember, "proof-one")).toBe(
          '{"scope":1}',
        );
        expect(peer.providerStartProof(oldMember, "proof-two")).toBe(
          '{"scope":2}',
        );
      } finally {
        peer.close();
        migrated.close();
      }
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  },
);

it.each([
  [false, false],
  [true, false],
  [false, true],
])(
  "keeps delegated follow-ups behind current policy and their original assignment authority (classified %s, metered %s)",
  async (classified, metered) => {
    const workspace = await mkdtemp(join(tmpdir(), "delegation-followups-"));
    const { scope, workspace: resolved } = await openWorkspaceScope(workspace);
    const routeId = "delegation-owner";
    const launch = {
      provider: "codex",
      environmentId: "fixture-env",
      cwd: resolved,
    };
    const routes = join(workspace, "grants.json");
    const senderCwd = join(resolved, "sender");
    const grant = (enabled: boolean) =>
      writeFile(
        routes,
        JSON.stringify({
          workspaces: (enabled ? [resolved, senderCwd] : [resolved]).map(
            (cwd) => ({
              projectId: "fixture-project",
              workingDirectory: hash(cwd),
              classification: "internal",
              destinations: [
                {
                  ownerRoute: routeId,
                  provider: "codex",
                  environmentId: "fixture-env",
                },
              ],
            }),
          ),
        }),
      );
    const journal = new ConversationJournal(workspace);
    const tasks = new Map<string, Record<string, JsonValue>>();
    const receipts = new Map<string, OwnerReceipt>();
    const queue = new Map<
      string,
      {
        conversationId: string;
        queue_id: string;
        mode: "after_turn";
        text: string;
        admission_scope: string;
        queue_policy_decision_id?: string;
        status: "queued" | "delivered";
        turn_id?: string;
      }
    >();
    const unavailable = async () => {
      throw new Error("This test does not expect that owner call.");
    };
    let remaining = 15;
    const dispatches: Parameters<
      NonNullable<ConversationOwner["dispatchQueue"]>
    >[0][] = [];
    const owner: DelegationOwner & ConversationOwner = {
      routeId,
      listTargets: unavailable,
      start: unavailable,
      send: unavailable,
      control: unavailable,
      capabilities: unavailable,
      startNative: unavailable,
      inspectNative: unavailable,
      nativeOutput: unavailable,
      stopNative: unavailable,
      inspect: unavailable,
      events: unavailable,
      result: unavailable,
      delegateConversation: unavailable,
      delegationEvents: unavailable,
      async lookupDelegation(key) {
        const operation = receipts.get(key);
        if (!operation)
          throw new ManagerHostError("not_found", "No exact receipt");
        return { operation };
      },
      async lookup(key) {
        return this.lookupDelegation(key);
      },
      async inspectDelegation(id) {
        const task = tasks.get(id);
        if (!task) throw new ManagerHostError("not_found", "No assignment");
        return task;
      },
      async enqueueGuardedFollowup(
        conversationId,
        text,
        operation_id,
        admission_scope,
        _binding,
        _signal,
        queuePolicy,
        required,
      ) {
        expect(admission_scope).toBeTruthy();
        if (classified) {
          expect(required).toBe("data_route");
          expect(queuePolicy).toBeUndefined();
        } else
          expect(queuePolicy).toMatchObject({
            max_pending: 2,
            require_quota: true,
          });
        const queue_id = `item-${operation_id}`;
        const item = {
          conversationId,
          queue_id,
          text,
          admission_scope,
          ...(queuePolicy && {
            queue_policy_decision_id: queuePolicy.decision_id,
          }),
          mode: "after_turn",
          status: "queued",
        } as const;
        queue.set(queue_id, { ...item });
        const receipt: OwnerReceipt = {
          tool: "queue_conversation_followup",
          operation_id,
          target_id: conversationId,
          child_operation_id: queue_id,
          status: "completed",
          result: {
            operation_id: queue_id,
            status: "completed",
            result: { items: [item] },
          },
        };
        receipts.set(operation_id, receipt);
        return receipt;
      },
      async delivery(conversationId, queueId) {
        const item = queue.get(queueId);
        if (item?.conversationId !== conversationId)
          throw new ManagerHostError("not_found", "No queue item");
        return { schema: "conversation-manager/queued-delivery-1", item };
      },
      async inspectQueueAdmission(conversationId, queueId) {
        const item = queue.get(queueId);
        if (item?.conversationId !== conversationId)
          throw new ManagerHostError("not_found", "No queue item");
        return {
          queue_id: queueId,
          ...(classified && { required_turn_evidence: "data_route" }),
          status: item.status,
          ready: item.status === "queued",
          revision: 1,
          text_digest: `sha256:${hash(item.text)}`,
          admission_scope: item.admission_scope,
          ...(item.queue_policy_decision_id && {
            queue_policy_decision_id: item.queue_policy_decision_id,
          }),
        };
      },
      async inspectConversationTurnQuota(_conversationId, age) {
        return {
          evidence: { fingerprint: "3".repeat(64), max_age_seconds: age },
          observation: {
            schema: "agent-manager/budget-1",
            provider: "codex",
            environment_id: "fixture-env",
            scope: "provider-account",
            observed_at: Date.now() / 1000,
            cwd: resolved,
            selected_model: "codex-fixture",
            status: "ok",
            ordinary_usage_allowed: true,
            buckets: [
              {
                id: "codex:active",
                kind: "allowance",
                unit: "percent",
                status: "available",
                remaining,
                remaining_percent: remaining,
                resets_at: null,
                scope: {},
              },
            ],
          },
        };
      },
      async dispatchQueue(input) {
        const item = queue.get(input.queueId);
        if (item?.status !== "queued")
          throw new Error("A follow-up was dispatched twice.");
        dispatches.push(input);
        const turn_id = `turn-for-${input.queueId}`;
        queue.set(input.queueId, { ...item, status: "delivered", turn_id });
        return {
          operation_id: input.operationId,
          child_operation_id: input.operationId,
          status: "completed",
          result: {
            operation_id: input.operationId,
            status: "accepted",
            result: { turn_id },
          },
        };
      },
    };
    let revokeOnQueue: string | null = null;
    const turnSpend = metered
      ? {
          policy: new SentinelPolicy({
            url: "http://127.0.0.1:8080",
            token: "fixture-client",
            actor: "fixture-actor",
            project: "fixture-project",
          }),
          meterActor: "fixture-meter",
          meterToken: "meter-credential",
          estimateTokens: 40,
        }
      : undefined;
    const authorizedOperations = new Map<string, string>();
    let verifiedReleases = 0;
    let queueGrantAvailable = false;
    const policy: OperationPolicy = {
      enforcementProject: "fixture-project",
      async verifyDecisionPrincipal(decisionId, owner) {
        expect(owner.route).toBe(routeId);
        expect(authorizedOperations.get(decisionId)).toBe(owner.operation);
        if (owner.operation === "conversation.queue_dispatch")
          verifiedReleases++;
      },
      enforcementIdentity:
        turnSpend?.policy.enforcementIdentity ?? "fixture-policy-scope",
      ...(classified
        ? {}
        : {
            async inspectConversationQueueGrant(decisionId: string) {
              if (!queueGrantAvailable)
                throw new SentinelPolicyError(
                  "policy_unavailable",
                  "Missing queue grant",
                );
              return {
                decision_id: decisionId,
                max_pending: 2,
                expires_at: "2030-01-01T00:00:00.000000+00:00",
              };
            },
          }),
      async authorize(request) {
        if (classified) {
          expect(request.context?.conversation_data).toMatchObject({
            classification: "internal",
            sender_directory: hash(senderCwd),
          });
        }
        if (
          request.operation === "conversation.queue_dispatch" &&
          !classified &&
          remaining < 25
        )
          throw new SentinelPolicyError("policy_denied", "Insufficient quota");
        if (
          request.operation === "conversation.queue_dispatch" &&
          request.target === revokeOnQueue
        ) {
          const sender = tasks.get("sender");
          if (!sender) throw new Error("The fixture sender was lost");
          sender.cancellation_requested = true;
        }
        const decision = `decision-${request.operationKey}`;
        authorizedOperations.set(decision, request.operation);
        return decision;
      },
    };
    const options = {
      workspace,
      stateDirectory: workspace,
      owner,
      policy,
      quotaMaxAge: classified ? undefined : 60,
    };
    if (classified) {
      vi.stubEnv("CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE", routes);
      await grant(false);
    }
    const delegations = await DelegationService.open({ ...options, turnSpend });
    const conversations = await ConversationService.open({
      ...options,
      followupAuthority: (id) => delegations.authorizeFollowupDispatch(id),
    });
    const realNow = Date.now.bind(Date);
    let elapsed = 0;
    const clock = vi
      .spyOn(Date, "now")
      .mockImplementation(() => realNow() + elapsed);
    try {
      journal.claim({
        scope,
        routeId,
        kind: "start",
        launch,
        operationId: "parent-launch",
        ownerOperationId: "parent-owner",
        digest: "parent",
        status: "completed",
        conversationId: "parent",
      });
      for (const [assignmentId, parentConversationId] of [
        ["sender", null],
        ["recipient", null],
        ["child", "parent"],
      ] as const) {
        const attemptId = `attempt-${assignmentId}`;
        const conversationId = `conversation-${assignmentId}`;
        const turnId = `turn-${assignmentId}`;
        journal.claim({
          scope,
          routeId,
          kind: "delegate",
          launch: {
            ...launch,
            cwd: assignmentId === "recipient" ? resolved : senderCwd,
          },
          delegationRouteAuthority: classified ? "fixture-policy-scope" : null,
          ownerOperationId: assignmentId,
          operationId: assignmentId,
          status: "completed",
          digest: assignmentId,
          assignmentId,
          assignmentAttemptId: attemptId,
          conversationId,
          turnId,
          parentConversationId,
        });
        tasks.set(assignmentId, {
          schema: "orchestration-mcp/delegated-task-2",
          mode: "conversation",
          report_transport: "carrier",
          task_id: assignmentId,
          attempt_id: attemptId,
          execution_id: conversationId,
          turn_id: turnId,
          status: parentConversationId ? "completed" : "running",
          result: parentConversationId
            ? {
                schema: "orchestration-mcp/task-result-1",
                task_id: assignmentId,
                attempt_id: attemptId,
                outcome: "completed",
                report: "Private accepted report",
              }
            : null,
          ...(parentConversationId
            ? { carrier_receipt: { message_id: 7, acknowledged: true } }
            : {}),
        });
      }
      journal.claim({
        scope,
        routeId,
        kind: "delegation-group",
        operationId: "pair",
        ownerOperationId: "pair",
        digest: "pair",
        status: "completed",
        memberOperationIds: ["sender", "recipient"],
      });
      const peer = {
        groupId: "pair",
        senderAssignmentId: "sender",
        senderAttemptId: "attempt-sender",
        recipientAssignmentId: "recipient",
        recipientAttemptId: "attempt-recipient",
        text: "Check the résumé",
      };
      if (classified) {
        vi.stubEnv(
          "CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE",
          undefined,
        );
        await expect(
          delegations.sendPeerMessage({ ...peer, operationId: "first-peer" }),
        ).rejects.toMatchObject({ code: "authority_changed" });
        await expect(delegations.notifyParent("child")).rejects.toMatchObject({
          code: "authority_changed",
        });
        vi.stubEnv("CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE", routes);
        await expect(
          delegations.sendPeerMessage({
            ...peer,
            operationId: "missing-sender",
          }),
        ).rejects.toMatchObject({ code: "data_classification_denied" });
        await expect(delegations.notifyParent("child")).rejects.toMatchObject({
          code: "data_classification_denied",
        });
        expect(queue.size).toBe(0);
        await grant(true);
      } else {
        await expect(
          delegations.sendPeerMessage({ ...peer, operationId: "first-peer" }),
        ).rejects.toMatchObject({ code: "policy_unavailable" });
        await expect(delegations.notifyParent("child")).rejects.toMatchObject({
          code: "policy_unavailable",
        });
        expect(queue.size).toBe(0);
        queueGrantAvailable = true;
      }
      const acceptedPeer = await delegations.sendPeerMessage({
        ...peer,
        operationId: "first-peer",
      });
      const revokedPeer = await delegations.sendPeerMessage({
        ...peer,
        operationId: "second-peer",
      });
      const parent = await delegations.notifyParent("child");
      expect(acceptedPeer).toMatchObject({
        status: "accepted",
        queueState: "queued",
      });
      expect(parent).toMatchObject({
        status: "accepted",
        queueState: "queued",
      });

      const releaseParent = {
        conversationId: "parent",
        operationId: "release-parent",
        queueOperationId: parent.notificationId,
      };
      await expect(
        conversations.dispatchDelegationQueue({
          ...releaseParent,
          queueOperationId: "parent-launch",
        }),
      ).rejects.toMatchObject({ code: "not_found" });
      if (turnSpend) {
        for (const release of [
          releaseParent,
          {
            conversationId: "conversation-recipient",
            operationId: "release-peer",
            queueOperationId: acceptedPeer.operationId,
          },
        ]) {
          await expect(
            conversations.dispatchDelegationQueue(release),
          ).rejects.toMatchObject({
            code: "turn_budget_unavailable",
          });
        }
        expect(conversations.nextQueueCheck()).toBeNull();
        expect(await conversations.reconcileQueue()).toEqual({ checked: 0 });
        expect(dispatches).toHaveLength(0);
        const restored = await ConversationService.open({
          ...options,
          turnSpend,
          followupAuthority: (id) => delegations.authorizeFollowupDispatch(id),
        });
        try {
          expect(restored.nextQueueCheck()).toBe(0);
        } finally {
          restored.close();
        }
        return;
      }
      if (classified) await grant(false);
      await expect(
        conversations.dispatchDelegationQueue(releaseParent),
      ).rejects.toMatchObject({
        code: classified ? "data_classification_denied" : "policy_denied",
      });
      await conversations.reconcileQueue();
      expect(dispatches).toHaveLength(0);
      if (classified) await grant(true);
      const recipient = tasks.get("recipient");
      if (!recipient) throw new Error("The recipient fixture was lost");
      recipient.status = "awaiting_report";
      remaining = 75;
      revokeOnQueue = revokedPeer.queueId;
      if (!classified) {
        const receipt =
          await conversations.dispatchDelegationQueue(releaseParent);
        expect(receipt.status).toBe("accepted");
        const priorChecks = verifiedReleases;
        expect(
          await conversations.dispatchDelegationQueue(releaseParent),
        ).toEqual(receipt);
        expect(verifiedReleases).toBeGreaterThan(priorChecks);
      }
      elapsed += 10_100;
      await conversations.reconcileQueue();
      expect(dispatches).toHaveLength(2);
      expect(dispatches).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            queueId: acceptedPeer.queueId,
            followupSource: expect.objectContaining({
              kind: "peer_message",
              recipient_state: "awaiting_report",
            }),
          }),
          expect.objectContaining({
            queueId: parent.queueId,
            followupSource: expect.objectContaining({
              kind: "parent_notification",
              carrier_message_id: 7,
            }),
          }),
        ]),
      );
      expect(
        await delegations.inspectPeerMessage({
          groupId: "pair",
          operationId: "second-peer",
        }),
      ).toMatchObject({
        status: "accepted",
        queueState: "queued",
        queueRelease: { state: "settled", detail: "authority_revoked" },
      });
      expect(await delegations.parentNotification("child")).toMatchObject({
        status: "completed",
      });
    } finally {
      vi.unstubAllEnvs();
      clock.mockRestore();
      conversations.close();
      delegations.close();
      journal.close();
      await rm(workspace, { recursive: true, force: true });
    }
  },
);
