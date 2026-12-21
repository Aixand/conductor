import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import {
  OperationJournal,
  type OperationSnapshot,
  OperationViewError,
  openPrivateDatabase,
  operationView,
  operationViewJsonSchema,
} from "../packages/core/operations/dist/index.js";
import {
  SentinelPolicy,
  SentinelPolicyError,
} from "../packages/core/operations/dist/sentinel.js";
import {
  AutomationService,
  type AutomationTarget,
} from "../packages/orchestration/automation/dist/index.js";
import { operationEventSource } from "../packages/orchestration/operation-management/dist/automation-source.js";
import {
  OperationManagement,
  type OperationSource,
} from "../packages/orchestration/operation-management/dist/index.js";
import { executeOperationRequest } from "../packages/orchestration/operation-management/dist/local.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const runProcess = promisify(execFile);

async function disposable(use: (directory: string) => Promise<void>) {
  const directory = await mkdtemp(join(tmpdir(), "unified-operations-"));
  try {
    await use(directory);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}

it.skipIf(process.platform !== "win32")(
  "opens private Windows journals and rejects shared ACLs and junctions",
  async () =>
    disposable(async (directory) => {
      const database = "operations.sqlite3";
      openPrivateDatabase(directory, database).close();

      const linked = join(directory, "linked");
      await symlink(directory, linked, "junction");
      expect(() => openPrivateDatabase(linked, database)).toThrow(
        "private Windows journal",
      );
      await rm(linked);

      const shared = join(directory, "shared");
      await mkdir(shared);
      const icacls = join(
        process.env.SystemRoot ?? "",
        "System32",
        "icacls.exe",
      );
      await runProcess(icacls, [shared, "/grant", "*S-1-5-32-545:(OI)(CI)RX"]);
      expect(() => openPrivateDatabase(shared, database)).toThrow(
        "private Windows journal",
      );

      const wal = join(directory, `${database}-wal`);
      await writeFile(wal, "");
      await runProcess(icacls, [wal, "/grant", "*S-1-5-32-545:R"]);
      expect(() => openPrivateDatabase(directory, database)).toThrow(
        "private Windows journal",
      );
    }),
  15_000,
);

function owner(binding = "fixture:runner") {
  const snapshot: OperationSnapshot = {
    key: "submit",
    owner: { kind: "runner_submission", route: binding, id: "owner-key" },
    externalId: "same-id",
    phase: "running",
    ownerState: "running",
    admitted: true,
    settled: false,
    result: "pending",
    links: [
      {
        relation: "target",
        target: { kind: "runner_job", route: binding, id: "same-id" },
      },
    ],
  };
  const feed = [{ cursor: 1, snapshot: { ...snapshot } }];
  const state = {
    unavailable: false,
    lost: false,
    result: { exact: "same-id" },
  };
  const controls = new Set<string>();
  const source: OperationSource = {
    kind: "workflow",
    binding,
    changes: (after, limit) =>
      feed.filter(({ cursor }) => cursor > after).slice(0, limit),
    observe: vi.fn(async () => {
      if (state.unavailable)
        throw new OperationViewError(
          "runner_connection",
          "The fixture is offline.",
        );
      return { ...snapshot };
    }),
    result: () => {
      if (state.unavailable)
        throw new OperationViewError(
          "runner_connection",
          "The fixture is offline.",
        );
      return state.result;
    },
    cancel: vi.fn(async (_view, key) => {
      const already = controls.has(key);
      controls.add(key);
      if (!already && state.lost)
        throw new OperationViewError(
          "runner_connection",
          "Lost cancellation reply.",
        );
    }),
  };
  return { source, snapshot, state, feed, controls };
}

it("filters retained sources before paging and propagates unavailable reviewers", async () =>
  disposable(async (directory) => {
    const hidden = owner("fixture:restricted");
    const visible = owner("fixture:allowed");
    let mode = "allow";
    const changes = vi.spyOn(hidden.source, "changes");
    const service = new OperationManagement({
      directory,
      scope: "project:alpha",
      sources: [hidden.source, visible.source],
      accessPolicy: {
        authorize: async ({ route }) => {
          if (route === hidden.source.binding && mode !== "allow") {
            throw new SentinelPolicyError(
              mode === "deny" ? "policy_denied" : "policy_unavailable",
              "source",
            );
          }
          return undefined;
        },
      },
    });
    try {
      expect((await service.readList()).operations).toHaveLength(2);
      changes.mockClear();
      mode = "deny";
      const page = await service.readList({ limit: 1 });
      expect(page.operations.map((view) => view.owner.route)).toEqual([
        visible.source.binding,
      ]);
      expect(JSON.stringify(page)).not.toContain(hidden.source.binding);
      expect(JSON.stringify(await service.readEvents({}))).not.toContain(
        hidden.source.binding,
      );
      expect(changes).not.toHaveBeenCalled();
      expect(() => service.list()).toThrow(/authorized operation read/);
      expect(() => service.recorded(page.operations[0].id)).toThrow(
        /authorized operation read/,
      );
      mode = "unavailable";
      await expect(service.readList()).rejects.toMatchObject({
        code: "policy_unavailable",
      });
    } finally {
      service.close();
    }
  }));

it.skipIf(!sentinelPython)(
  "uses the same scoped operation gate through the CLI and MCP",
  async () =>
    disposable(async (directory) => {
      const sentinel = await startSentinel(directory);
      const env = {
        CONDUCTOR_MCP_GROUPS: "operations",
        CONDUCTOR_STATE_DIR: directory,
        CONDUCTOR_OPERATIONS_SCOPE: "project:operations-cli",
        CONDUCTOR_SENTINEL_OPERATION_ACCESS: "1",
        CONDUCTOR_SENTINEL_MODE: "enforce",
        CONDUCTOR_SENTINEL_URL: sentinel.url,
        CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
        CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
        CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
      };
      const entry = (relative: string) =>
        fileURLToPath(new URL(relative, import.meta.url));
      const client = new Client({
        name: "operation-policy-fixture",
        version: "1.0.0",
      });
      try {
        const denied = runProcess(
          process.execPath,
          [
            entry("../packages/orchestration/operation-management/dist/cli.js"),
            "list",
          ],
          { env, timeout: process.platform === "win32" ? 25_000 : 5_000 },
        );
        denied.child.stdin?.end();
        await expect(denied).rejects.toMatchObject({
          code: 1,
          stderr: expect.stringContaining('"code":"policy_denied"'),
        });
        await client.connect(
          new StdioClientTransport({
            command: process.execPath,
            args: [entry("../packages/mcps/dist/orchestration.js")],
            env,
          }),
        );
        expect(
          await client.callTool({ name: "list_operations", arguments: {} }),
        ).toMatchObject({
          isError: true,
          structuredContent: { code: "policy_denied" },
        });
        expect(
          await client.callTool({
            name: "list_operations",
            arguments: { kind: "workflow" },
          }),
        ).toMatchObject({
          structuredContent: { operations: [] },
        });
      } finally {
        await client.close();
        await sentinel.close();
      }
    }),
  process.platform === "win32" ? 60_000 : 15_000,
);

it.skipIf(!sentinelPython)(
  "authorizes scoped operation metadata and exact result access before retrieving owner data",
  async () =>
    disposable(async (directory) => {
      const sentinel = await startSentinel(directory);
      const left = owner();
      const right = owner("fixture:blocked-runner");
      Object.assign(left.snapshot, {
        settled: true,
        result: "available",
        phase: "completed",
      });
      const result = vi.fn(left.source.result);
      left.source.result = result;
      const policy = {
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      };
      const options = {
        directory,
        scope: "project:alpha",
        sources: [left.source, right.source],
      };
      const service = new OperationManagement({
        ...options,
        accessPolicy: new SentinelPolicy(policy),
      });
      try {
        await expect(
          executeOperationRequest(service, "list", {}),
        ).rejects.toMatchObject({ code: "policy_denied" });
        const page = await executeOperationRequest(service, "list", {
          kind: "workflow",
        });
        expect(page).toMatchObject({
          operations: expect.arrayContaining([
            expect.objectContaining({
              kind: "workflow",
              owner: expect.objectContaining({ route: left.source.binding }),
            }),
            expect.objectContaining({
              kind: "workflow",
              owner: expect.objectContaining({ route: right.source.binding }),
            }),
          ]),
        });
        expect(() => service.list({ kind: "workflow" })).toThrow(
          /authorized operation read/,
        );
        const scoped = (await service.readList({ kind: "workflow" }))
          .operations;
        const operation = scoped.find(
          (view) => view.owner.route === left.source.binding,
        );
        const foreign = scoped.find(
          (view) => view.owner.route === right.source.binding,
        );
        if (!operation || !foreign)
          throw new Error("The fixture operation page is missing a route.");
        const id = operation.id;
        for (const action of [
          "events",
          "follow",
          "owner-events",
          "inspect",
          "wait",
          "controls",
        ]) {
          await expect(
            executeOperationRequest(
              service,
              action,
              action === "wait" ? { id, condition: "settled" } : { id },
            ),
          ).rejects.toMatchObject({ code: "policy_denied" });
        }
        await expect(
          executeOperationRequest(service, "cancel", {
            id,
            key: "stop",
            expectedRevision: operation.revision,
          }),
        ).rejects.toMatchObject({ code: "policy_denied" });
        expect(left.source.cancel).not.toHaveBeenCalled();
        await expect(
          executeOperationRequest(service, "result", { id: foreign.id }),
        ).rejects.toMatchObject({ code: "policy_denied" });
        const pending = await executeOperationRequest(service, "result", {
          id,
        }).catch((error) => error);
        expect(pending).toMatchObject({
          code: "policy_approval_required",
          decision: { approval_id: expect.any(String) },
        });
        expect(left.source.observe).not.toHaveBeenCalled();
        expect(result).not.toHaveBeenCalled();
        const approvalId = pending.decision.approval_id;
        expect(
          (
            await fetch(`${sentinel.url}/v1/approvals/${approvalId}/review`, {
              method: "POST",
              headers: {
                authorization: `Bearer ${sentinel.operator}`,
                "content-type": "application/json",
              },
              body: JSON.stringify({ resolution: "approved" }),
            })
          ).status,
        ).toBe(200);
        const operator = new OperationManagement({
          ...options,
          accessPolicy: new SentinelPolicy({
            ...policy,
            approval: { operationKey: `result:${id}`, approvalId },
          }),
        });
        try {
          await expect(
            executeOperationRequest(operator, "result", { id, offset: 1 }),
          ).rejects.toMatchObject({ code: "policy_denied" });
          expect(result).not.toHaveBeenCalled();
          await expect(
            executeOperationRequest(operator, "result", { id }),
          ).resolves.toMatchObject({
            operation: { id },
            result: left.state.result,
          });
          expect(result).toHaveBeenCalledOnce();
        } finally {
          operator.close();
        }
      } finally {
        service.close();
        await sentinel.close();
      }
    }),
  15_000,
);

it("retains exact owner identities, replays cancellation after restart and preserves results on outage", async () => {
  await disposable(async (directory) => {
    const left = owner();
    const right = owner("fixture:another-runner");
    const options = {
      directory,
      scope: "project:alpha",
      sources: [left.source, right.source],
    };
    let service = new OperationManagement(options);
    const outsider = new OperationManagement({
      ...options,
      scope: "project:outside",
      sources: [],
    });
    try {
      const first = service.list({ limit: 1 });
      const [operation] = first.operations;
      if (!operation || first.nextAfter === null)
        throw new Error("Expected a first operation and continuation.");
      expect(
        service.list({ after: first.nextAfter }).operations[0],
      ).toMatchObject({
        externalId: operation.externalId,
        id: expect.not.stringMatching(operation.id),
      });
      expect(
        service.list({ related: operation.links[0]?.target }).operations,
      ).toHaveLength(1);
      expect(() => outsider.recorded(operation.id)).toThrow(
        expect.objectContaining({ code: "not_found" }),
      );

      const initial = await service.inspect(operation.id);
      left.state.lost = true;
      const request = {
        id: initial.id,
        key: "cancel-once",
        expectedRevision: initial.revision,
      };
      expect(await service.cancel(request)).toMatchObject({
        receipt: { state: "uncertain", code: "runner_connection" },
        operation: { phase: "running", settled: false },
      });
      service.close();
      service = new OperationManagement(options);
      expect(await service.cancel(request)).toMatchObject({
        receipt: { state: "acknowledged" },
        operation: { phase: "running", settled: false },
      });
      expect(left.controls.size).toBe(1);
      expect(service.controlHistory({ id: initial.id })).toMatchObject({
        controls: [
          {
            key: request.key,
            revision: request.expectedRevision,
            receipt: { state: "acknowledged" },
          },
        ],
        nextAfter: null,
      });
      expect(left.source.cancel).toHaveBeenCalledTimes(2);
      expect(right.source.cancel).not.toHaveBeenCalled();
      expect(
        await service.wait({
          id: initial.id,
          condition: "settled",
          timeoutMs: 10,
        }),
      ).toMatchObject({
        timedOut: true,
        operation: { phase: "running", settled: false },
      });
      Object.assign(left.snapshot, {
        phase: "cancelled",
        ownerState: "cancelled",
        settled: true,
        result: "available",
      });
      expect(
        await service.wait({
          id: initial.id,
          condition: "settled",
          timeoutMs: 500,
        }),
      ).toMatchObject({
        timedOut: false,
        operation: {
          phase: "cancelled",
          cancellation: { state: "acknowledged" },
        },
      });
      expect(await service.result({ id: initial.id })).toMatchObject({
        result: { exact: "same-id" },
      });
      // A delayed running observation cannot replace an accepted terminal outcome.
      left.snapshot.phase = "running";
      left.snapshot.settled = false;
      expect(await service.inspect(initial.id)).toMatchObject({
        phase: "cancelled",
        settled: true,
      });
      left.state.unavailable = true;
      expect(await service.result({ id: initial.id })).toMatchObject({
        retained: true,
        result: { exact: "same-id" },
        operation: {
          phase: "cancelled",
          availability: { state: "unavailable", code: "runner_connection" },
        },
      });
      const events = service.events({ id: initial.id }).events;
      expect(
        events
          .filter((event) => event.type === "cancellation")
          .map((event) => event.operation.cancellation?.state),
      ).toEqual(["requested", "uncertain", "acknowledged"]);
    } finally {
      service.close();
      outsider.close();
    }
  });
});

it("upgrades an existing owner journal and retains its exact bindings", async () => {
  await disposable(async (directory) => {
    const identity = {
      scope: "previous",
      kind: "workflow",
      key: "first-submit",
    };
    const route = {
      owner: "runner",
      route: "runner:original",
      ownerKey: "external-key",
    };
    const original = new OperationJournal(directory);
    const pending = original.admit(identity, route, { digest: "same-intent" });
    const bound = original.bind(
      identity,
      route,
      route.ownerKey,
      "previous-job",
    );
    const budget = original.openRunAdmission(bound);
    original.bindRunDecision(bound, budget.key, "original-run");
    original.close();

    const previous = openPrivateDatabase(directory, "operations.sqlite3");
    previous.exec(`DROP TRIGGER operations_operation_insert;
      DROP TRIGGER operations_operation_update;
      DROP TABLE operation_feed;
      DROP TABLE operation_control_approvals;
      DROP TABLE operation_incident_controls;
      DROP TABLE operation_incident_notices;
      DROP TABLE runner_incident_sources;
      DROP TABLE operation_automation_origins;
      ALTER TABLE operation_run_admissions DROP COLUMN usage_estimate;
      ALTER TABLE operation_run_admissions DROP COLUMN runner_authority;
      ALTER TABLE operation_run_admissions DROP COLUMN runner_budget_operation;
      ALTER TABLE operation_run_admissions DROP COLUMN metering_binding;
      ALTER TABLE operation_run_admissions DROP COLUMN queue_ticket;
      PRAGMA user_version = 4;`);
    previous.close();

    const reopened = new OperationJournal(directory);
    try {
      expect(
        reopened.admit(identity, route, { digest: "same-intent" }),
      ).toEqual(bound);
      expect(reopened.runAdmission(bound)).toMatchObject({
        key: budget.key,
        decisionId: "original-run",
        runnerAuthority: null,
        budgetOperation: null,
        meteringBinding: null,
        queueTicket: null,
      });
      reopened.rememberControlApproval(bound, "first-response", "approval-1");
      reopened.rememberControlApproval(bound, "first-response", "approval-2");
      expect(reopened.controlApproval(bound, "first-response")).toBe(
        "approval-1",
      );
      reopened.rememberControlApproval(
        bound,
        "first-response",
        "approval-3",
        "approval-1",
      );
      reopened.rememberControlApproval(
        bound,
        "first-response",
        "approval-4",
        "approval-1",
      );
      expect(reopened.controlApproval(bound, "first-response")).toBe(
        "approval-3",
      );
      expect(
        reopened.controlApproval(bound, "different-response"),
      ).toBeUndefined();
      expect(() =>
        reopened.admit(identity, route, { digest: "changed-intent" }),
      ).toThrow(expect.objectContaining({ code: "conflict" }));
      expect(reopened.automationOrigin(bound.id)).toBeUndefined();
      const scheduleId = randomUUID();
      const origin = {
        scope: identity.scope,
        scheduleId,
        occurrenceId: randomUUID(),
        revision: 1,
        lineage: [scheduleId],
      };
      reopened.admit(identity, route, {
        digest: "same-intent",
        automationOrigin: origin,
      });
      expect(reopened.automationOrigin(bound.id)).toEqual(origin);
      expect(() =>
        reopened.admit(identity, route, {
          digest: "same-intent",
          automationOrigin: { ...origin, occurrenceId: randomUUID() },
        }),
      ).toThrow(expect.objectContaining({ code: "conflict" }));
      const [change] = reopened.changes(
        identity.scope,
        identity.kind,
        route,
        0,
        10,
      );
      expect(change?.key).toBe(identity.key);
      expect(JSON.parse(change?.evidence ?? "{}")).toMatchObject({
        operationId: pending.id,
        ownerKey: route.ownerKey,
        jobId: "previous-job",
      });
      expect(
        reopened.changes("another-scope", identity.kind, route, 0, 10),
      ).toEqual([]);
      expect(
        reopened.changes(
          identity.scope,
          identity.kind,
          route,
          change?.sequence ?? 0,
          10,
        ),
      ).toEqual([]);
    } finally {
      reopened.close();
    }
  });
});

it("exposes only a pending owner's review ID on direct reads", async () => {
  await disposable(async (directory) => {
    const fixture = owner();
    Object.assign(fixture.snapshot, {
      phase: "completed",
      settled: true,
      result: "available",
    });
    const approvalId = randomUUID();
    const fail = (field: "decision" | "details", id: string) => {
      throw Object.assign(new Error("private message"), {
        code: "policy_approval_required",
        [field]: { approval_id: id, diagnostic: "private context" },
      });
    };
    fixture.source.result = () => fail("decision", approvalId);
    fixture.source.events = async () => fail("details", approvalId);
    const service = new OperationManagement({
      directory,
      scope: "reviews",
      sources: [fixture.source],
    });
    try {
      const [view] = service.list().operations;
      if (!view) throw new Error("Missing operation.");
      const query = { id: view.id };
      const availability = {
        state: "unavailable",
        code: "policy_approval_required",
        approvalId,
      };
      const result = await service.result(query);
      expect(result).toMatchObject({ availability, result: null });
      const events = await service.ownerEvents(query);
      expect(events).toMatchObject({ availability, page: null });
      fixture.source.observe = async () => fail("details", approvalId);
      const inspected = await service.inspect(view.id);
      expect(inspected.availability).toEqual(availability);
      expect(JSON.stringify([inspected, result, events])).not.toContain(
        "private",
      );
      expect(JSON.stringify([service.list(), service.events()])).not.toContain(
        approvalId,
      );
      fixture.source.observe = async () =>
        fail("details", "private invalid ID");
      expect((await service.inspect(view.id)).availability).toEqual({
        state: "unavailable",
        code: "policy_approval_required",
      });
    } finally {
      service.close();
    }
  });
});

it("discards pre-upgrade cached results when a live read is required", async () => {
  await disposable(async (directory) => {
    const fixture = owner();
    const options = { directory, scope: "upgrade", sources: [fixture.source] };
    Object.assign(fixture.snapshot, {
      phase: "completed",
      settled: true,
      result: "available",
    });
    let service = new OperationManagement(options);
    try {
      const [row] = service.list().operations;
      if (!row) throw new Error("Missing operation.");
      const query = { id: row.id };
      await service.result(query);
      fixture.state.unavailable = true;
      expect(await service.result(query)).toMatchObject({
        retained: true,
        result: fixture.state.result,
      });
      service.close();
      fixture.source.requiresLiveResult = true;
      service = new OperationManagement(options);
      expect(await service.result(query)).toMatchObject({
        retained: false,
        result: null,
      });
      fixture.state.unavailable = false;
      expect(await service.result(query)).toMatchObject({
        result: fixture.state.result,
      });
      service.close();
      fixture.state.unavailable = true;
      fixture.source.requiresLiveResult = false;
      service = new OperationManagement(options);
      expect(await service.result(query)).toMatchObject({
        retained: false,
        result: null,
      });
    } finally {
      service.close();
    }
  });
});

it("does not reuse an operation result after a refused or inconsistent read", async () => {
  await disposable(async (directory) => {
    const fixture = owner();
    Object.assign(fixture.snapshot, {
      phase: "completed",
      settled: true,
      result: "available",
    });
    const options = {
      directory,
      scope: "result-access",
      sources: [fixture.source],
    };
    let service = new OperationManagement(options);
    try {
      const selected = service.list().operations[0];
      if (!selected) throw new Error("Expected an operation.");
      const query = { id: selected.id };
      const read = fixture.source.result;
      for (const code of [
        "policy_denied",
        "policy_approval_required",
        "policy_unavailable",
        "owner_conflict",
        "not_found",
      ]) {
        fixture.source.result = read;
        expect(await service.result(query)).toMatchObject({
          result: fixture.state.result,
        });
        fixture.source.result = () => {
          throw new OperationViewError(code, "No current release.");
        };
        expect(await service.result(query)).toMatchObject({
          result: null,
          availability: { state: "unavailable", code },
        });
        service.close();
        service = new OperationManagement(options);
        fixture.state.unavailable = true;
        fixture.source.result = read;
        expect(await service.result(query)).toMatchObject({ result: null });
        fixture.state.unavailable = false;
      }
    } finally {
      service.close();
    }
  });
});

it("keeps a recoverable Runner outcome distinct from a confirmed final result", async () => {
  await disposable(async (directory) => {
    const fixture = owner();
    const service = new OperationManagement({
      directory,
      scope: "reconciliation",
      sources: [fixture.source],
    });
    try {
      const selected = service.list().operations[0];
      if (!selected) throw new Error("Expected a Runner submission.");
      expect(operationView.parse(selected)).toEqual(selected);
      expect(operationViewJsonSchema()).toMatchObject({
        properties: { schema: { const: "conductor.operation/v1" } },
      });
      Object.assign(fixture.snapshot, {
        phase: "uncertain",
        ownerState: "uncertain",
        ownerRevision: 1,
        settled: true,
        reconcilable: true,
        result: "available",
      });
      fixture.state.result = { exact: "unresolved" };
      expect(await service.result({ id: selected.id })).toMatchObject({
        operation: { settled: true, reconcilable: true, phase: "uncertain" },
        result: { exact: "unresolved" },
      });
      fixture.state.unavailable = true;
      expect(await service.result({ id: selected.id })).toMatchObject({
        retained: true,
        result: { exact: "unresolved" },
      });
      fixture.state.unavailable = false;
      const source = operationEventSource(service);
      const subscription = source.validate({
        kind: "conductor-operation",
        reference: selected.id,
      });
      const delivered = await source.observe(subscription, null);
      Object.assign(fixture.snapshot, {
        phase: "completed",
        ownerState: "completed",
        ownerRevision: 2,
        reconcilable: undefined,
      });
      fixture.state.result = { exact: "confirmed" };
      expect(
        await source.observe(subscription, delivered.checkpoint),
      ).toMatchObject({
        events: [{ data: { phase: "completed" } }],
      });
      expect(await service.result({ id: selected.id })).toMatchObject({
        operation: { settled: true, phase: "completed" },
        result: { exact: "confirmed" },
      });
      fixture.state.unavailable = true;
      expect(await service.result({ id: selected.id })).toMatchObject({
        retained: true,
        result: { exact: "confirmed" },
      });
    } finally {
      service.close();
    }
  });
});

it(
  "preserves replay order and bounded retention across repeated imports and reopen",
  async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.boolean(), { minLength: 2, maxLength: 16 }),
        async (reopen) => {
          await disposable(async (directory) => {
            const fixture = owner();
            const options = {
              directory,
              scope: "project:replay",
              sources: [fixture.source],
              retention: 3,
            };
            let service = new OperationManagement(options);
            try {
              for (const [index, reset] of reopen.entries()) {
                if (reset) {
                  service.close();
                  service = new OperationManagement(options);
                }
                fixture.feed.push({
                  cursor: index + 2,
                  snapshot: {
                    ...fixture.snapshot,
                    ownerState: `progress-${index}`,
                  },
                });
                service.list();
                service.synchronize();
              }
              const page = service.events({ after: 0, limit: 2 });
              const tail = service.events({ after: page.nextAfter }).events;
              const sequences = [...page.events, ...tail].map(
                ({ sequence }) => sequence,
              );
              expect(sequences).toEqual(
                [...new Set(sequences)].sort((left, right) => left - right),
              );
              expect(sequences).toHaveLength(3);
              expect(tail.at(-1)?.operation.ownerState).toBe(
                `progress-${reopen.length - 1}`,
              );
              if (reopen.length > 2) expect(page.gap?.reason).toBe("retention");
              expect(service.list().operations).toHaveLength(1);
            } finally {
              service.close();
            }
          });
        },
      ),
      { numRuns: 12 },
    );
  },
  process.platform === "win32" ? 90_000 : 5_000,
);

it("feeds retained operation events into Automation once across scheduler reopen", async () => {
  await disposable(async (directory) => {
    const fixture = owner();
    const operations = new OperationManagement({
      directory,
      scope: "project:lifecycle",
      sources: [fixture.source],
    });
    const [recorded] = operations.list().operations;
    if (!recorded) throw new Error("Expected a recorded operation.");
    let now = 1000;
    const target: AutomationTarget = {
      validate: (spec) => ({ ...spec, route: "target:fixture" }),
      inspect: async () => ({ state: "absent" }),
      admit: vi.fn(async () => ({
        state: "settled",
        receipt: { admitted: true },
      })),
    };
    const options = {
      directory,
      scope: "project:schedule",
      now: () => now,
      pollMs: 1,
      sources: { "conductor-operation": operationEventSource(operations) },
      targets: { fixture: target },
    };
    let automation = new AutomationService(options);
    try {
      const schedule = automation.create({
        key: "on-settlement",
        target: { kind: "fixture", reference: "trigger" },
        event: {
          source: { kind: "conductor-operation", reference: recorded.id },
          where: [{ op: "equals", path: ["phase"], value: "completed" }],
        },
      });
      expect(await automation.tick()).toBe(0);
      Object.assign(fixture.snapshot, {
        phase: "completed",
        ownerState: "completed",
        settled: true,
        result: "available",
      });
      now++;
      expect(await automation.tick()).toBe(1);
      automation.close();
      automation = new AutomationService(options);
      now++;
      expect(await automation.tick()).toBe(0);
      expect(target.admit).toHaveBeenCalledTimes(1);
      expect(
        automation.inspect(schedule.id)?.occurrences.map(({ state }) => state),
      ).toEqual(["skipped", "admitted"]);
    } finally {
      automation.close();
      operations.close();
    }
  });
});

it("forgets settled incident evidence while preserving uncertain receipt recovery", async () => {
  await disposable(async (directory) => {
    const journal = new OperationJournal(directory);
    const db = openPrivateDatabase(directory, "operations.sqlite3");
    try {
      const operation = journal.admit(
        { scope: "suite", kind: "workflow", key: "workflow" },
        { owner: "runner", route: "runner", ownerKey: "owner-key" },
        { digest: "workflow-digest" },
      );
      const open = (key: string) =>
        journal.openIncidentNotice(operation, {
          key,
          incidentId: key,
          runDecisionId: "run",
          route: "mailbox",
          content: "private evidence",
        });
      const read = (key: string) =>
        db
          .prepare(
            "SELECT state, content, receipt_id FROM operation_incident_notices WHERE notice_key=?",
          )
          .get(key);
      for (const state of ["denied", "retired"] as const) {
        open(state);
        journal.settleIncidentNotice(state, state);
        open(state);
        expect(read(state)).toEqual({ state, content: "", receipt_id: null });
      }
      open("uncertain");
      expect(journal.startIncidentNotice("uncertain", "grant")).toBe(true);
      journal.settleIncidentNotice("uncertain", "retired");
      expect(read("uncertain")).toMatchObject({
        state: "checking_receipt",
        content: "private evidence",
      });
      journal.settleIncidentNotice("uncertain", { receiptId: 42 });
      open("uncertain");
      journal.settleIncidentNotice("uncertain", { receiptId: 43 });
      expect(read("uncertain")).toEqual({
        state: "delivered",
        content: "",
        receipt_id: 42,
      });
    } finally {
      db.close();
      journal.close();
    }
  });
});
