import { execFile } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, it } from "vitest";
import { OperationJournal } from "../packages/core/operations/dist/index.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const execute = promisify(execFile);

it.skipIf(!sentinelPython)(
  "rechecks both authorities and the exact workflow admission before cross-scope release",
  async () => {
    const python = sentinelPython;
    if (!python) throw new Error("Configure a Sentinel interpreter.");
    const root = await mkdtemp(join(tmpdir(), "cross-scope-ops-"));
    const marker = join(root, "expire-disclosure");
    const credentialMarker = join(root, "rotate-source");
    const sentinel = await startSentinel(root, undefined, {
      clock: {
        before: "2026-12-16T00:00:00Z",
        after: "2026-12-16T00:02:00Z",
        marker,
        credentialMarker,
      },
    });
    const journal = new OperationJournal(root);
    const reader = {
      scope: "workspace:reader",
      project: "fixture-project",
      actor: "fixture-actor",
    };
    const source = {
      scope: "workspace:source",
      project: "source-project",
      actor: "source-inspector",
    };
    const owner = { owner: "runner", route: "runner:source" };
    const identity = {
      scope: source.scope,
      kind: "workflow",
      key: "private-submission-key",
    };
    const claim = journal.admit(identity, owner, { digest: "private-intent" });
    const operation = journal.bind(
      identity,
      owner,
      claim.ownerKey,
      "private-runner-job",
    );
    const query = {
      operationId: operation.id,
      sourceScope: source.scope,
      route: owner.route,
      view: "workflow_admission_metadata",
    };
    const descriptor = {
      operationId: query.operationId,
      route: query.route,
      view: query.view,
      reader,
      source,
      sourceDirectory: root,
    };
    const evaluations: {
      operation: string;
      project_id: string;
      actor_id: string;
      context: object;
    }[] = [];
    let race = false;
    let afterSourceDecision: (() => Promise<void>) | undefined;
    let proxyFailure: unknown;
    const proxy = createServer((incoming, outgoing) => {
      void (async () => {
        const buffers: Buffer[] = [];
        for await (const chunk of incoming) buffers.push(Buffer.from(chunk));
        const body = Buffer.concat(buffers).toString("utf8");
        const request = body ? JSON.parse(body).request : undefined;
        if (request) evaluations.push(request);
        const response = await fetch(
          new URL(incoming.url ?? "/", sentinel.url),
          {
            method: incoming.method,
            headers: {
              authorization: incoming.headers.authorization ?? "",
              "content-type": "application/json",
            },
            body: body || undefined,
          },
        );
        const payload = await response.text();
        if (request?.operation === "operations.cross_scope_inspect") {
          if (afterSourceDecision && JSON.parse(payload).effect === "ALLOW") {
            const run = afterSourceDecision;
            afterSourceDecision = undefined;
            await run();
          }
          if (race) {
            journal.requestCancellation(identity, owner);
            race = false;
          }
        }
        outgoing.writeHead(response.status, {
          "content-type": "application/json",
        });
        outgoing.end(payload);
      })().catch((error) => {
        proxyFailure ??= error;
        outgoing.destroy();
      });
    });
    proxy.listen(0, "127.0.0.1");
    await once(proxy, "listening");
    try {
      const { stdout } = await execute(python, [
        "-c",
        `import json, sys
from sentinel import Sentinel, storage
storage.credential_now = lambda: "2026-12-16T00:00:00.000000+00:00"
local = Sentinel(sys.argv[1])
client = local.issue_credential(sys.argv[2], sys.argv[3], 'client')
successor = local.rotate_credential(client['id'], at="2026-12-16T00:02:00Z")
reviewer = local.issue_credential(sys.argv[2], 'source-reviewer', 'operator')
local.register_service({
    'schema_version': 1, 'project_id': sys.argv[2], 'service_id': 'metadata-only',
    'role': 'operator', 'actor_id': 'metadata-issuer',
    'api_operations': ['createWorkflowDisclosureGrant'],
    'owners': [{'scope': sys.argv[6], 'route': sys.argv[7],
                'operations': ['operations.cross_scope_inspect']}],
}, operator_id='fixture-admin')
issuer = local.issue_credential(sys.argv[2], 'metadata-issuer', 'operator', service_id='metadata-only')
reader = local.issue_credential(sys.argv[4], sys.argv[5], 'client')
print(json.dumps({'token': client['token'], 'nextToken': successor['token'],
                  'reviewer': reviewer['token'], 'issuer': issuer, 'reader': reader}))`,
        join(root, "sentinel.sqlite3"),
        source.project,
        source.actor,
        reader.project,
        reader.actor,
        source.scope,
        owner.route,
      ]);
      const {
        token,
        nextToken,
        reviewer,
        issuer,
        reader: alternateReader,
      } = JSON.parse(stdout);
      const grants = `${sentinel.url}/v1/workflow-disclosure-grants`;
      const operator = (path: string, payload?: unknown, auth = reviewer) =>
        fetch(`${grants}${path}`, {
          method: payload === undefined ? "GET" : "POST",
          headers: {
            authorization: `Bearer ${auth}`,
            "content-type": "application/json",
          },
          body: payload === undefined ? undefined : JSON.stringify(payload),
        });
      const provision = (
        grantKey: string,
        expiration = "2026-12-16T01:00:00Z",
      ) => ({
        grant_key: grantKey,
        reader,
        source,
        operation_id: operation.id,
        owner_route: owner.route,
        expires_at: expiration,
      });
      const issue = async (spec: ReturnType<typeof provision>) => {
        const response = await operator("", spec);
        expect(response.status).toBe(200);
        const issued = await response.json();
        expect(issued).toMatchObject({
          status: "active",
          id: expect.any(String),
        });
        return issued as { id: string };
      };
      const normal = await issue(provision("exact-workflow-review"));
      const reviewedGrant = await issue(provision("reviewed-workflow"));
      const rejectedGrant = await issue(provision("rejected-workflow"));
      const expiring = await issue(
        provision("expiring-workflow", "2026-12-16T00:01:00Z"),
      );
      expect(await issue(provision("exact-workflow-review"))).toEqual(normal);
      expect(
        (
          await operator("", {
            ...provision("exact-workflow-review"),
            owner_route: "runner:other",
          })
        ).status,
      ).toBe(409);
      expect(
        (await operator("", provision("outside-source"), sentinel.operator))
          .status,
      ).toBe(403);
      expect(
        (await operator(`/${normal.id}`, undefined, sentinel.operator)).status,
      ).toBe(404);
      const grant = { ...descriptor, grantId: normal.id };
      const publish = (policies: unknown[], generation = 0) =>
        execute(python, [
          "-c",
          `import json, sys
from sentinel import Sentinel
local = Sentinel(sys.argv[1])
for policy in json.loads(sys.argv[2]):
    draft = local.save_draft(policy, expected_generation=int(sys.argv[3]))
    local.publish(policy['id'], expected_generation=draft['draft_generation'])`,
          join(root, "sentinel.sqlite3"),
          JSON.stringify(policies),
          String(generation),
        ]);
      const readerPolicy = {
        schema_version: 1,
        id: "reader-cross-scope-policy",
        scope: { type: "project", id: reader.project },
        operation: "operations.cross_scope_request",
        rules: [
          {
            id: "reader-metadata",
            effect: "ALLOW",
            reason: "Permit the exact reader scope query.",
            when: {
              all: [
                {
                  field: "context.conductor_scope",
                  op: "eq",
                  value: reader.scope,
                },
                { field: "context.view", op: "eq", value: query.view },
              ],
            },
          },
          {
            id: "review-reader-access",
            effect: "REQUIRE_APPROVAL",
            independent_reviewer: true,
            reason: "Require a separate reader project review.",
            when: {
              field: "context.grant_id",
              op: "in",
              value: [reviewedGrant.id, rejectedGrant.id],
            },
          },
        ],
      };
      await publish([
        readerPolicy,
        {
          schema_version: 1,
          id: "source-cross-scope-policy",
          scope: { type: "project", id: source.project },
          operation: "operations.cross_scope_inspect",
          rules: [
            {
              id: "classified-metadata",
              effect: "ALLOW",
              reason: "Disclose one approved metadata revision.",
              when: {
                all: [
                  { field: "resource_id", op: "eq", value: operation.id },
                  {
                    field: "context.owner_route",
                    op: "eq",
                    value: owner.route,
                  },
                  {
                    field: "context.conductor_scope",
                    op: "eq",
                    value: source.scope,
                  },
                  {
                    field: "context.reader_scope",
                    op: "eq",
                    value: reader.scope,
                  },
                  {
                    field: "context.source_revision",
                    op: "eq",
                    value: operation.revision,
                  },
                  {
                    field: "context.data_classification",
                    op: "eq",
                    value: "retained_workflow_admission_metadata",
                  },
                ],
              },
            },
            {
              id: "review-source-content",
              effect: "REQUIRE_APPROVAL",
              independent_reviewer: true,
              reason: "This cross-scope grant requires source operator review.",
              when: {
                field: "context.grant_id",
                op: "eq",
                value: reviewedGrant.id,
              },
            },
          ],
        },
      ]);
      const cli = fileURLToPath(
        new URL(
          "../packages/orchestration/operation-management/dist/cli.js",
          import.meta.url,
        ),
      );
      const url = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
      const readEnv = (settings: Record<string, string> = {}) => ({
        CONDUCTOR_OPERATIONS_SCOPE: reader.scope,
        CONDUCTOR_OPERATIONS_CROSS_SCOPE_GRANT: JSON.stringify(grant),
        CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_TOKEN: token,
        CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_NEXT_TOKEN: nextToken,
        CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_APPROVAL_ID: "",
        CONDUCTOR_SENTINEL_URL: url,
        CONDUCTOR_SENTINEL_PROJECT: reader.project,
        CONDUCTOR_SENTINEL_ACTOR: reader.actor,
        CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
        CONDUCTOR_SENTINEL_MODE: "enforce",
        ...settings,
      });
      const read = (input: unknown, settings: Record<string, string> = {}) => {
        const child = execute(process.execPath, [cli, "inspect-cross-scope"], {
          env: { ...process.env, ...readEnv(settings) },
          timeout: process.platform === "win32" ? 30_000 : 10_000,
        });
        child.child.stdin?.end(JSON.stringify(input));
        return child.then(({ stdout }) => JSON.parse(stdout));
      };
      const useMcp = async <T>(
        settings: Record<string, string>,
        fn: (client: Client) => Promise<T>,
      ) => {
        const client = new Client({
          name: "cross-scope-fixture",
          version: "1.0.0",
        });
        try {
          await client.connect(
            new StdioClientTransport({
              command: process.execPath,
              args: [
                fileURLToPath(
                  new URL(
                    "../packages/mcps/dist/orchestration.js",
                    import.meta.url,
                  ),
                ),
              ],
              env: { ...readEnv(settings), CONDUCTOR_MCP_GROUPS: "operations" },
            }),
          );
          return await fn(client);
        } finally {
          await client.close();
        }
      };

      await expect(
        read({ ...query, sourceScope: "workspace:other" }),
      ).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("not_found"),
      });
      await expect(
        read({ ...query, after: 0, limit: 1 }),
      ).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("validation"),
      });
      await expect(
        read(query, { CONDUCTOR_OPERATIONS_SCOPE: "workspace:other" }),
      ).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("not_found"),
      });
      expect(evaluations).toHaveLength(0);

      expect(await read(query)).toEqual({
        schema: "conductor.workflow-admission-metadata/v1",
        ...query,
        revision: operation.revision,
        ownerBound: true,
        cancellationRequested: false,
      });
      expect(evaluations).toMatchObject([
        {
          operation: "operations.cross_scope_request",
          project_id: reader.project,
          actor_id: reader.actor,
          context: { conductor_scope: reader.scope },
        },
        {
          operation: "operations.cross_scope_inspect",
          project_id: source.project,
          actor_id: source.actor,
          context: {
            conductor_scope: source.scope,
            source_revision: operation.revision,
          },
        },
      ]);
      expect(JSON.stringify(evaluations)).not.toContain("private-");

      const useGrant = (id: string) => ({
        CONDUCTOR_OPERATIONS_CROSS_SCOPE_GRANT: JSON.stringify({
          ...descriptor,
          grantId: id,
        }),
      });
      const reviewGrant = useGrant(reviewedGrant.id);
      const readerPending = await read(query, reviewGrant).catch(
        (error) => error,
      );
      expect(readerPending).toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("policy_approval_required"),
      });
      const review = async (
        id: string,
        token: string,
        resolution: "approved" | "rejected",
      ) => {
        const reviewed = await fetch(
          `${sentinel.url}/v1/approvals/${id}/review`,
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${token}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({ resolution }),
          },
        );
        expect(reviewed.status).toBe(200);
      };
      const readerApproval = JSON.parse(readerPending.stderr).approvalId;
      await review(readerApproval, sentinel.operator, "approved");
      const toolName = "inspect_cross_scope_workflow_admission";
      const request = { name: toolName, arguments: query };
      const approvalId = await useMcp(reviewGrant, async (client) => {
        expect(
          (await client.listTools()).tools.map(({ name }) => name),
        ).toEqual([toolName]);
        const calls = evaluations.length;
        expect(
          await client.callTool({
            name: toolName,
            arguments: { ...query, sourceDirectory: root },
          }),
        ).toMatchObject({ isError: true });
        expect(evaluations).toHaveLength(calls);
        const pending = await client.callTool(request);
        expect(pending).toMatchObject({
          isError: true,
          structuredContent: {
            code: "policy_approval_required",
            approvalId: expect.any(String),
          },
        });
        const content = pending.structuredContent;
        if (
          !content ||
          typeof content !== "object" ||
          !("approvalId" in content) ||
          typeof content.approvalId !== "string"
        ) {
          throw new Error("Missing source approval ID");
        }
        expect(content.approvalId).not.toBe(readerApproval);
        expect(await client.callTool(request)).toMatchObject({
          structuredContent: { approvalId: content.approvalId },
        });
        return content.approvalId;
      });
      await review(approvalId, reviewer, "approved");
      expect(
        await useMcp(reviewGrant, (client) => client.callTool(request)),
      ).toMatchObject({
        structuredContent: {
          operationId: operation.id,
          revision: operation.revision,
        },
      });
      const approvedSettings = {
        ...reviewGrant,
        CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_APPROVAL_ID: approvalId,
      };
      for (let attempt = 0; attempt < 2; attempt++)
        expect(await read(query, approvedSettings)).toMatchObject({
          operationId: operation.id,
          revision: operation.revision,
        });
      expect(
        await (await operator(`/${reviewedGrant.id}/revoke`, {})).json(),
      ).toMatchObject({ status: "revoked" });
      await expect(read(query, approvedSettings)).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("policy_denied"),
      });
      expect(
        await useMcp(reviewGrant, (client) => client.callTool(request)),
      ).toMatchObject({
        isError: true,
        structuredContent: { code: "policy_denied" },
      });
      const deniedGrant = useGrant(rejectedGrant.id);
      const rejected = await read(query, deniedGrant).catch((error) => error);
      expect(rejected.stderr).toContain("policy_approval_required");
      await review(
        JSON.parse(rejected.stderr).approvalId,
        sentinel.operator,
        "rejected",
      );
      expect(
        await useMcp(deniedGrant, (client) => client.callTool(request)),
      ).toMatchObject({
        isError: true,
        structuredContent: { code: "policy_denied" },
      });
      const replacement = await issue(provision("reissued-workflow"));
      await expect(
        read(query, {
          ...useGrant(replacement.id),
          CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_APPROVAL_ID: approvalId,
        }),
      ).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("policy_denied"),
      });
      expect(await read(query, useGrant(replacement.id))).toMatchObject({
        operationId: operation.id,
      });

      const otherRoute = "runner:other";
      await expect(
        read(
          { ...query, route: otherRoute },
          {
            CONDUCTOR_OPERATIONS_CROSS_SCOPE_GRANT: JSON.stringify({
              ...grant,
              route: otherRoute,
            }),
          },
        ),
      ).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("policy_denied"),
      });
      await expect(
        read(query, {
          CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_TOKEN: sentinel.client,
        }),
      ).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("configuration"),
      });

      await expect(
        read(query, {
          CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_NEXT_TOKEN: sentinel.client,
        }),
      ).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("configuration"),
      });
      const bounded = await operator(
        "",
        provision("retire-issuer-before-release"),
        issuer.token,
      );
      expect(bounded.status).toBe(200);
      const { id: boundedId } = await bounded.json();
      afterSourceDecision = async () => {
        await execute(python, [
          "-c",
          "import sys; from sentinel import Sentinel; Sentinel(sys.argv[1]).retire_service(sys.argv[2], 'metadata-only', operator_id='fixture-admin')",
          join(root, "sentinel.sqlite3"),
          source.project,
        ]);
      };
      await expect(read(query, useGrant(boundedId))).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("policy_denied"),
      });
      expect(await (await operator(`/${boundedId}`)).json()).toMatchObject({
        status: "inactive",
      });

      const revocable = await issue(provision("revoke-before-release"));
      afterSourceDecision = async () => {
        expect((await operator(`/${revocable.id}/revoke`, {})).status).toBe(
          200,
        );
      };
      await expect(read(query, useGrant(revocable.id))).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("policy_denied"),
      });
      // Cut over while the source decision still refers to the old credential.
      // Its successor has to request fresh authority for the same snapshot.
      afterSourceDecision = () => writeFile(credentialMarker, "rotate");
      await expect(read(query)).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("policy_denied"),
      });
      expect(await read(query)).toMatchObject({ operationId: operation.id });
      afterSourceDecision = () => writeFile(marker, "expire");
      await expect(read(query, useGrant(expiring.id))).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("policy_denied"),
      });
      expect(await (await operator(`/${expiring.id}`)).json()).toMatchObject({
        status: "expired",
      });

      afterSourceDecision = async () => {
        await execute(python, [
          "-c",
          "import sys; from sentinel import Sentinel; Sentinel(sys.argv[1]).revoke_credential(sys.argv[2])",
          join(root, "sentinel.sqlite3"),
          alternateReader.id,
        ]);
      };
      await expect(
        read(query, { CONDUCTOR_SENTINEL_TOKEN: alternateReader.token }),
      ).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("policy_denied"),
      });

      afterSourceDecision = async () => {
        await publish(
          [
            {
              ...readerPolicy,
              rules: [
                {
                  ...readerPolicy.rules[0],
                  effect: "DENY",
                  reason: "Hold workflow disclosures.",
                },
              ],
            },
          ],
          1,
        );
      };
      await expect(read(query)).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("policy_denied"),
      });
      await publish([readerPolicy], 2);
      expect(await read(query)).toMatchObject({ operationId: operation.id });

      race = true;
      await expect(read(query)).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("source_changed"),
      });
      await expect(read(query)).rejects.toMatchObject({
        stdout: "",
        stderr: expect.stringContaining("policy_denied"),
      });
      if (proxyFailure) throw proxyFailure;
    } catch (error) {
      throw proxyFailure ?? error;
    } finally {
      await new Promise<void>((resolve) => proxy.close(() => resolve()));
      journal.close();
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  process.platform === "win32" ? 300_000 : 45_000,
);
