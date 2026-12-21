import { execFileSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, test } from "vitest";
import {
  type GovernedOperation,
  SentinelPolicy,
} from "../packages/core/operations/dist/sentinel.js";
import {
  carrierNoticeRoute,
  openCarrierIncidentNotices,
} from "../packages/orchestration/workflows/dist/carrier-incident-notices.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

test.skipIf(!sentinelPython)(
  "checks each notice credential use before Carrier sees a request",
  async () => {
    if (!sentinelPython) throw new Error("Configure the Sentinel interpreter.");
    const directory = await mkdtemp(join(tmpdir(), "notice-credential-"));
    const token = randomUUID();
    const delivery = {
      key: "budget-threshold-fixture",
      content: "private budget details",
    };
    const requests: string[] = [];
    const server = createServer(async (request, response) => {
      requests.push(request.method ?? "");
      if (request.headers.authorization !== `Bearer ${token}`) {
        response.writeHead(401).end();
        return;
      }
      const receipt = {
        id: 7,
        sender: "budget-notifier",
        recipient: "finance-operator",
        message_id: delivery.key,
      };
      if (request.method === "GET") {
        response.end(
          JSON.stringify({
            ...receipt,
            content_sha256: createHash("sha256")
              .update(delivery.content)
              .digest("hex"),
          }),
        );
        return;
      }
      let body = "";
      for await (const chunk of request) body += chunk;
      const message = JSON.parse(body);
      response.end(JSON.stringify({ ...receipt, content: message.content }));
    });
    let sentinel: Awaited<ReturnType<typeof startSentinel>> | undefined;
    try {
      server.listen(0, "127.0.0.1");
      await once(server, "listening");
      const address = server.address();
      if (!address || typeof address === "string")
        throw new Error("Expected TCP");
      const url = `http://127.0.0.1:${address.port}`;
      sentinel = await startSentinel(directory);
      execFileSync(sentinelPython, [
        "-B",
        "-c",
        `
import json, sys
from importlib.resources import files
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = json.loads(files("sentinel").joinpath("examples", "workflow-carrier-credential.json").read_text())
policy["scope"]["id"] = "fixture-project"
for rule in policy["rules"]:
    for condition in rule["when"]["all"]:
        if condition["field"] == "context.carrier_origin":
            condition["value"] = sys.argv[2]
        if condition["field"] == "actor_id":
            condition["value"] = "fixture-actor"
draft = s.save_draft(policy, expected_generation=0)
s.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
        join(directory, "sentinel.sqlite3"),
        url,
      ]);
      const client = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      });
      const decisions: GovernedOperation[] = [];
      const authority = {
        scope: "sample-scope",
        policy: {
          enforcementIdentity: client.enforcementIdentity,
          async authorize(input: GovernedOperation) {
            decisions.push(input);
            return client.authorize(input);
          },
        },
      };
      const file = join(directory, "mailbox.json");
      await writeFile(
        file,
        JSON.stringify({ address: "budget-notifier", token }),
        { mode: 0o600 },
      );
      const prefix = "CONDUCTOR_SENTINEL_BUDGET_CARRIER";
      const env = {
        [`${prefix}_URL`]: url,
        [`${prefix}_CREDENTIALS`]: file,
        [`${prefix}_CREDENTIAL_REF`]: "finance-mailbox",
        [`${prefix}_RECIPIENT`]: "finance-operator",
      };
      expect(() => openCarrierIncidentNotices(env, prefix)).toThrow(
        /enforcement/,
      );
      const owner = openCarrierIncidentNotices(env, prefix, authority);
      if (!owner) throw new Error("Expected notice owner");
      expect(carrierNoticeRoute(env, prefix)).toBe(owner.route);
      for (const changes of [
        { [`${prefix}_RECIPIENT`]: "other" },
        { [`${prefix}_CREDENTIAL_REF`]: "other" },
        { [`${prefix}_URL`]: url.replace("127.0.0.1", "localhost") },
      ]) {
        const other = openCarrierIncidentNotices(
          { ...env, ...changes },
          prefix,
          authority,
        );
        if (!other) throw new Error("Expected alternate owner");
        expect(other.route).not.toBe(owner.route);
        await expect(other.lookup(delivery)).rejects.toMatchObject({
          code: "policy_denied",
        });
        await expect(other.publish(delivery)).rejects.toMatchObject({
          code: "policy_denied",
        });
      }
      await expect(
        owner.publish(delivery, undefined, () => false),
      ).rejects.toThrow(/changed/);
      expect(requests).toEqual([]);
      await expect(
        owner.publish(delivery, "review", async () => true),
      ).resolves.toEqual({ receiptId: 7 });
      await expect(owner.lookup(delivery)).resolves.toBe(7);
      expect(requests).toEqual(["POST", "GET"]);
      expect(
        decisions.slice(-2).map((decision) => decision.context?.credential_use),
      ).toEqual(["send", "delivery_status"]);
      expect(JSON.stringify(decisions)).not.toContain(token);
      expect(JSON.stringify(decisions)).not.toContain(delivery.content);
    } finally {
      server.closeAllConnections();
      server.close();
      await sentinel?.close();
      await rm(directory, { recursive: true, force: true });
    }
  },
  60_000,
);
