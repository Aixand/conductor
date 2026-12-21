import { execFile } from "node:child_process";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { expect, vi } from "vitest";
import { SentinelPolicy } from "../../packages/core/operations/dist/sentinel.js";
import type { ManagerHost } from "../../packages/integrations/manager-suite/dist/index.js";
import { ConversationService } from "../../packages/orchestration/conversation/dist/index.js";

const cli = fileURLToPath(
  new URL(
    "../../packages/orchestration/conversation/dist/cli.js",
    import.meta.url,
  ),
);
const destinationProject = "transferred-project";

function command(
  action: string,
  input: Record<string, string | number>,
  env: NodeJS.ProcessEnv = {},
) {
  return new Promise<string>((resolve, reject) => {
    const child = execFile(
      process.execPath,
      [cli, action],
      {
        env: { ...process.env, ...env },
      },
      (error, output) => (error ? reject(error) : resolve(output)),
    );
    child.stdin?.end(JSON.stringify(input));
  }).then((output) => JSON.parse(output));
}

export async function verifyManagedTurnTransfer(input: {
  root: string;
  sentinel: { url: string; operator: string };
  sentinelAdmin: (
    ...args: string[]
  ) => Promise<{ token: string; draft_generation: number }>;
  owner: ManagerHost;
  source: ConversationService;
  workspace: string;
  stateDirectory: string;
  conversationId: string;
  sourceTurnId: string | null;
  sourceMeter: string;
}) {
  const {
    root,
    sentinel,
    sentinelAdmin,
    owner,
    source,
    workspace,
    stateDirectory,
    conversationId,
    sourceTurnId,
    sourceMeter,
  } = input;
  const operator = {
    CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_TOKEN: sentinel.operator,
  };
  const issue = (role: "operator" | "client" | "meter") =>
    sentinelAdmin(
      "credential",
      "issue",
      "--project",
      destinationProject,
      "--actor",
      `destination-${role}`,
      "--role",
      role,
    );
  const [client, reviewer, meter] = await Promise.all([
    issue("client"),
    issue("operator"),
    issue("meter"),
  ]);
  await sentinelAdmin(
    "budget",
    "tokens",
    "set",
    destinationProject,
    "--tokens",
    "70",
  );
  await sentinelAdmin(
    "budget",
    "admission",
    "set",
    destinationProject,
    "tokens",
    "enforce",
  );
  await sentinelAdmin(
    "budget",
    "cost",
    "set",
    destinationProject,
    "--currency",
    "USD",
    "--amount",
    "0.10",
  );
  await sentinelAdmin(
    "budget",
    "admission",
    "set",
    destinationProject,
    "cost",
    "enforce",
  );
  const publish = async (
    id: string,
    project: string,
    operation: string,
    rule: object,
  ) => {
    const path = join(root, `${id}.json`);
    await writeFile(
      path,
      JSON.stringify({
        schema_version: 1,
        id,
        scope: { type: "project", id: project },
        operation,
        rules: [rule],
      }),
    );
    const draft = await sentinelAdmin("policy", "draft", path);
    await sentinelAdmin(
      "policy",
      "publish",
      id,
      "--expected-generation",
      String(draft.draft_generation),
    );
  };
  await publish(
    "fixture-payer-transfer",
    "fixture-project",
    "conversation.payer_transfer",
    {
      id: "independent-payer-review",
      effect: "REQUIRE_APPROVAL",
      independent_reviewer: true,
      reason: "Review the exact payer change.",
      when: {
        field: "context.destination_project_id",
        op: "eq",
        value: destinationProject,
      },
    },
  );
  await publish(
    "fixture-destination-review",
    destinationProject,
    "conversation.payer_accept",
    {
      id: "independent-incoming-review",
      effect: "REQUIRE_APPROVAL",
      independent_reviewer: true,
      reason: "Review future charges to the receiving project.",
      when: {
        field: "context.source_project_id",
        op: "eq",
        value: "fixture-project",
      },
    },
  );
  await publish(
    "fixture-destination-turn",
    destinationProject,
    "conversation.send",
    {
      id: "allow-exact-metered-turn",
      effect: "ALLOW",
      reason: "Admit a turn funded by the destination project.",
      when: { field: "context.conversation_turn_basis", op: "exists" },
    },
  );
  const guardedStatus = () =>
    command(
      "turn-payer-status",
      { conversationId },
      {
        CONDUCTOR_SENTINEL_CONVERSATION_ACCESS: "1",
      },
    );
  await expect(guardedStatus()).rejects.toMatchObject({ code: 1 });
  await publish(
    "fixture-payer-view",
    "fixture-project",
    "conversation.inspect_turn_payer",
    {
      id: "allow-payer-view",
      effect: "ALLOW",
      reason: "Read the retained payer revision.",
      when: { field: "context.payer_view_revision", op: "exists" },
    },
  );
  expect(await guardedStatus()).toEqual({ payer_revision: 1 });
  expect(await command("turn-payer-status", { conversationId })).toEqual({
    payer_revision: 1,
  });
  const proposed = await command("turn-payer-transfer-propose", {
    conversationId,
    payerRevision: 1,
    destinationProjectId: destinationProject,
    requestKey: "move-payer-once",
    reason: "Move future native turns to the reviewed project.",
  });
  expect(proposed).toMatchObject({ state: "pending", payer_revision: 1 });
  const proposal = {
    transferId: proposed.transfer_id,
    proposalDigest: proposed.proposal_digest,
  };
  const apply = () =>
    command(
      "turn-payer-transfer-apply",
      {
        ...proposal,
        conversationId,
        payerRevision: 1,
      },
      operator,
    );
  await expect(apply()).rejects.toMatchObject({ code: 1 });
  const review = await fetch(
    `${sentinel.url}/v1/approvals/${proposed.approval_id}/review`,
    {
      method: "POST",
      headers: {
        authorization: `Bearer ${sentinel.operator}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({ resolution: "approved" }),
    },
  );
  expect(review.status).toBe(200);
  const accept = () =>
    command("turn-payer-transfer-accept", proposal, {
      CONDUCTOR_SENTINEL_PROJECT: destinationProject,
      CONDUCTOR_SENTINEL_ACTOR: "destination-client",
      CONDUCTOR_SENTINEL_TOKEN: client.token,
      CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_TOKEN: reviewer.token,
    });
  const incoming = await accept();
  expect(incoming).toEqual({
    transfer_id: proposed.transfer_id,
    state: "pending_review",
    approval_id: expect.any(String),
  });
  expect(await accept()).toEqual(incoming);
  await expect(apply()).rejects.toMatchObject({ code: 1 });
  expect(await command("turn-payer-status", { conversationId })).toEqual({
    payer_revision: 1,
  });
  const independent = await sentinelAdmin(
    "credential",
    "issue",
    "--project",
    destinationProject,
    "--actor",
    "destination-reviewer",
    "--role",
    "operator",
  );
  const approval = await fetch(
    `${sentinel.url}/v1/approvals/${incoming.approval_id}/review`,
    {
      method: "POST",
      headers: {
        authorization: `Bearer ${independent.token}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({ resolution: "approved" }),
    },
  );
  expect(approval.status).toBe(200);
  await approval.body?.cancel();
  expect(await accept()).toEqual({
    transfer_id: proposed.transfer_id,
    state: "accepted",
  });
  const applied = await apply();
  expect(applied).toMatchObject({ state: "applied", payer_revision: 2 });
  expect(await apply()).toEqual(applied);

  const message = {
    operationId: "send-after-payer-transfer",
    conversationId,
    text: "metered:destination",
  };
  await expect(source.send(message)).rejects.toMatchObject({
    code: "turn_payer_unavailable",
  });
  const policy = new SentinelPolicy({
    url: sentinel.url,
    project: destinationProject,
    actor: "destination-client",
    token: client.token,
  });
  const destination = await ConversationService.open({
    owner,
    workspace,
    stateDirectory,
    policy,
    turnSpend: {
      policy,
      estimateTokens: 40,
      estimateCost: { currency: "USD", amount: "0.04" },
      meterActor: "destination-meter",
      meterToken: meter.token,
      requirePayer: true,
    },
  });
  try {
    const sent = await destination.send(message);
    expect(sent).toMatchObject({
      status: "accepted",
      turnId: expect.any(String),
    });
    expect(await destination.send(message)).toEqual(sent);
    const usage = async (token: string) => {
      const response = await fetch(`${sentinel.url}/v1/token-usage`, {
        headers: { authorization: `Bearer ${token}` },
      });
      expect(response.status).toBe(200);
      return response.json();
    };
    await vi.waitFor(
      async () =>
        expect(await usage(reviewer.token)).toMatchObject({ used_tokens: 28 }),
      { timeout: 8_000 },
    );
    expect(await usage(sentinel.operator)).toMatchObject({ used_tokens: 56 });
    if (!sourceTurnId || !sent.turnId)
      throw new Error("Expected both native turns across the payer transfer.");
    const bill = async (turnId: string, receipt_id: string, amount: string) => {
      const artifact = (await owner.result(conversationId, turnId)) as {
        metered_usage?: { native_thread_id: string; native_turn_id: string };
      };
      if (!artifact.metered_usage)
        throw new Error("Expected an exact native billing identity.");
      return {
        schema_version: 1,
        receipt_id,
        amount,
        currency: "USD",
        native_thread_id: artifact.metered_usage.native_thread_id,
        native_turn_id: artifact.metered_usage.native_turn_id,
      };
    };
    const old = await bill(sourceTurnId, "invoice-before-transfer", "0.03");
    const next = await bill(sent.turnId, "invoice-after-transfer", "0.02");
    const post = async (path: string, token: string, body: object) => {
      const response = await fetch(`${sentinel.url}/v1/${path}`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${token}`,
          "content-type": "application/json",
        },
        body: JSON.stringify(body),
      });
      return { status: response.status, body: await response.json() };
    };
    const invoice = "conversation-turn-spend/cost";
    expect((await post(invoice, meter.token, old)).status).toBe(404);
    expect((await post(invoice, sourceMeter, next)).status).toBe(404);
    const original = await post(invoice, sourceMeter, old);
    expect(original).toMatchObject({ status: 200, body: { amount: "0.03" } });
    expect(await post(invoice, sourceMeter, old)).toEqual(original);
    expect(await post(invoice, meter.token, next)).toMatchObject({
      status: 200,
      body: { amount: "0.02" },
    });
    const correction = {
      schema_version: 1,
      receipt_id: old.receipt_id,
      decision_id: original.body.decision_id,
      correction_id: "provider-correction-after-transfer",
      expected_revision: 0,
      amount: "0.035",
      currency: "USD",
      source_ref: "fixture-late-provider-invoice",
      reason: "Reconcile the original project's provider invoice.",
    };
    expect(
      (await post("cost-usage/corrections", meter.token, correction)).status,
    ).toBe(404);
    expect(
      await post("cost-usage/corrections", sourceMeter, correction),
    ).toMatchObject({ status: 200, body: { amount: "0.035" } });
    const spending = async (token: string) => {
      const response = await fetch(`${sentinel.url}/v1/cost-usage`, {
        headers: { authorization: `Bearer ${token}` },
      });
      expect(response.status).toBe(200);
      return response.json();
    };
    expect(await spending(sentinel.operator)).toMatchObject({
      spent_amount: "0.035",
    });
    expect(await spending(reviewer.token)).toMatchObject({
      spent_amount: "0.02",
    });
  } finally {
    destination.close();
  }
}
