import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { isAbsolute } from "node:path";
import {
  canonicalDigest,
  readPrivateCarrierCredential,
} from "@conductor/operations";
import type { OperationPolicy } from "@conductor/operations/sentinel";
import { z } from "zod";
import { type humanEscalationTarget, SupervisionError } from "./contracts.js";
import type {
  HumanEscalationDelivery,
  HumanEscalationOwner,
  HumanFallbackDelivery,
} from "./interventions.js";

const address = z
  .string()
  .min(1)
  .max(100)
  .regex(/^[^\s\p{Cc}]+$/u);
const configuration = z.strictObject({
  url: z.string().url(),
  sender: address,
  token: z
    .string()
    .min(1)
    .max(1024)
    .regex(/^[!-~]+$/u),
  recipients: z.array(address).min(1).max(16),
});
const reference = z.object({
  id: z.int().positive(),
  sender: address,
  recipient: address,
  message_id: z.string(),
});
const deliveryStatus = reference.extend({
  content_sha256: z.string().regex(/^[0-9a-f]{64}$/u),
  created_at: z.iso.datetime({ offset: true }),
  acknowledged_at: z.iso.datetime({ offset: true }).nullable(),
  status: z.enum(["stored", "acknowledged"]),
  primary_id: z.int().positive().optional(),
});
const errorDetail = z.object({ detail: z.object({ code: z.string() }) });
type Target = z.infer<typeof humanEscalationTarget>;
type CredentialUse =
  | { action: "capabilities" }
  | {
      action: "delivery_status" | "send_primary" | "send_fallback";
      operationId: string;
      target: Target;
    };
const hash = (text: string) => createHash("sha256").update(text).digest("hex");

function primaryBody({
  monitorId,
  reason,
}: Pick<HumanEscalationDelivery, "monitorId" | "reason">) {
  return JSON.stringify({
    schema: "aixand.carrier",
    version: 1,
    kind: "agent.question",
    title: "Supervisor requests attention",
    body: reason,
    run_id: monitorId,
  });
}

function fallbackBody({ primary }: HumanFallbackDelivery) {
  return JSON.stringify({
    schema: "aixand.carrier",
    version: 1,
    kind: "agent.question",
    title: "Supervisor escalation needs acknowledgment",
    body: "The primary recipient has not acknowledged this escalation. Review it in Conductor.",
    run_id: primary.monitorId,
  });
}

export function openCarrierHumanEscalation(
  file = process.env.CONDUCTOR_SUPERVISION_CARRIER_FILE,
  credential?: { policy?: OperationPolicy; scope: string },
) {
  if (file === undefined) return;
  if (!isAbsolute(file))
    throw new SupervisionError(
      "configuration",
      "Use an absolute Carrier configuration file.",
    );
  const credentialRef =
    process.env.CONDUCTOR_SUPERVISION_CARRIER_CREDENTIAL_REF;
  let config: z.infer<typeof configuration>;
  try {
    if (
      credentialRef !== undefined &&
      !/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/u.test(credentialRef)
    )
      throw new Error("Invalid Carrier credential reference.");
    config = configuration.parse(
      JSON.parse(
        credentialRef === undefined
          ? readFileSync(file, "utf8")
          : readPrivateCarrierCredential(file),
      ),
    );
  } catch {
    throw new SupervisionError(
      "configuration",
      "Could not read the Carrier supervision configuration.",
    );
  }
  const { sender, token, recipients } = config;
  const url = new URL(config.url);
  if (
    url.username ||
    url.password ||
    url.search ||
    url.hash ||
    url.pathname !== "/" ||
    (url.protocol !== "https:" &&
      !(
        url.protocol === "http:" &&
        ["127.0.0.1", "[::1]", "localhost"].includes(url.hostname)
      ))
  )
    throw new SupervisionError(
      "configuration",
      "Use a Carrier HTTPS or loopback origin.",
    );
  const dataset = `carrier:${hash(JSON.stringify([url.origin, sender]))}`;
  const targets = [...new Set(recipients)].map((recipient) => ({
    dataset,
    mailbox: sender,
    recipient,
  }));

  function identity(target: Target) {
    if (
      target.dataset !== dataset ||
      target.mailbox !== sender ||
      !recipients.includes(target.recipient)
    )
      throw new SupervisionError(
        "scope",
        "The target is outside the retained Carrier route.",
      );
  }
  async function request(
    path: string,
    use: CredentialUse,
    payload?: object,
    admit?: () => boolean,
  ) {
    const endpoint = new URL(path, url.origin);
    const expectedPath = {
      capabilities: "/capabilities",
      delivery_status: "/delivery_status",
      send_primary: "/send/exact",
      send_fallback: "/send/exact-fallback",
    }[use.action];
    const query =
      use.action === "delivery_status" && "operationId" in use
        ? "?" +
          new URLSearchParams({
            message_id: use.operationId,
            include_content_digest: "true",
          }).toString()
        : "";
    if (
      endpoint.origin !== url.origin ||
      endpoint.pathname !== expectedPath ||
      endpoint.search !== query ||
      endpoint.hash ||
      endpoint.username ||
      endpoint.password ||
      Boolean(payload) !== use.action.startsWith("send_")
    )
      throw new SupervisionError(
        "scope",
        "Carrier destination or delivery method changed.",
      );
    const body = payload ? JSON.stringify(payload) : undefined;
    if (credentialRef !== undefined) {
      if (!credential?.policy?.enforcementIdentity)
        throw new SupervisionError(
          "policy_required",
          "Using this Carrier credential requires enforcing Sentinel.",
        );
      const operationId = "operationId" in use ? use.operationId : null;
      const facts = {
        credential_ref: credentialRef,
        carrier_origin: url.origin,
        carrier_sender: sender,
        credential_use: use.action,
        carrier_path: expectedPath,
        payload_digest: body === undefined ? null : hash(body),
        operation_id: operationId,
        recipient: "target" in use ? use.target.recipient : null,
      };
      const decision = await credential.policy.authorize({
        operation: "supervision.carrier_credential_use",
        scope: credential.scope,
        route: dataset,
        target: credentialRef,
        operationKey: `carrier-credential:${use.action}:${operationId ?? dataset}`,
        intentDigest: canonicalDigest(facts),
        context: facts,
        parameters: facts,
      });
      if (!decision)
        throw new SupervisionError(
          "policy_unavailable",
          "Sentinel could not authorize this Carrier credential use.",
        );
    }
    if (admit?.() === false)
      throw new SupervisionError(
        "authority_revoked",
        "The escalation lost authority before Carrier handoff.",
      );
    return fetch(endpoint.href, {
      method: payload ? "POST" : "GET",
      headers: {
        authorization: `Bearer ${token}`,
        ...(payload ? { "content-type": "application/json" } : {}),
      },
      body,
      signal: AbortSignal.timeout(3_000),
      redirect: "error",
    });
  }
  function verify(
    receipt: z.infer<typeof reference>,
    operationId: string,
    target: Target,
  ) {
    if (
      receipt.sender !== sender ||
      receipt.recipient !== target.recipient ||
      receipt.message_id !== operationId
    )
      throw new SupervisionError(
        "owner_receipt",
        "Carrier returned an unrelated human escalation.",
      );
  }
  async function lookup(operationId: string, target: Target) {
    identity(target);
    const query = new URLSearchParams({
      message_id: operationId,
      include_content_digest: "true",
    });
    const result = await request(`/delivery_status?${query}`, {
      action: "delivery_status",
      operationId,
      target,
    });
    if (!result.ok) {
      await result.body?.cancel();
      if (result.status === 404) return null;
      throw new SupervisionError(
        "owner_unavailable",
        "Carrier could not inspect the human escalation.",
      );
    }
    const receipt = deliveryStatus.parse(await result.json());
    verify(receipt, operationId, target);
    if (
      (receipt.status === "acknowledged") !==
      (receipt.acknowledged_at !== null)
    )
      throw new SupervisionError(
        "owner_receipt",
        "Carrier returned an inconsistent acknowledgment.",
      );
    return receipt;
  }
  async function publish(
    path: string,
    operationId: string,
    target: Target,
    content: string,
    primary?: object,
    admit?: () => boolean,
  ) {
    identity(target);
    const result = await request(
      path,
      {
        action: primary ? "send_fallback" : "send_primary",
        operationId,
        target,
      },
      {
        sender,
        to: target.recipient,
        message_id: operationId,
        content,
        ...primary,
      },
      admit,
    );
    if (!result.ok) {
      const error = errorDetail.safeParse(
        await result.json().catch(() => undefined),
      );
      if (
        result.status === 409 &&
        error.success &&
        error.data.detail.code === "fallback_primary_acknowledged"
      )
        return null;
      throw new SupervisionError(
        "owner_unavailable",
        "Carrier could not confirm the human escalation.",
      );
    }
    const receipt = reference
      .extend({ content: z.string() })
      .parse(await result.json());
    verify(receipt, operationId, target);
    if (receipt.content !== content)
      throw new SupervisionError(
        "owner_receipt",
        "Carrier returned different escalation content.",
      );
    return receipt.id;
  }
  async function check() {
    const response = await request("/capabilities", { action: "capabilities" });
    if (response.ok) {
      const capability = z
        .object({ features: z.array(z.string()) })
        .safeParse(await response.json());
      if (
        capability.success &&
        capability.data.features.includes("exact_fallback")
      )
        return;
    } else {
      await response.body?.cancel();
    }
    throw new SupervisionError(
      "configuration",
      "The configured Carrier must support exact fallback delivery.",
    );
  }
  const owner: HumanEscalationOwner = {
    async lookup({ operationId, target }, expected) {
      const receipt = await lookup(operationId, target);
      if (
        receipt &&
        (receipt.primary_id !== undefined ||
          (expected && receipt.content_sha256 !== hash(primaryBody(expected))))
      )
        throw new SupervisionError(
          "owner_receipt",
          "Carrier returned different primary escalation evidence.",
        );
      return (
        receipt && {
          kind: "human_escalation",
          status: "completed",
          operationId,
          messageId: receipt.id,
        }
      );
    },
    async publish(delivery, admit) {
      const messageId = await publish(
        "/send/exact",
        delivery.operationId,
        delivery.target,
        primaryBody(delivery),
        undefined,
        admit,
      );
      if (messageId === null)
        throw new SupervisionError(
          "owner_receipt",
          "Carrier did not return the primary escalation.",
        );
      return {
        kind: "human_escalation",
        status: "completed",
        operationId: delivery.operationId,
        messageId,
      };
    },
    acknowledgment: {
      check,
      validate(primary, fallback) {
        identity(primary);
        identity(fallback);
        if (primary.recipient === fallback.recipient)
          throw new SupervisionError(
            "scope",
            "The fallback requires a distinct authorized recipient.",
          );
      },
      async inspectPrimary(delivery) {
        const receipt = await lookup(delivery.operationId, delivery.target);
        if (!receipt) return null;
        if (
          receipt.primary_id !== undefined ||
          receipt.content_sha256 !== hash(primaryBody(delivery))
        )
          throw new SupervisionError(
            "owner_receipt",
            "Carrier returned different primary escalation evidence.",
          );
        return {
          messageId: receipt.id,
          createdAt: Date.parse(receipt.created_at),
          acknowledgedAt:
            receipt.acknowledged_at === null
              ? null
              : Date.parse(receipt.acknowledged_at),
          contentDigest: receipt.content_sha256,
        };
      },
      async inspectFallback(delivery) {
        const receipt = await lookup(delivery.operationId, delivery.target);
        if (!receipt) return null;
        if (
          receipt.primary_id !== delivery.primary.evidence.messageId ||
          receipt.content_sha256 !== hash(fallbackBody(delivery))
        )
          throw new SupervisionError(
            "owner_receipt",
            "Carrier returned a fallback for a different primary escalation.",
          );
        return receipt.id;
      },
      async publishFallback(delivery, admit) {
        return publish(
          "/send/exact-fallback",
          delivery.operationId,
          delivery.target,
          fallbackBody(delivery),
          {
            deadline_at: delivery.deadlineAt,
            primary: {
              id: delivery.primary.evidence.messageId,
              message_id: delivery.primary.operationId,
              recipient: delivery.primary.target.recipient,
              content_sha256: delivery.primary.evidence.contentDigest,
            },
          },
          admit,
        );
      },
    },
  };
  return {
    owner,
    targets,
    check,
  };
}
