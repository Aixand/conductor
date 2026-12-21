import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import {
  canonicalDigest,
  readPrivateCarrierCredential,
} from "@conductor/operations";
import type { OperationPolicy } from "@conductor/operations/sentinel";
import { z } from "zod";
import type { IncidentNoticeOwner } from "./incident-notices.js";

const address = z
  .string()
  .min(1)
  .max(200)
  .regex(/^[^\s\p{Cc}]+$/u);
const identifier = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/u);
const credential = z.object({
  address,
  token: z
    .string()
    .min(1)
    .max(1024)
    .regex(/^[!-~]+$/u),
});
const reference = z.object({
  id: z.int().positive(),
  sender: address,
  recipient: address,
  message_id: z.string(),
});
const errorDetail = z.object({
  detail: z.object({ code: identifier, approval_id: identifier.optional() }),
});

const channels = new Map([
  ["CONDUCTOR_SENTINEL_INCIDENT_CARRIER", "incident"],
  ["CONDUCTOR_SENTINEL_BUDGET_CARRIER", "budget"],
  ["CONDUCTOR_SENTINEL_MONITORING_CARRIER", "monitoring"],
  ["CONDUCTOR_SENTINEL_APPROVAL_ESCALATION_CARRIER", "approval_escalation"],
]);

const hash = (text: string) => createHash("sha256").update(text).digest("hex");

function mailbox(env: NodeJS.ProcessEnv, prefix: string) {
  const credentialRef = env[`${prefix}_CREDENTIAL_REF`];
  const channel = channels.get(prefix);
  if (
    credentialRef !== undefined &&
    (!channel || !identifier.safeParse(credentialRef).success)
  )
    throw new Error(
      "Configure an enrolled notice channel and valid credential reference.",
    );
  const rawUrl = env[`${prefix}_URL`];
  const file = env[`${prefix}_CREDENTIALS`];
  const destination = env[`${prefix}_RECIPIENT`];
  const detail =
    prefix === "CONDUCTOR_SENTINEL_INCIDENT_CARRIER"
      ? env[`${prefix}_DETAIL`]
      : undefined;
  if (detail !== undefined && detail !== "reference" && detail !== "evidence")
    throw new Error(
      "Choose reference or evidence for incident Carrier detail.",
    );
  if (
    credentialRef === undefined &&
    rawUrl === undefined &&
    file === undefined &&
    destination === undefined &&
    detail === undefined
  )
    return;
  const url = rawUrl && URL.parse(rawUrl);
  if (
    !url ||
    url.username ||
    url.password ||
    url.search ||
    url.hash ||
    url.pathname !== "/" ||
    (url.protocol !== "https:" &&
      !(
        url.protocol === "http:" &&
        ["127.0.0.1", "[::1]", "localhost"].includes(url.hostname)
      )) ||
    !file ||
    !address.safeParse(destination).success
  )
    throw new Error(
      "Configure an incident Carrier HTTPS or loopback origin, mailbox credential file, and exact recipient.",
    );
  const recipient = address.parse(destination);
  let sender: string;
  let token: string;
  try {
    ({ address: sender, token } = credential.parse(
      JSON.parse(
        credentialRef === undefined
          ? readFileSync(file, "utf8")
          : readPrivateCarrierCredential(file),
      ),
    ));
  } catch {
    throw new Error("Could not read the incident Carrier mailbox credential.");
  }
  // Preserve old evidence routes and pin reduced disclosures to a separate identity.
  const destinationKey = [url.origin, sender, recipient];
  if (detail === "reference") destinationKey.push(detail);
  if (credentialRef !== undefined && channel)
    destinationKey.push(channel, credentialRef);
  const route = `carrier-${hash(JSON.stringify(destinationKey))}`;
  return {
    route,
    url,
    token,
    sender,
    recipient,
    detail,
    channel,
    credentialRef,
  } as const;
}

export function carrierNoticeRoute(env: NodeJS.ProcessEnv, prefix: string) {
  const selected = mailbox(env, prefix);
  if (!selected) throw new Error("Configure a Carrier notice mailbox.");
  return selected.route;
}

export function openCarrierIncidentNotices(
  env = process.env,
  prefix = "CONDUCTOR_SENTINEL_INCIDENT_CARRIER",
  authority?: { policy?: OperationPolicy; scope: string },
): IncidentNoticeOwner | undefined {
  const selected = mailbox(env, prefix);
  if (!selected) return;
  const {
    route,
    url,
    token,
    sender,
    recipient,
    detail,
    channel,
    credentialRef,
  } = selected;
  if (credentialRef !== undefined && !authority?.policy?.enforcementIdentity)
    throw new Error("Carrier credential use requires Sentinel enforcement.");
  const request = async (
    path: string,
    key: string,
    content: string,
    body?: string,
    approvalId?: string,
    current?: () => boolean | Promise<boolean>,
  ) => {
    if (credentialRef !== undefined) {
      if (!channel || !authority?.policy?.enforcementIdentity)
        throw new Error(
          "Carrier credential use requires Sentinel enforcement.",
        );
      const action = body === undefined ? "delivery_status" : "send";
      const facts = {
        credential_ref: credentialRef,
        credential_use: action,
        carrier_origin: url.origin,
        carrier_sender: sender,
        recipient,
        notice_channel: channel,
        notice_detail: detail ?? "evidence",
        carrier_review_digest: approvalId ? hash(approvalId) : null,
        notice_digest: hash(content),
        notice_key: key,
      };
      const decision = await authority.policy.authorize(
        {
          operation: "workflow.carrier_credential_use",
          operationKey: `carrier-use:${action}:${canonicalDigest([route, key])}`,
          scope: authority.scope,
          route,
          target: credentialRef,
          intentDigest: canonicalDigest(facts),
          context: facts,
          parameters: facts,
        },
        { recoverApproval: { revalidate: true } },
      );
      if (!decision)
        throw new Error(
          "Sentinel did not authorize this Carrier credential use.",
        );
      if (current && !(await current()))
        throw new Error(
          "The notification changed during Carrier credential review.",
        );
    }
    try {
      return await fetch(`${url.origin}${path}`, {
        method: body === undefined ? "GET" : "POST",
        headers: {
          authorization: `Bearer ${token}`,
          ...(body === undefined ? {} : { "content-type": "application/json" }),
          ...(approvalId ? { "Carrier-Approval-Id": approvalId } : {}),
        },
        body,
        signal: AbortSignal.timeout(3_000),
        redirect: "error",
      });
    } catch {
      throw new Error("Carrier could not confirm the incident notification.");
    }
  };
  const verify = (receipt: z.infer<typeof reference>, key: string) => {
    if (
      receipt.sender !== sender ||
      receipt.recipient !== recipient ||
      receipt.message_id !== key
    )
      throw new Error("Carrier returned a different incident notification.");
    return receipt.id;
  };

  return {
    route,
    recipient,
    detail,
    async lookup({ key, content }) {
      const query = new URLSearchParams({
        message_id: key,
        include_content_digest: "true",
      });
      const incoming = await request(`/delivery_status?${query}`, key, content);
      if (!incoming.ok) {
        await incoming.body?.cancel();
        if (incoming.status === 404) return undefined;
        throw new Error("Carrier could not inspect the incident notification.");
      }
      const receipt = reference
        .extend({ content_sha256: z.string() })
        .parse(await incoming.json());
      if (receipt.content_sha256 !== hash(content))
        throw new Error(
          "The Carrier incident notification content differs from the retained intent.",
        );
      return verify(receipt, key);
    },
    async publish({ key, content }, approvalId, current) {
      const result = await request(
        "/send/exact",
        key,
        content,
        JSON.stringify({ sender, to: recipient, message_id: key, content }),
        approvalId,
        current,
      );
      if (result.ok) {
        const receipt = reference
          .extend({ content: z.string() })
          .parse(await result.json());
        if (receipt.content !== content)
          throw new Error(
            "The Carrier incident notification content differs from the retained intent.",
          );
        return { receiptId: verify(receipt, key) };
      }
      const detail = errorDetail.safeParse(
        await result.json().catch(() => undefined),
      );
      if (detail.success) {
        if (
          result.status === 403 &&
          detail.data.detail.code === "policy_denied"
        )
          return "denied";
        if (
          result.status === 409 &&
          detail.data.detail.code === "policy_approval_required" &&
          detail.data.detail.approval_id
        )
          return { approvalId: detail.data.detail.approval_id };
      }
      throw new Error("Carrier could not confirm the incident notification.");
    },
  };
}
