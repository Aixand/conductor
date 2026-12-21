import { canonicalDigest, operationScope } from "@conductor/operations";
import { z } from "zod";
import { type Binding, type Data, denied, translate } from "./host-owner.js";
import type { Runtime } from "./host-runtime.js";

const selection = z.strictObject({
  query: z.string().max(256).optional(),
  limit: z.int().min(1).max(100).default(50),
  cursor: z
    .string()
    .regex(/^[or]\.[0-9]{1,7}$/u)
    .optional(),
});
const mutation = z.strictObject({
  id: operationScope,
  reason: z.string().trim().min(1).max(2048),
  operationKey: operationScope,
  bindingRevision: z.int().positive(),
});
type Projection = {
  id: string;
  name: string;
  state: string;
  updated: number;
  decisionId: string | null;
  reviewId: string | null;
  operationKey: string | null;
};

export async function reviews(
  runtime: Runtime,
  binding: Binding,
  action: string,
  input: Data,
) {
  const { auth, reviewer, journal } = runtime;
  const authority = auth.authority(binding);
  async function inbox(command: Record<string, string | number>) {
    if (!reviewer) return denied();
    const id = await auth.authorize(
      binding,
      "work.workspace.admin",
      { action, scope_digest: canonicalDigest(command) },
      "review",
    );
    await runtime.check(binding);
    return auth.policy.workReview(id, command, reviewer);
  }
  if (action === "policies.query") {
    const { limit, cursor, query } = selection.parse(input);
    const [section, index] = cursor?.split(".") ?? [reviewer ? "r" : "o", "0"];
    const offset = Number(index);
    if (section === "r") {
      const page = await inbox({ action, offset, limit });
      if (!("items" in page)) return denied();
      const visible = page.items.filter(
        (row) =>
          !query ||
          String(row.name).toLowerCase().includes(query.toLowerCase()),
      );
      const data = {
        items: translate(visible, false),
        nextCursor: page.more ? `r.${String(offset + limit)}` : "o.0",
      };
      await auth.permit(binding, action, input, data);
      return data;
    }
    const rows = journal.db
      .prepare(`SELECT intent AS id,operation AS name,state,updated,reviewId,decisionId,
        (SELECT key FROM commands c WHERE c.authority=decisions.authority AND c.reviewId=decisions.reviewId
         AND c.state='awaiting_approval' AND c.result IS NOT NULL LIMIT 1) AS operationKey FROM decisions
       WHERE authority=? AND operation!='work.workspace.admin' AND instr(lower(operation),lower(?))>0
       ORDER BY updated DESC,intent LIMIT ? OFFSET ?`)
      .all(authority, query ?? "", limit + 1, offset) as Projection[];
    const items = await Promise.all(
      rows.slice(0, limit).map(async (row) => ({
        ...row,
        operationKey: row.operationKey ?? undefined,
        allowedActions: [],
        state: row.reviewId
          ? ((await auth.policy.inspectApprovalStatus(row.reviewId)) ??
            "unavailable")
          : row.state,
      })),
    );
    const result = {
      items,
      nextCursor: rows.length > limit ? `o.${String(offset + limit)}` : null,
    };
    await auth.permit(binding, action, input, result);
    return result;
  }
  if (!["policies.approve", "policies.reject"].includes(action))
    return denied();
  const data = mutation.parse(input);
  const access = await runtime.owner.call(binding, "access", {});
  if (
    !z.array(z.string()).parse(access.capabilities).includes("workspace.write")
  )
    denied();
  const receipt = await inbox({
    action,
    id: data.id,
    operation_key: data.operationKey,
    reason_digest: canonicalDigest(data.reason),
  });
  if (!("id" in receipt) || receipt.id !== data.id) denied();
  return receipt;
}
