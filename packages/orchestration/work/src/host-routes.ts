import { canonicalDigest, operationScope } from "@conductor/operations";
import { SentinelPolicyError } from "@conductor/operations/sentinel";
import { z } from "zod";
import { coordinatorActions } from "./coordinator.js";
import { budgetCommand } from "./host-budget.js";
import { projectEvents } from "./host-events.js";
import {
  type Binding,
  conflict,
  type Data,
  denied,
  HostError,
  invalid,
  missing,
  verifyDirectory,
} from "./host-owner.js";
import { reviews } from "./host-reviews.js";
import { projectSchema, type Runtime } from "./host-runtime.js";
import { supervision } from "./host-supervision.js";

const controls = new Set([
  "bindings.link",
  "bindings.create",
  "bindings.revalidate",
  "bindings.primary",
]);
const command = z.object({ operationKey: operationScope });
const page = z.strictObject({
  cursor: z.string().optional(),
  limit: z.int().positive().max(100).default(50),
});
function payload(input: Data) {
  const { bindingRevision: _revision, operationKey: _key, ...rest } = input;
  return rest;
}
async function bindingCommand(
  runtime: Runtime,
  action: string,
  binding: Binding | null,
  input: Data,
  signal: AbortSignal,
) {
  const { auth, owner } = runtime;
  const key = command.parse(input).operationKey;
  if (action === "bindings.detach") {
    if (binding) invalid();
    const change = z
      .strictObject({
        bindingId: z.uuid(),
        bindingRevision: z.int().positive(),
        rootWorkItemId: z.uuid().nullable(),
        operationKey: operationScope,
      })
      .parse(input);
    const old = runtime.saved(change.bindingId);
    if (
      old &&
      change.rootWorkItemId !== null &&
      old.root !== change.rootWorkItemId
    )
      conflict();
    await owner.preflight(null, "access");
    await auth.permit(null, action, input, undefined, {
      binding_id: change.bindingId,
      binding_revision: change.bindingRevision,
    });
    signal.throwIfAborted();
    runtime.detach(change.bindingId, change.bindingRevision);
    return { detached: true };
  }
  if (!binding) return invalid();
  verifyDirectory(binding);
  const create = action === "bindings.create";
  if (create !== !binding.rootWorkItemId) invalid();
  const scope = { ...binding, rootWorkItemId: null };
  await owner.preflight(scope, create ? "project.create" : "project.check");
  await auth.permit(binding, action, input);
  signal.throwIfAborted();
  const id = create
    ? z
        .uuid()
        .parse(
          (
            await owner.call(
              scope,
              "project.create",
              { name: input.name },
              key,
              undefined,
              signal,
            )
          ).id,
        )
    : binding.rootWorkItemId;
  const root = projectSchema.parse(
    await owner.call(scope, "project.check", { workItemId: id }),
  );
  const revalidate = action === "bindings.revalidate";
  const next = {
    ...binding,
    rootWorkItemId: root.id,
    bindingRevision: binding.bindingRevision + Number(revalidate),
  };
  await auth.permit(next, "project.get", {}, root);
  verifyDirectory(binding);
  if (action === "bindings.primary") await runtime.check(binding);
  else runtime.activate(next, root.ancestorIds, revalidate);
  return root;
}
async function domain(
  runtime: Runtime,
  binding: Binding,
  action: string,
  input: Data,
  signal: AbortSignal,
) {
  const { auth, owner } = runtime;
  if (
    (!owner.operations.has(action) && !owner.incompatible.has(action)) ||
    /^(?:project|events|proposal)\.|^access$/u.test(action)
  )
    return invalid();
  // Policy facts use the wire spelling. Do not allow owner-side aliases to
  // change the subject or bypass the additional catalog restoration grants.
  if (Object.keys(input).some((key) => key.includes("_"))) invalid();
  if (
    action === "evidence.register" &&
    ["artifacts", "attemptId", "criteria"].some((key) =>
      Object.hasOwn(input, key),
    )
  )
    denied();
  const resource = await owner.preflight(binding, action);
  const data = payload(input);
  const key = resource.write ? command.parse(input).operationKey : undefined;
  if (resource.write) {
    if (input.bindingRevision !== binding.bindingRevision) conflict();
    const extra: Record<string, string> = {};
    if (action === "history.restore") {
      if (input.resourceKind !== undefined)
        await auth.authorize(
          binding,
          "work.workspace.admin",
          { scope_digest: canonicalDigest(input) },
          action,
        );
      if (input.knowledgeRecordId !== undefined)
        await auth.authorize(
          binding,
          "work.knowledge.write",
          { scope_digest: canonicalDigest(input) },
          action,
        );
    }
    if (action === "outcome.exception") {
      const { workItemId, expectedVersion, definitionRevision } = input;
      const subject = { workItemId, expectedVersion, definitionRevision };
      const view = await owner.call(
        binding,
        "outcome.exception-target",
        subject,
      );
      await auth.permit(binding, "outcome.exception-target", subject, view);
      if (view.verificationDigest !== input.verificationDigest) conflict();
      extra.verification_digest = z
        .string()
        .regex(/^[0-9a-f]{64}$/u)
        .parse(view.verificationDigest);
    }
    await auth.permit(binding, action, input, undefined, extra);
    await runtime.check(binding);
  }
  signal.throwIfAborted();
  const result = await owner.call(
    binding,
    action,
    data,
    key,
    undefined,
    signal,
  );
  if (!resource.write) await auth.permit(binding, action, data, result);
  if (!runtime.active(binding)) denied();
  return result;
}

async function dispatch(
  runtime: Runtime,
  binding: Binding | null,
  action: string,
  input: Data,
  signal: AbortSignal,
): Promise<unknown> {
  const { auth, owner, journal } = runtime;
  if (action === "access" || action === "project.query") {
    if (binding) invalid();
    const result = await owner.call(null, action, input);
    await auth.permit(null, action, input, result);
    if (action !== "access") return result;
    const capabilities = z.array(operationScope).parse(result.capabilities);
    if (owner.profile.mode === "managed") {
      for (const op of owner.incompatible)
        capabilities.push(`owner.unavailable.${op}`);
      capabilities.push("work.plan.inspect", "work.proposal.inspect");
      if (capabilities.includes("workspace.write"))
        for (const verb of [
          "preview",
          "approve",
          "start",
          "pause",
          "resume",
          "cancel",
          "retry",
          "reconcile",
        ])
          capabilities.push(`work.plan.${verb}`);
    }
    if (capabilities.includes("workspace.write"))
      capabilities.push(
        "work.proposal.generate",
        "work.proposal.apply",
        "work.proposal.revise",
        "work.proposal.discard",
      );
    return {
      workspaceId: owner.workspaceId,
      actorId: owner.actorId,
      capabilities,
    };
  }
  if (controls.has(action) || action === "bindings.detach")
    return bindingCommand(runtime, action, binding, input, signal);
  if (!binding) return denied();
  const project = await runtime.check(binding);
  if (
    input.bindingRevision !== undefined &&
    input.bindingRevision !== binding.bindingRevision
  )
    conflict();
  if (action === "bindings.renew" || action === "project.get") {
    await auth.permit(binding, action, input, project);
    if (action === "bindings.renew") {
      if (
        canonicalDigest(input.ancestors) !==
        canonicalDigest(project.ancestorIds)
      )
        runtime.stale(binding);
      void runtime.proposals.reconcile(binding).catch(() => {});
      if (owner.profile.mode === "managed")
        void runtime
          .coordinator(binding)
          .tick()
          .catch(() => {});
    }
    return project;
  }
  if (action === "budget.change" || action === "budget.query")
    return budgetCommand(runtime, binding, action, input);
  if (["agent.messages", "agent.answer", "agent.review"].includes(action))
    return runtime.agents.operator(binding, action, input);
  if (action === "events.poll") return projectEvents(runtime, binding, input);
  if (action === "operation.get") {
    const operationKey = command.parse(input).operationKey;
    const prior = journal.require(auth.authority(binding), operationKey);
    const result: Data = {
      operationKey,
      state: prior.state,
      reviewId: prior.reviewId ?? undefined,
    };
    if (prior.action.startsWith("proposals.")) {
      const receipt = await runtime.proposals.receipt(binding, operationKey);
      if (receipt) {
        result.result = receipt;
        result.state = "completed";
        journal.finish(auth.authority(binding), operationKey, "completed");
      }
    } else if (Object.hasOwn(coordinatorActions, prior.action)) {
      const receipt = await runtime.coordinator(binding).receipt(operationKey);
      if (receipt) {
        result.result = receipt;
        result.state = "completed";
        journal.finish(auth.authority(binding), operationKey, "completed");
      }
    } else if (owner.operations.has(prior.action)) {
      await owner.preflight(binding, prior.action);
      if (prior.state === "completed" || prior.state === "uncertain") {
        try {
          const receipt = await owner.call(binding, "operation.get", {
            operationKey,
          });
          await auth.permit(
            binding,
            "operation.get",
            { operationKey, action: prior.action },
            receipt,
          );
          result.result = receipt;
          result.state = "completed";
          journal.finish(auth.authority(binding), operationKey, "completed");
        } catch (error) {
          if (prior.state === "completed") throw error;
        }
      }
    }
    await auth.permit(binding, action, input, result);
    return result;
  }
  if (action.startsWith("mandates.") || action.startsWith("incidents."))
    return supervision(runtime, binding, action, input);
  if (action.startsWith("policies."))
    return reviews(runtime, binding, action, input);
  if (action.startsWith("proposals."))
    return runtime.proposals.execute(binding, action, input, signal);
  if (action === "targets.query") {
    if (owner.profile.mode !== "managed") denied();
    const { cursor, limit } = page.parse(input);
    const offset = cursor
      ? Number(
          z
            .string()
            .regex(/^\d{1,8}$/u)
            .parse(cursor),
        )
      : 0;
    const all = Object.entries(owner.profile.targets).map(([id, value]) => ({
      id,
      name: id,
      kind: value.target.kind,
    }));
    const result = {
      items: all.slice(offset, offset + limit),
      nextCursor: offset + limit < all.length ? String(offset + limit) : null,
    };
    await auth.permit(binding, action, input, result);
    return result;
  }
  if (Object.hasOwn(coordinatorActions, action)) {
    signal.throwIfAborted();
    return runtime.executeCoordinator(binding, action, input, signal);
  }
  return domain(runtime, binding, action, input, signal);
}

export async function handle(
  runtime: Runtime,
  binding: Binding | null,
  action: string,
  input: Data,
  signal: AbortSignal,
) {
  const { auth, journal } = runtime;
  const key =
    action === "operation.get" || input.operationKey === undefined
      ? undefined
      : operationScope.parse(input.operationKey);
  const authority = auth.authority(binding);
  signal.throwIfAborted();
  if (Object.hasOwn(input, "binding")) invalid();
  if (action === "operation.resume") {
    if (!binding || !key) return invalid();
    const fields = z
      .strictObject({
        operationKey: operationScope,
        bindingRevision: z.int().positive(),
      })
      .parse(input);
    if (fields.bindingRevision !== binding.bindingRevision) conflict();
    await runtime.check(binding);
    const prior = journal.require(authority, key);
    if (prior.state === "completed")
      return dispatch(
        runtime,
        binding,
        "operation.get",
        { operationKey: key },
        signal,
      );
    if (
      prior.state !== "awaiting_approval" ||
      !prior.result ||
      !prior.reviewId ||
      prior.action === action ||
      prior.action.startsWith("bindings.")
    )
      return conflict();
    const saved = z
      .record(z.string(), z.unknown())
      .parse(JSON.parse(prior.result));
    if (
      saved.operationKey !== key ||
      saved.bindingRevision !== binding.bindingRevision ||
      canonicalDigest([prior.action, { binding, ...saved }]) !== prior.digest
    )
      return conflict();
    // Reenter the original handler so current grants, versions and the exact
    // Sentinel approval are checked again before any effect.
    action = prior.action;
    input = saved;
  }
  if (key) journal.begin(authority, key, action, { binding, ...input });
  try {
    // Domain owners and the coordinator recheck live scope before disclosing a receipt.
    const result = await dispatch(runtime, binding, action, input, signal);
    if (!result || typeof result !== "object") return missing();
    if (key) journal.finish(authority, key, "completed");
    return result;
  } catch (error) {
    const decision = error instanceof SentinelPolicyError ? error : undefined;
    const reviewId = decision?.decision?.approval_id;
    if (key && decision?.code === "policy_approval_required" && reviewId) {
      journal.finish(
        authority,
        key,
        "awaiting_approval",
        binding && !action.startsWith("bindings.") ? input : undefined,
        reviewId,
      );
      return {
        pendingOperation: true,
        state: "awaiting_approval",
        operationKey: key,
        reviewId,
        message:
          "Independent approval is required. Retry this exact operation after review.",
      };
    }
    if (key)
      journal.finish(
        authority,
        key,
        decision?.code === "policy_denied" ||
          (error instanceof HostError && error.status === 403)
          ? "denied"
          : error instanceof z.ZodError ||
              (error instanceof HostError && error.status < 500)
            ? "rejected"
            : "uncertain",
      );
    throw error;
  }
}
