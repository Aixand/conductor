import {
  type ConversationLaunchTarget,
  type ConversationOwner,
  type DelegatedProviderStartRoute,
  delegatedProviderStartRoute,
  type ManagerHost,
  ManagerHostError,
} from "@conductor/manager-suite";
import {
  type DelegationProviderStart,
  type OperationPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { z } from "zod";
import type { ConversationJournal, JournalEntry } from "./journal.js";
import { forkQuotaContext, resumeQuotaContext } from "./quota.js";
import { ConversationError, hash, resolveWorkspaceDirectory } from "./scope.js";

export function providerStartWaitMessage(result: {
  reason?: string;
  start_rate_budgets?: { scope?: string }[];
}) {
  if (result.reason === "startup_budget_changed")
    return "The project budget no longer permits this backup. Check available headroom before retrying.";
  const limits = result.start_rate_budgets ?? [];
  if (limits.some((limit) => limit.scope === "provider_pool")) {
    if (limits.some((limit) => limit.scope !== "provider_pool"))
      return "The shared provider pool and another rolling start limit are both full.";
    return "The shared provider pool has reached its rolling start limit.";
  }
  if (limits.some((limit) => limit.scope === "provider_principal")) {
    if (limits.some((limit) => limit.scope !== "provider_principal"))
      return "The registered principal and another rolling start limit are both full.";
    return "The registered principal has reached the rolling start limit across client aliases.";
  }
  if (limits.some((limit) => limit.scope === "provider_actor")) {
    if (limits.some((limit) => !limit.scope))
      return "Both this actor and the paying account have reached their rolling start limits.";
    return "This actor has reached the rolling start limit across paying accounts.";
  }
  return "The verified provider route's rolling start allowance is occupied.";
}

export type PreparedProviderStart = {
  executable: DelegatedProviderStartRoute;
  binding: DelegationProviderStart;
};

export async function prepareTerminalStart(
  owner: ManagerHost,
  input: Parameters<ManagerHost["prepareNativeStartRoute"]>[0],
  quotaModel: unknown,
  retained?: DelegationProviderStart | null,
): Promise<PreparedProviderStart> {
  const executable = await owner.prepareNativeStartRoute(input);
  const binding = {
    route_key: executable.route_key,
    proof_digest: hash(executable),
  };
  if (
    executable.provider !== input.provider ||
    executable.operation_id !== input.operationId ||
    executable.environment_id !== input.environmentId ||
    executable.cwd !== input.cwd ||
    (executable.provider === "opencode"
      ? executable.model !== quotaModel ||
        (input.model !== undefined && executable.model !== input.model)
      : executable.model !== input.model) ||
    executable.project_id !== undefined ||
    executable.codex_server_mode !== "separate" ||
    executable.quota_evidence.fingerprint !==
      input.quotaEvidence?.fingerprint ||
    executable.quota_evidence.max_age_seconds !==
      input.quotaEvidence.max_age_seconds ||
    (retained &&
      (retained.proof_digest !== binding.proof_digest ||
        retained.route_key !== binding.route_key))
  )
    throw new ConversationError(
      "provider_start_unavailable",
      "The verified payer does not match this terminal launch.",
    );
  return { executable, binding };
}

export type ProviderLaunch = ConversationLaunchTarget & {
  delegated?: boolean;
  projectId?: string;
  quotaFingerprint?: string;
  required?: true;
};

export class ConversationProviderStarts {
  constructor(
    private readonly owner: Pick<
      ConversationOwner,
      "routeId" | "prepareConversationStartRoute"
    >,
    private readonly policy: OperationPolicy,
    readonly authority: string,
    private readonly journal: ConversationJournal,
    private readonly scope: string,
    private readonly workspace: string,
    private readonly maxAge: number,
    private readonly pairedWorkspace = false,
  ) {}

  requirement(key: string) {
    return this.policy.conversationProviderRequirement?.(this.address(key));
  }

  async prepareContinuation(
    kind: "fork" | "resume",
    key: string,
    owner: ConversationOwner,
    parent: string,
    entry?: JournalEntry,
  ) {
    if (
      entry?.providerStartAuthority &&
      entry.providerStartAuthority !== this.authority
    )
      throw new ConversationError(
        "authority_changed",
        "Recover the operation with its original Sentinel authority.",
      );
    const requirement = await this.requirement(key);
    if (requirement?.state !== "required" && !entry?.providerStartAuthority)
      return;
    const quota =
      kind === "fork"
        ? await forkQuotaContext(owner, parent, this.maxAge)
        : await resumeQuotaContext(owner, parent, this.maxAge, true);
    // A live attachment is bound to the existing worker by the SDK proof.
    // Never repurpose a pending replacement as an attachment.
    if (
      kind === "resume" &&
      quota.context.resume_mode === "attach" &&
      quota.evidence &&
      !entry?.providerStartAuthority &&
      !(requirement?.state === "required" && requirement.retained)
    )
      return { quota, start: undefined };
    const target = quota.target;
    if (
      !target ||
      (target.provider !== "codex" &&
        !(kind === "resume" && target.provider === "opencode")) ||
      !quota.providerRoute ||
      !quota.providerRoute.startsWith(
        target.provider === "opencode" ? "native-openrouter:" : "native-codex:",
      ) ||
      !quota.model ||
      !quota.evidence ||
      quota.evidence.max_age_seconds !== this.maxAge ||
      quota.context.quota_evidence_source !== `managed_conversation_${kind}` ||
      (kind === "resume" && quota.context.resume_mode !== "replacement") ||
      (this.pairedWorkspace
        ? this.workspace
        : await resolveWorkspaceDirectory(this.workspace, target.cwd)) !==
        target.cwd
    )
      throw new ConversationError(
        "provider_start_unavailable",
        "The owner could not verify the paying route for this conversation.",
      );
    // A fork uses the retained worker, which can have a different payer from the profile cache.
    const executable = delegatedProviderStartRoute.parse({
      schema_version: 1,
      provider: target.provider,
      adapter:
        target.provider === "opencode" ? "opencode-native" : "native-codex",
      operation_id: key,
      environment_id: target.environmentId,
      cwd: target.cwd,
      model: quota.model,
      codex_server_mode: quota.context.codex_server_mode ?? "separate",
      quota_evidence: quota.evidence,
      route_key: quota.providerRoute,
    });
    const binding = {
      route_key: executable.route_key,
      proof_digest: hash(executable),
    };
    const retained = requirement?.state === "required" && requirement.retained;
    if (
      retained &&
      (retained.route_key !== binding.route_key ||
        retained.proof_digest !== binding.proof_digest)
    )
      throw new ConversationError(
        "provider_start_unavailable",
        "The reserved start belongs to different worker evidence.",
      );
    return { quota, start: { executable, binding } };
  }

  async pendingCapturedProof(entry: JournalEntry, projectId?: string) {
    if (entry.providerStartAuthority !== this.authority) return;
    const requirement = await this.requirement(entry.ownerOperationId);
    if (
      requirement?.state !== "required" ||
      requirement.reservation_state !== "reserved" ||
      !requirement.retained
    )
      return;
    return this.retainedProof(entry, requirement.retained, projectId);
  }

  async pendingScheduledProof(entry: JournalEntry) {
    if (entry.providerStartAuthority !== this.authority)
      throw new ConversationError(
        "authority_changed",
        "The scheduled start belongs to a different Sentinel authority.",
      );
    const requirement = await this.requirement(entry.ownerOperationId);
    if (
      requirement?.state === "unconfigured" ||
      (requirement?.state === "required" && !requirement.reservation_state)
    )
      return;
    const proof =
      requirement?.state === "required" &&
      requirement.reservation_state === "reserved" &&
      requirement.retained
        ? this.retainedProof(entry, requirement.retained)
        : undefined;
    if (!proof)
      throw new ConversationError(
        "provider_start_unavailable",
        "The scheduled start reservation could not be reconciled.",
      );
    return proof;
  }

  private retainedProof(
    entry: JournalEntry,
    { proof_digest, route_key }: DelegationProviderStart,
    projectId?: string,
  ) {
    const saved = this.journal.providerStartProof(entry, proof_digest);
    if (!saved) return;
    const proof = delegatedProviderStartRoute.parse(JSON.parse(saved));
    if (
      proof.operation_id === entry.ownerOperationId &&
      proof.project_id === projectId &&
      proof.route_key === route_key &&
      hash(proof) === proof_digest
    )
      return proof;
  }

  async prepare(
    key: string,
    launch: ProviderLaunch,
    entry?: JournalEntry,
  ): Promise<PreparedProviderStart | undefined> {
    if (
      entry?.providerStartAuthority &&
      entry.providerStartAuthority !== this.authority
    )
      throw new ConversationError(
        "authority_changed",
        "The provider start belongs to a different Sentinel authority.",
      );
    const requirement = await this.requirement(key);
    const retained =
      requirement?.state === "required" ? requirement.retained : undefined;
    // A privately prepared owner key still requires its proof after a policy
    // withdrawal, even if the previous request was waiting for a reservation.
    if (
      requirement?.state !== "required" &&
      !entry?.providerStartAuthority &&
      !launch.required
    )
      return;
    if (!this.owner.prepareConversationStartRoute)
      throw new ConversationError(
        "provider_start_unavailable",
        "The conversation owner cannot verify the native provider route.",
      );
    const saved =
      retained && entry
        ? this.journal.providerStartProof(entry, retained.proof_digest)
        : undefined;
    let executable: DelegatedProviderStartRoute;
    try {
      executable = delegatedProviderStartRoute.parse(
        retained
          ? saved && JSON.parse(saved)
          : await this.owner.prepareConversationStartRoute({
              provider: launch.provider,
              environmentId: launch.environmentId,
              projectId: launch.projectId,
              cwd: launch.cwd,
              model: launch.model,
              ownerContext: launch.ownerContext,
              codexServerMode: launch.codexServerMode,
              operationId: key,
              delegated: launch.delegated,
              maxAge: this.maxAge,
            }),
      );
    } catch (error) {
      if (
        !(
          error instanceof ManagerHostError ||
          error instanceof z.ZodError ||
          error instanceof SyntaxError
        )
      )
        throw error;
      throw new ConversationError(
        "provider_start_unavailable",
        "The exact conversation provider route could not be verified.",
      );
    }
    const binding = {
      route_key: executable.route_key,
      proof_digest: hash(executable),
    };
    if (
      executable.provider !== launch.provider ||
      executable.operation_id !== key ||
      executable.environment_id !== launch.environmentId ||
      executable.project_id !== launch.projectId ||
      executable.model !== launch.model ||
      (launch.codexServerMode !== undefined &&
        executable.codex_server_mode !== launch.codexServerMode) ||
      (this.pairedWorkspace
        ? executable.cwd
        : await resolveWorkspaceDirectory(this.workspace, executable.cwd)) !==
        launch.cwd ||
      (!retained &&
        (executable.quota_evidence.max_age_seconds !== this.maxAge ||
          (launch.quotaFingerprint !== undefined &&
            executable.quota_evidence.fingerprint !==
              launch.quotaFingerprint))) ||
      (retained &&
        (retained.route_key !== binding.route_key ||
          retained.proof_digest !== binding.proof_digest))
    )
      throw new ConversationError(
        "provider_start_unavailable",
        "The provider route does not match the exact conversation startup.",
      );
    return { executable, binding };
  }

  async withdrawBatchMember(entry: JournalEntry, denialId?: string) {
    if (
      entry.providerStartAuthority !== this.authority ||
      !entry.policyDecisionId ||
      entry.ownerAttemptId ||
      (entry.kind !== "start" && entry.kind !== "native-start") ||
      (entry.status !== "pending" && entry.status !== "uncertain")
    )
      return;
    const address = this.address(entry.ownerOperationId);
    let confirmed: string | undefined;
    if (denialId) {
      // A missing owner receipt alone does not prove that a dispatch is safe
      // to close. Sentinel serializes this refusal with the exact reservation.
      const result = await this.policy.withdrawConversationProviderStart?.({
        ...address,
        decision_id: entry.policyDecisionId,
        denial_id: denialId,
      });
      confirmed = result?.denial_id;
    } else {
      // The withdrawal may have committed just before the bridge went away.
      const current = await this.requirement(entry.ownerOperationId);
      if (
        current?.state === "required" &&
        current.reservation_state === "unsubmitted" &&
        current.denial_id &&
        current.retained &&
        this.retainedProof(entry, current.retained)
      )
        confirmed = current.denial_id;
    }
    if (!confirmed) return;
    return this.journal.finish(entry, {
      status: "failed",
      // Report the refusal publicly, but prove the original caller with the
      // grant that owned the reservation. A denial never grants replay.
      withdrawnGrantId: entry.policyDecisionId,
      policyDecisionId: confirmed,
      providerStartReported: true,
      providerStartUnsubmitted: true,
      error: {
        code: "policy_denied",
        message: "Sentinel refused the waiting batch member before dispatch.",
      },
    });
  }

  async reserve(entry: JournalEntry, prepared: PreparedProviderStart) {
    const result = await this.reserveWithDetails(entry, prepared);
    return result.state === "waiting" &&
      result.reason === "startup_budget_changed"
      ? "budget_waiting"
      : result.state;
  }

  async reserveWithDetails(
    entry: JournalEntry,
    prepared: PreparedProviderStart,
  ) {
    if (
      !entry.policyDecisionId ||
      entry.providerStartAuthority !== this.authority ||
      !this.policy.reserveConversationProviderStart
    )
      throw new ConversationError(
        "provider_start_unavailable",
        "Sentinel did not authorize the provider start reservation.",
      );
    const result = await this.policy.reserveConversationProviderStart({
      ...this.address(entry.ownerOperationId),
      decision_id: entry.policyDecisionId,
      provider_start: prepared.binding,
    });
    if (!result || result.state === "unconfigured")
      throw new ConversationError(
        "provider_start_unavailable",
        "Sentinel did not reserve the verified provider route.",
      );
    return result;
  }

  async report(entry: JournalEntry) {
    const delegated = entry.kind === "delegate" && !entry.groupOperationId;
    if (
      (entry.kind !== "start" &&
        entry.kind !== "fork" &&
        entry.kind !== "resume" &&
        entry.kind !== "native-start" &&
        entry.kind !== "suite-chat" &&
        !delegated) ||
      entry.providerStartReported ||
      entry.providerStartAuthority !== this.authority
    )
      return entry;
    // A replacement preserves the conversation ID and starts a distinct worker.
    const execution =
      entry.status === "completed" || entry.kind === "suite-chat" || delegated
        ? entry.kind === "resume"
          ? entry.ownerAttemptId
          : entry.kind === "native-start"
            ? entry.executionId
            : entry.conversationId
        : undefined;
    if (!execution && !entry.providerStartUnsubmitted) return entry;
    try {
      const result = await this.policy.recordConversationProviderStart?.(
        this.address(entry.ownerOperationId),
        execution || undefined,
      );
      if (result?.state === (execution ? "started" : "unsubmitted"))
        return this.journal.markProviderStartReported(entry);
    } catch (error) {
      // Owner receipts remain readable while Sentinel is unavailable. An
      // unconfirmed reservation keeps its place until it can be reconciled.
      if (!(error instanceof SentinelPolicyError)) throw error;
    }
    return entry;
  }

  private address(key: string) {
    return { scope: hash(this.scope), route: this.owner.routeId, key };
  }
}
