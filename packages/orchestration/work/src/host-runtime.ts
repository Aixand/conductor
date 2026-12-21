import { lstatSync, readFileSync, realpathSync } from "node:fs";
import { isAbsolute } from "node:path";
import { canonicalDigest, operationScope } from "@conductor/operations";
import { z } from "zod";
import { AgentBroker } from "./agent-broker.js";
import { WorkCoordinator } from "./coordinator.js";
import { recoverBudget, runBudget } from "./host-budget.js";
import { HostJournal } from "./host-journal.js";
import { BindingLease } from "./host-lease.js";
import {
  type Binding,
  bindingSchema,
  configured,
  conflict,
  denied,
  HostError,
  OwnerChannel,
  profileSchema,
  verifyDirectory,
} from "./host-owner.js";
import { Governance } from "./host-policy.js";
import type { CoordinatorOptions } from "./plan-contracts.js";
import { ProposalService } from "./proposals.js";

const snapshot = z.object({
  workItemId: z.uuid(),
  parentId: z.uuid().nullable(),
  version: z.int().positive(),
  priorityRank: z.number(),
  plannedStartAt: z.string().nullish(),
  disposition: z.string(),
  maturity: z.string(),
  origin: z.string(),
  statusCategory: z.string(),
  restrictedPrerequisites: z.boolean(),
  truncated: z.literal(false),
  assignments: z.array(
    z.object({
      id: z.uuid(),
      version: z.int().positive(),
      actorId: z.uuid(),
      role: z.string(),
      active: z.boolean(),
    }),
  ),
  collectionIds: z.array(z.uuid()),
});
export const projectSchema = z.object({
  id: z.uuid(),
  title: z.string(),
  ancestorIds: z.array(z.uuid()),
});
type SavedBinding = {
  revision: number;
  root: string;
  ancestors: string;
  repository: string;
  detached: number;
  body: string;
};
export class Runtime {
  readonly directory = configured("CONDUCTOR_STATE_DIR");
  readonly journal = new HostJournal(this.directory);
  readonly auth: Governance;
  readonly agents: AgentBroker;
  readonly proposals: ProposalService;
  readonly reviewer = process.env.CONDUCTOR_WORK_REVIEW_TOKEN;
  private closed = false;
  private live = new Map<
    string,
    { coordinator: WorkCoordinator; lease: BindingLease }
  >();
  constructor(readonly owner: OwnerChannel) {
    this.auth = new Governance(owner, this.journal);
    this.proposals = new ProposalService(this);
    this.agents = new AgentBroker(this);
  }
  key(id: string) {
    return canonicalDigest([
      this.auth.identity,
      this.auth.scope,
      this.owner.profile.ownerProfileId,
      this.owner.principalId,
      id,
    ]);
  }
  saved(id: string) {
    return this.journal.db
      .prepare("SELECT * FROM bindings WHERE authority=?")
      .get(this.key(id)) as SavedBinding | undefined;
  }
  private ensureIdle(id: string) {
    const saved = this.saved(id);
    if (!saved || saved.detached) return;
    const cached = this.live.get(id);
    const old = bindingSchema.parse(JSON.parse(saved.body));
    if (!cached && this.owner.profile.mode !== "managed") return;
    const coordinator =
      cached?.coordinator ?? this.makeCoordinator(old, () => false);
    try {
      if (!coordinator.canDetach())
        conflict(
          "Reconcile active attempts and schedules before changing this link.",
        );
    } finally {
      if (!cached) coordinator.close();
    }
  }
  detach(id: string, revision: number) {
    const row = this.saved(id);
    if (row && row.revision > revision) conflict();
    this.ensureIdle(id);
    this.journal.db
      .prepare(
        "UPDATE bindings SET detached=1 WHERE authority=? AND revision<=?",
      )
      .run(this.key(id), revision);
    this.drop(id);
  }
  drop(id: string) {
    const entry = this.live.get(id);
    entry?.lease.revoke();
    this.live.delete(id);
    entry?.coordinator.close();
  }
  activate(binding: Binding, ancestors: string[], revalidate = false) {
    const old = this.saved(binding.bindingId);
    if (old && (old.detached || old.revision > binding.bindingRevision))
      conflict();
    if (
      old &&
      !revalidate &&
      (old.revision !== binding.bindingRevision ||
        old.root !== binding.rootWorkItemId ||
        old.repository !== binding.repositoryId ||
        old.ancestors !== JSON.stringify(ancestors))
    )
      conflict();
    if (old && revalidate && old.root !== binding.rootWorkItemId) conflict();
    if (revalidate) {
      this.ensureIdle(binding.bindingId);
      this.drop(binding.bindingId);
    }
    this.journal.db
      .prepare("INSERT OR REPLACE INTO bindings VALUES(?,?,?,?,?,0,?)")
      .run(
        this.key(binding.bindingId),
        binding.bindingRevision,
        binding.rootWorkItemId,
        JSON.stringify(ancestors),
        binding.repositoryId,
        JSON.stringify(binding),
      );
  }
  active(binding: Binding) {
    if (this.closed) return false;
    try {
      this.owner.check();
      verifyDirectory(binding);
      const saved = this.saved(binding.bindingId);
      return (
        !!saved &&
        !saved.detached &&
        saved.revision === binding.bindingRevision &&
        saved.body === JSON.stringify(binding)
      );
    } catch {
      return false;
    }
  }
  async check(binding: Binding) {
    if (!binding.rootWorkItemId || !this.active(binding))
      return this.stale(binding);
    const project = projectSchema.parse(
      await this.owner.call(binding, "project.get", {}),
    );
    if (
      !this.active(binding) ||
      project.id !== binding.rootWorkItemId ||
      this.saved(binding.bindingId)?.ancestors !==
        JSON.stringify(project.ancestorIds)
    )
      return this.stale(binding);
    return project;
  }
  stale(binding: Binding): never {
    const entry = this.live.get(binding.bindingId);
    entry?.lease.revoke();
    throw new HostError(
      "stale_binding",
      409,
      "The Work project identity or hierarchy changed. Revalidate the link.",
    );
  }
  coordinator(binding: Binding) {
    if (this.owner.profile.mode !== "managed" || !this.active(binding))
      return denied();
    const id = binding.bindingId;
    let entry = this.live.get(id);
    if (!entry) {
      const lease = new BindingLease(async () => {
        const project = await this.check(binding);
        await this.auth.permit(
          binding,
          "bindings.renew",
          { ancestors: project.ancestorIds },
          project,
        );
      });
      const coordinator = this.makeCoordinator(
        binding,
        () => this.active(binding) && lease.active(),
        lease,
      );
      entry = { coordinator, lease };
      this.live.set(id, entry);
    }
    entry.lease.renew();
    return entry.coordinator;
  }
  executeCoordinator(
    binding: Binding,
    action: string,
    input: unknown,
    signal: AbortSignal,
  ) {
    const coordinator = this.coordinator(binding);
    const execute = () => coordinator.execute(action, input);
    if (
      ![
        "plans.preview",
        "plans.approve",
        "plans.start",
        "runs.resume",
        "runs.retry",
      ].includes(action)
    )
      return execute();
    const entry = this.live.get(binding.bindingId) ?? denied();
    return entry.lease.validate(signal, execute);
  }
  makeCoordinator(
    binding: Binding,
    active: () => boolean,
    lease?: BindingLease,
  ) {
    const { auth, owner } = this;
    const root = binding.rootWorkItemId ?? denied();
    const repository = owner.profile.repositories[binding.suiteProjectId];
    if (
      repository &&
      realpathSync.native(repository.directory) !== binding.directory
    )
      denied();
    const options: CoordinatorOptions = {
      directory: this.directory,
      binding: {
        bindingId: binding.bindingId,
        bindingRevision: binding.bindingRevision,
        rootWorkItemId: root,
        workspaceId: owner.workspaceId,
        conductorScope: auth.scope,
        sentinelProjectId: auth.project,
        repositoryId: binding.repositoryId,
      },
      principal: owner.principalId,
      owner: owner.execution(binding, active, lease),
      workspace: binding.directory,
      targets: owner.profile.targets,
      repository: repository
        ? {
            ...repository,
            directory: binding.directory,
            repositoryId: binding.repositoryId,
          }
        : undefined,
      isActive: active,
      authorize: async (operation, facts) => {
        if (!active()) denied();
        await this.check(binding);
        const access = await owner.call(binding, "access", {});
        if (
          !operation.endsWith(".inspect") &&
          !z
            .array(z.string())
            .parse(access.capabilities)
            .includes("workspace.write")
        )
          denied();
        const id = await auth.authorize(binding, operation, facts);
        if (!active()) denied();
        return id;
      },
      query: async (input) => {
        await lease?.checkpoint();
        if (!active()) denied();
        const page = z
          .object({
            items: z.array(snapshot),
            nextCursor: z.string().nullable(),
          })
          .parse(await owner.call(binding, "items.query", input));
        await auth.permit(binding, "items.query", input, page, {
          purpose: "plan_snapshot",
        });
        return page;
      },
      onAttempt: (input) => this.agents.attempt(binding, input),
      recoverBudget: async (input) => {
        if (!active()) denied();
        await this.check(binding);
        return recoverBudget(this, binding, input);
      },
      budget: async (action, input) => {
        if (!active()) denied();
        await this.check(binding);
        return runBudget(this, binding, action, input);
      },
      evidence: async ({ operationKey, ...input }, guard) => {
        if (!active()) denied();
        await owner.preflight(binding, "evidence.register");
        await auth.permit(binding, "evidence.register", {
          operationKey,
          ...input,
        });
        await guard?.();
        if (!active()) denied();
        return z
          .object({ evidenceIds: z.array(z.uuid()) })
          .parse(
            await owner.call(binding, "evidence.register", input, operationKey),
          );
      },
    };
    return new WorkCoordinator(options);
  }
  close() {
    if (this.closed) return;
    this.closed = true;
    for (const id of this.live.keys()) this.drop(id);
    this.agents.close();
    this.proposals.close();
    this.owner.close();
    this.journal.close();
  }
}
const settings = z.strictObject({
  version: z.literal(1),
  profile: profileSchema,
  binding: bindingSchema,
  conductorScope: operationScope,
  sentinelProjectId: operationScope,
});
function readSettings(path: string) {
  const file = lstatSync(path);
  if (
    !isAbsolute(path) ||
    !file.isFile() ||
    file.size > 1024 * 1024 ||
    (process.platform !== "win32" &&
      (file.uid !== process.getuid?.() || (file.mode & 0o022) !== 0))
  )
    return denied();
  return settings.parse(JSON.parse(readFileSync(path, "utf8")));
}
export async function openConfiguredCoordinator(): Promise<WorkCoordinator> {
  const path = configured("CONDUCTOR_WORK_BINDING_FILE");
  const input = readSettings(path);
  const owner = new OwnerChannel(input.profile);
  const runtime = new Runtime(owner);
  try {
    if (
      input.conductorScope !== runtime.auth.scope ||
      input.sentinelProjectId !== runtime.auth.project
    )
      denied();
    await owner.connect();
    const binding = input.binding;
    const project = await runtime.check(binding);
    await runtime.auth.permit(binding, "project.get", {}, project);
    const digest = canonicalDigest(input);
    const coordinator = runtime.makeCoordinator(binding, () => {
      try {
        return (
          canonicalDigest(readSettings(path)) === digest &&
          runtime.active(binding)
        );
      } catch {
        return false;
      }
    });
    const close = coordinator.close.bind(coordinator);
    coordinator.close = () => {
      close();
      runtime.close();
    };
    return coordinator;
  } catch (error) {
    runtime.close();
    throw error;
  }
}
