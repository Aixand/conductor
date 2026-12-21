import { canonicalDigest } from "@conductor/operations";
import {
  type Binding,
  type Data,
  denied,
  type WorkerScope,
} from "./host-owner.js";
import type { Runtime } from "./host-runtime.js";
import { ProposalCommands } from "./proposal-commands.js";
import { PlannerConnection } from "./proposal-planner.js";
import { ProposalStore } from "./proposal-store.js";

export class ProposalService {
  private readonly store: ProposalStore;
  private readonly planner = new PlannerConnection();
  close() {
    this.planner.close();
  }
  constructor(readonly runtime: Runtime) {
    this.store = new ProposalStore(runtime.journal.db);
  }
  private async session(binding: Binding) {
    await this.runtime.check(binding);
    return new ProposalCommands(
      this.runtime,
      binding,
      this.store,
      this.planner,
    );
  }
  async execute(
    binding: Binding,
    action: string,
    input: Data,
    signal: AbortSignal,
  ): Promise<Data> {
    signal.throwIfAborted();
    return (await this.session(binding)).execute(action, input, signal);
  }
  async propose(
    binding: Binding,
    input: Data,
    worker: WorkerScope,
  ): Promise<Data> {
    if (!worker.actorId || !worker.principalId) denied();
    const key = canonicalDigest([
      worker.principalId,
      worker.actorId,
      worker.attemptId,
      worker.assignmentId,
      worker.assignmentVersion,
      input.operationKey,
    ]);
    return (await this.session(binding)).stage(input, worker, key);
  }
  async reconcile(binding: Binding) {
    await (await this.session(binding)).reconcile();
  }
  async receipt(binding: Binding, key: string): Promise<Data | null> {
    return (await this.session(binding)).receipt(key);
  }
}
