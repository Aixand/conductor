import {
  type AutomationOrigin,
  canonicalDigest,
  type OperationKind,
  OperationProjection,
  type OperationSnapshot,
  type OperationView,
  OperationViewError,
  operationKey,
  operationPageSchema,
  operationQuery,
  operationScope,
  operationSelection,
  operationSnapshot,
  operationViewId,
  operationWait,
  operationWaitTimeout,
  waitForObservation,
} from "@conductor/operations";
import {
  type OperationPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { z } from "zod";

export {
  type OperationView,
  operationView,
  operationViewJsonSchema,
} from "@conductor/operations";
export { operationQuery, operationSelection, operationWait };

export const operationEventsQuery = operationPageSchema.extend({
  id: operationViewId.optional(),
});
export const operationResultQuery = operationSelection.extend({
  offset: z.int().nonnegative().default(0),
});
export const operationOwnerEventsQuery = operationSelection.extend({
  after: z.int().nonnegative().default(0),
  limit: z.int().min(1).max(100).default(50),
});
export const operationControlHistoryQuery = operationPageSchema.extend({
  id: operationViewId,
});
export const operationCancel = operationSelection.extend({
  key: operationKey,
  expectedRevision: z.int().positive(),
});

export type OperationSource = {
  kind: OperationKind;
  /** Immutable, scoped owner binding supplied by the host. */
  binding: string;
  changes(
    after: number,
    limit: number,
  ): { cursor: number; snapshot: OperationSnapshot }[];
  observe(view: OperationView): Promise<OperationSnapshot>;
  automationOrigin?(view: OperationView): AutomationOrigin | undefined;
  /** The owner authorizes every disclosure, including after a prior successful read. */
  requiresLiveResult?: boolean;
  result?(view: OperationView): unknown | Promise<unknown>;
  events?(
    view: OperationView,
    after: number,
    limit: number,
  ): unknown | Promise<unknown>;
  canCancel?(snapshot: OperationSnapshot): boolean;
  cancel?(view: OperationView, ownerKey: string): Promise<void>;
};

function code(error: unknown) {
  return error instanceof Error &&
    "code" in error &&
    typeof error.code === "string"
    ? error.code.slice(0, 128)
    : "owner_unavailable";
}

const review = z.object({ approval_id: z.uuid() });
const reviewError = z.object({
  decision: review.optional(),
  details: review.optional(),
});

function pendingApproval(error: unknown) {
  if (code(error) !== "policy_approval_required") return undefined;
  const pending = reviewError.safeParse(error).data;
  return pending?.decision?.approval_id ?? pending?.details?.approval_id;
}

function unavailable(error: unknown) {
  const approvalId = pendingApproval(error);
  return {
    state: "unavailable" as const,
    code: code(error),
    ...(approvalId && { approvalId }),
  };
}

function snapshotFrom(view: OperationView) {
  const {
    schema: _,
    id: _id,
    kind: _kind,
    revision: _revision,
    observedAt: _at,
    availability: _availability,
    canCancel: _canCancel,
    cancellation: _cancellation,
    ...snapshot
  } = view;
  return snapshot;
}

const importLimit = 100;

/** Common reads and controls use the configured sources' original journals and owner APIs. */
export class OperationManagement {
  private readonly projection: OperationProjection;
  private readonly sources = new Map<string, OperationSource>();
  private readonly scope: string;
  private readonly accessPolicy?: OperationPolicy;

  constructor(options: {
    directory: string;
    scope: string;
    sources: readonly OperationSource[];
    retention?: number;
    now?: () => number;
    accessPolicy?: OperationPolicy;
  }) {
    this.scope = operationScope.parse(options.scope);
    this.accessPolicy = options.accessPolicy;
    for (const source of options.sources) {
      operationKey.parse(source.binding);
      if (this.sources.has(source.binding) || source.binding === "__retention")
        throw new OperationViewError(
          "source_binding",
          "Each operation source must use a unique binding.",
        );
      this.sources.set(source.binding, source);
    }
    const retention = z
      .int()
      .min(1)
      .max(100_000)
      .parse(options.retention ?? 10_000);
    this.projection = new OperationProjection(
      options.directory,
      this.scope,
      retention,
      options.now,
    );
  }

  close() {
    this.projection.close();
  }

  get eventBinding() {
    return `operation-events:${canonicalDigest(this.scope)}`;
  }

  private unprotected() {
    if (this.accessPolicy)
      throw new OperationViewError(
        "policy_required",
        "Use the asynchronous authorized operation read.",
      );
  }

  private async authorizeAccess(
    action: string,
    input: Record<string, unknown>,
    source?: OperationSource,
  ) {
    if (!this.accessPolicy) return;
    const query = z.record(z.string(), z.json()).parse(input);
    const id = operationViewId.safeParse(query.id);
    const scoped = id.success ? this.address(id.data) : undefined;
    const route =
      source?.binding ?? scoped?.source.binding ?? this.eventBinding;
    const operation = `operations.${action.replaceAll("-", "_")}`;
    const target = scoped?.view.id ?? this.scope;
    await this.accessPolicy.authorize({
      operation,
      operationKey: source
        ? `${action}:source:${canonicalDigest(route)}`
        : `${action}:${id.success ? id.data : "scope"}`,
      scope: this.scope,
      route,
      target,
      intentDigest: canonicalDigest([
        operation,
        this.scope,
        route,
        target,
        query,
      ]),
      parameters: { query },
      context: {
        data_classification: source
          ? "operation_metadata"
          : scoped
            ? action === "result"
              ? "operation_result"
              : action === "owner-events"
                ? "owner_events"
                : "operation_diagnostics"
            : "operation_index",
        operation_kind: source?.kind ?? scoped?.view.kind ?? null,
        owner_kind: scoped?.view.owner.kind ?? null,
        owner_id: scoped?.view.owner.id ?? null,
        owner_route_id: source?.binding ?? scoped?.view.owner.route ?? null,
        requested_kind: query.kind ?? null,
      },
    });
  }

  private async readableBindings(
    action: string,
    query: Record<string, unknown>,
  ) {
    await this.authorizeAccess(action, query);
    if (!this.accessPolicy) return [...this.sources.keys()];
    if (typeof query.id === "string")
      return [this.address(query.id).source.binding];
    const bindings: string[] = [];
    for (const source of this.sources.values()) {
      if (query.kind && query.kind !== source.kind) continue;
      try {
        await this.authorizeAccess(action, query, source);
        bindings.push(source.binding);
      } catch (error) {
        // An explicit refusal hides the entire source. An outage or pending
        // review cannot be presented as an empty or complete result.
        if (
          !(
            error instanceof SentinelPolicyError &&
            error.code === "policy_denied"
          )
        )
          throw error;
      }
    }
    return bindings;
  }

  synchronize() {
    this.unprotected();
    return this.importSources([...this.sources.keys()]);
  }

  private sourceKinds(bindings: readonly string[]) {
    if (!this.accessPolicy) return undefined;
    return Object.fromEntries(
      bindings.map((binding) => [binding, this.sources.get(binding)?.kind]),
    );
  }

  private importSources(bindings: readonly string[]) {
    const statuses = [];
    for (const binding of bindings) {
      const source = this.sources.get(binding);
      if (!source) continue;
      try {
        const after = this.projection.position(binding);
        const page = source.changes(after, importLimit + 1);
        const changes = page
          .slice(0, importLimit)
          .map(({ cursor, snapshot }) => ({
            cursor,
            snapshot: operationSnapshot.parse(snapshot),
          }));
        this.projection.import(
          binding,
          source.kind,
          after,
          changes,
          Boolean(source.cancel),
          source.canCancel,
        );
        statuses.push({
          kind: source.kind,
          binding,
          hasMore: page.length > importLimit,
        });
      } catch (error) {
        statuses.push({
          kind: source.kind,
          binding,
          hasMore: false,
          code: code(error),
        });
      }
    }
    return statuses;
  }

  list(input: z.input<typeof operationQuery> = {}) {
    this.unprotected();
    return this.listPage(operationQuery.parse(input), [...this.sources.keys()]);
  }

  async readList(input: z.input<typeof operationQuery> = {}) {
    const query = operationQuery.parse(input);
    return this.listPage(query, await this.readableBindings("list", query));
  }

  private listPage(query: z.output<typeof operationQuery>, bindings: string[]) {
    const sources = this.importSources(bindings);
    const page = this.projection.list(
      query,
      bindings,
      this.sourceKinds(bindings),
    );
    return {
      ...page,
      operations: this.accessPolicy
        ? page.operations.map(metadata)
        : page.operations,
      sources: this.accessPolicy ? sources.map(sourceStatus) : sources,
    };
  }

  recorded(id: string) {
    this.unprotected();
    return this.address(id).view;
  }

  validateReference(id: string) {
    if (!this.accessPolicy) this.address(id);
    else operationViewId.parse(id);
  }

  async inspect(id: string) {
    const query = operationSelection.parse({ id });
    await this.authorizeAccess("inspect", query);
    return this.refresh(id);
  }

  private async refresh(id: string) {
    const { source, view } = this.address(id);
    try {
      const latest = operationSnapshot.parse(await source.observe(view));
      if (latest.key !== view.key)
        throw new OperationViewError(
          "owner_conflict",
          "The owner returned evidence for another operation.",
        );
      return this.projection.observe(
        source.binding,
        source.kind,
        latest,
        { state: "available" },
        Boolean(source.cancel) && (source.canCancel?.(latest) ?? true),
        view.revision,
      );
    } catch (error) {
      const recorded = this.projection.observe(
        source.binding,
        source.kind,
        snapshotFrom(view),
        { state: "unavailable", code: code(error) },
        view.canCancel,
        view.revision,
      );
      // Share the pending review only with this caller, never through the change feed.
      const availability = unavailable(error);
      return availability.approvalId &&
        recorded.availability.state === "unavailable" &&
        recorded.availability.code === availability.code
        ? { ...recorded, availability }
        : recorded;
    }
  }

  async result(input: z.input<typeof operationResultQuery>) {
    const { id, offset } = operationResultQuery.parse(input);
    await this.authorizeAccess("result", { id, offset });
    const { source } = this.address(id);
    const operation = await this.refresh(id);
    // A projection created by a previous version can still contain owner-only results.
    if (source.requiresLiveResult) this.projection.forgetResult(id);
    if (!source.result || operation.result !== "available")
      return { operation, result: null };
    try {
      const result = await source.result(operation);
      const serialized = JSON.stringify(result ?? null);
      if (
        !source.requiresLiveResult &&
        result !== undefined &&
        result !== null &&
        operation.settled
      )
        this.projection.retainResult(id, serialized, !operation.reconcilable);
      return { operation, ...resultPage(serialized, offset) };
    } catch (error) {
      const failure = code(error);
      const offline = [
        "runner_connection",
        "runner_timeout",
        "host_unavailable",
        "manager_connection",
        "manager_timeout",
      ].includes(failure);
      // A refused read must not become available again if the next retry is offline.
      if (!offline) this.projection.forgetResult(id);
      const retained =
        offline && !source.requiresLiveResult
          ? this.projection.retainedResult(id)
          : undefined;
      return {
        operation,
        ...(retained ? resultPage(retained, offset) : { result: null }),
        retained: Boolean(retained),
        availability: unavailable(error),
      };
    }
  }

  events(input: z.input<typeof operationEventsQuery> = {}) {
    const { id, after, limit } = operationEventsQuery.parse(input);
    this.unprotected();
    if (id) this.address(id);
    return this.eventPage({ id, after, limit }, [...this.sources.keys()]);
  }

  async readEvents(input: z.input<typeof operationEventsQuery> = {}) {
    const query = operationEventsQuery.parse(input);
    return this.eventPage(query, await this.readableBindings("events", query));
  }

  async follow(input: z.input<typeof operationEventsQuery>, timeoutMs: number) {
    operationWaitTimeout.parse(timeoutMs);
    const query = operationEventsQuery.parse(input);
    const read = async () =>
      this.eventPage(
        query,
        await this.readableBindings("follow", { ...query, timeoutMs }),
      );
    const initial = await read();
    if (initial.events.length || initial.gap)
      return { timedOut: false, ...initial };
    if (query.id) {
      const view = this.address(query.id).view;
      const observed = await this.waitAuthorized({
        id: query.id,
        condition: "changed",
        revision: view.revision,
        timeoutMs,
      });
      const latest = await read();
      return {
        timedOut: observed.timedOut && !latest.events.length && !latest.gap,
        ...latest,
      };
    }
    const observed = await waitForObservation(
      read,
      (page) => Boolean(page.events.length || page.gap),
      timeoutMs,
    );
    return {
      timedOut: observed.timedOut,
      ...(observed.observation ?? (await read())),
    };
  }

  async automationEvents(query: { id: string; after: number; limit: number }) {
    let page = await this.readEvents(query);
    const { source, view } = this.address(query.id);
    if (
      !page.events.length &&
      !page.gap &&
      (!view.settled || view.reconcilable)
    ) {
      await this.waitAuthorized({
        id: query.id,
        condition: "changed",
        revision: view.revision,
        timeoutMs: 300,
      });
      page = await this.readEvents(query);
    }
    const origin = page.events.some(
      ({ operation }) => !operation.eventLineage && !operation.automationOrigin,
    )
      ? (view.automationOrigin ?? source.automationOrigin?.(view))
      : undefined;
    return { page, origin };
  }

  private eventPage(
    { id, after, limit }: z.output<typeof operationEventsQuery>,
    bindings: string[],
  ) {
    const sources = this.importSources(bindings);
    const page = this.projection.events(
      after,
      limit,
      bindings,
      id,
      this.sourceKinds(bindings),
    );
    if (!this.accessPolicy || id) return { ...page, sources };
    return {
      ...page,
      events: page.events.map((event) => ({
        ...event,
        operation: metadata(event.operation),
      })),
      sources: sources.map(sourceStatus),
    };
  }

  async ownerEvents(input: z.input<typeof operationOwnerEventsQuery>) {
    const { id, after, limit } = operationOwnerEventsQuery.parse(input);
    await this.authorizeAccess("owner-events", { id, after, limit });
    const { source, view } = this.address(id);
    if (!source.events)
      throw new OperationViewError(
        "unsupported",
        "This owner has no operation event page.",
      );
    try {
      return {
        owner: view.owner,
        page: await source.events(view, after, limit),
      };
    } catch (error) {
      return {
        owner: view.owner,
        page: null,
        availability: unavailable(error),
      };
    }
  }

  controlHistory(input: z.input<typeof operationControlHistoryQuery>) {
    this.unprotected();
    const { id, after, limit } = operationControlHistoryQuery.parse(input);
    this.address(id);
    return this.projection.cancellationHistory(id, after, limit);
  }

  async readControlHistory(
    input: z.input<typeof operationControlHistoryQuery>,
  ) {
    const { id, after, limit } = operationControlHistoryQuery.parse(input);
    await this.authorizeAccess("controls", { id, after, limit });
    this.address(id);
    return this.projection.cancellationHistory(id, after, limit);
  }

  async wait(input: z.input<typeof operationWait>) {
    const request = operationWait.parse(input);
    await this.authorizeAccess("wait", request);
    const result = await this.waitAuthorized(request);
    if (this.accessPolicy?.enforcementIdentity)
      await this.authorizeAccess("wait", request);
    return result;
  }

  private async waitAuthorized(request: z.output<typeof operationWait>) {
    const initial = this.address(request.id).view;
    const outcome = await waitForObservation(
      () => this.refresh(request.id),
      (view) => {
        switch (request.condition) {
          case "admitted":
            return view.admitted || view.settled;
          case "settled":
            return view.settled;
          case "result":
            return view.result === "available" || view.settled;
          case "changed":
            return view.revision > (request.revision ?? 0);
        }
      },
      request.timeoutMs,
    );
    return {
      timedOut: outcome.timedOut,
      operation: outcome.observation ?? initial,
      cursor: this.projection.latest(request.id),
    };
  }

  async cancel(input: z.input<typeof operationCancel>) {
    const request = operationCancel.parse(input);
    await this.authorizeAccess("cancel", request);
    const { source } = this.address(request.id);
    if (!source.cancel)
      throw new OperationViewError(
        "unsupported",
        "This owner has no cancellation route.",
      );
    const pending = this.projection.requestCancellation(
      request.id,
      request.key,
      request.expectedRevision,
    );
    if (
      pending.receipt?.state === "acknowledged" ||
      pending.receipt?.state === "rejected"
    )
      return {
        receipt: pending.receipt,
        operation: await this.refresh(request.id),
      };
    const ownerKey =
      pending.receipt?.ownerKey ??
      `control:${canonicalDigest([this.scope, request.id, request.key])}`;
    let approvalId: string | undefined;
    let receipt: NonNullable<OperationView["cancellation"]>;
    try {
      await source.cancel(pending.view, ownerKey);
      receipt = { key: request.key, ownerKey, state: "acknowledged" };
    } catch (error) {
      const detail = code(error);
      approvalId = pendingApproval(error);
      receipt = {
        key: request.key,
        ownerKey,
        state: [
          "scope",
          "conflict",
          "revision_conflict",
          "child_submitted",
          "policy_denied",
          "unsupported",
          "not_found",
          "state",
        ].includes(detail)
          ? "rejected"
          : "uncertain",
        code: detail,
      };
    }
    const recorded = this.projection.finishCancellation(request.id, receipt);
    return {
      receipt: recorded,
      ...(recorded.code === "policy_approval_required" &&
        approvalId && { approvalId }),
      operation: await this.refresh(request.id),
    };
  }

  private address(id: string) {
    const key = operationViewId.parse(id);
    const read = () => this.projection.read(key);
    let row = read();
    if (!row && !this.accessPolicy) {
      this.importSources([...this.sources.keys()]);
      row = read();
    }
    const source = row && this.sources.get(row.binding);
    if (
      !row ||
      !source ||
      (this.accessPolicy &&
        (row.body.owner.route !== source.binding ||
          row.body.kind !== source.kind))
    )
      throw new OperationViewError(
        "not_found",
        "No operation in this authorized scope has that identity.",
      );
    return { source, view: row.body };
  }
}

function sourceStatus(source: {
  kind: OperationKind;
  binding: string;
  hasMore: boolean;
  code?: string;
}) {
  const { kind, binding, hasMore, code } = source;
  return { kind, binding, hasMore, ...(code && { code: "owner_unavailable" }) };
}

function metadata(view: OperationView): OperationView {
  const {
    detail: _,
    automationOrigin: _origin,
    eventLineage: _lineage,
    ...visible
  } = view;
  return {
    ...visible,
    links: view.links.filter((link) => link.target.route === view.owner.route),
    cancellation: null,
    availability:
      view.availability.state === "unavailable"
        ? { state: "unavailable", code: "owner_unavailable" }
        : view.availability,
  };
}

function resultPage(serialized: string, offset: number) {
  const limit = 32_000;
  if (!offset && serialized.length <= limit)
    return { result: JSON.parse(serialized) as unknown };
  const end = Math.min(offset + limit, serialized.length);
  const boundary = serialized.charCodeAt(end);
  const next = boundary >= 0xdc00 && boundary <= 0xdfff ? end - 1 : end;
  return {
    result: null,
    page: {
      text: serialized.slice(offset, next),
      nextOffset: next < serialized.length ? next : null,
    },
  };
}
