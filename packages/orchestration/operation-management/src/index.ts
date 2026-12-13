import {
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
  waitForObservation,
} from "@conductor/operations";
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

  constructor(options: {
    directory: string;
    scope: string;
    sources: readonly OperationSource[];
    retention?: number;
    now?: () => number;
  }) {
    this.scope = operationScope.parse(options.scope);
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

  synchronize() {
    const statuses = [];
    for (const [binding, source] of this.sources) {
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
    const query = operationQuery.parse(input);
    const sources = this.synchronize();
    return {
      ...this.projection.list(query, [...this.sources.keys()]),
      sources,
    };
  }

  recorded(id: string) {
    return this.address(id).view;
  }

  async inspect(id: string) {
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
      return this.projection.observe(
        source.binding,
        source.kind,
        snapshotFrom(view),
        { state: "unavailable", code: code(error) },
        view.canCancel,
        view.revision,
      );
    }
  }

  async result(input: z.input<typeof operationResultQuery>) {
    const { id, offset } = operationResultQuery.parse(input);
    const { source } = this.address(id);
    const operation = await this.inspect(id);
    if (!source.result || operation.result !== "available")
      return { operation, result: null };
    try {
      const result = await source.result(operation);
      const serialized = JSON.stringify(result ?? null);
      if (result !== undefined && result !== null && operation.settled)
        this.projection.retainResult(id, serialized, !operation.reconcilable);
      return { operation, ...resultPage(serialized, offset) };
    } catch (error) {
      const retained = this.projection.retainedResult(id);
      return {
        operation,
        ...(retained ? resultPage(retained, offset) : { result: null }),
        retained: Boolean(retained),
        availability: { state: "unavailable", code: code(error) },
      };
    }
  }

  events(input: z.input<typeof operationEventsQuery> = {}) {
    const { id, after, limit } = operationEventsQuery.parse(input);
    if (id) this.address(id);
    const sources = this.synchronize();
    return {
      ...this.projection.events(after, limit, [...this.sources.keys()], id),
      sources,
    };
  }

  async ownerEvents(input: z.input<typeof operationOwnerEventsQuery>) {
    const { id, after, limit } = operationOwnerEventsQuery.parse(input);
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
        availability: { state: "unavailable", code: code(error) },
      };
    }
  }

  controlHistory(input: z.input<typeof operationControlHistoryQuery>) {
    const { id, after, limit } = operationControlHistoryQuery.parse(input);
    this.address(id);
    return this.projection.cancellationHistory(id, after, limit);
  }

  async wait(input: z.input<typeof operationWait>) {
    const request = operationWait.parse(input);
    const initial = this.recorded(request.id);
    const outcome = await waitForObservation(
      () => this.inspect(request.id),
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
        operation: await this.inspect(request.id),
      };
    const ownerKey =
      pending.receipt?.ownerKey ??
      `control:${canonicalDigest([this.scope, request.id, request.key])}`;
    let receipt: NonNullable<OperationView["cancellation"]>;
    try {
      await source.cancel(pending.view, ownerKey);
      receipt = { key: request.key, ownerKey, state: "acknowledged" };
    } catch (error) {
      const detail = code(error);
      receipt = {
        key: request.key,
        ownerKey,
        state: [
          "scope",
          "conflict",
          "revision_conflict",
          "unsupported",
          "not_found",
          "state",
        ].includes(detail)
          ? "rejected"
          : "uncertain",
        code: detail,
      };
    }
    return {
      receipt: this.projection.finishCancellation(request.id, receipt),
      operation: await this.inspect(request.id),
    };
  }

  private address(id: string) {
    const key = operationViewId.parse(id);
    const read = () => this.projection.read(key);
    let row = read();
    if (!row) {
      this.synchronize();
      row = read();
    }
    const source = row && this.sources.get(row.binding);
    if (!row || !source)
      throw new OperationViewError(
        "not_found",
        "No operation in this authorized scope has that identity.",
      );
    return { source, view: row.body };
  }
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
