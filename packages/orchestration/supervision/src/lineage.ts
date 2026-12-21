import { hash } from "@conductor/conversation/scope";
import { and, asc, eq, sql } from "drizzle-orm";
import { type Mandate, SupervisionError } from "./contracts.js";
import {
  type Monitor,
  monitorLinks,
  monitors,
  type SupervisionStore,
} from "./store.js";

type Database = SupervisionStore["db"];

export class MonitorLineage {
  constructor(
    private readonly db: Database,
    private readonly scope: string,
  ) {}

  parent(id: string) {
    return this.db
      .select()
      .from(monitorLinks)
      .where(eq(monitorLinks.childId, id))
      .get();
  }

  ancestors(monitor: Monitor): Monitor[] {
    const ancestors: Monitor[] = [];
    const seen = new Set([monitor.id]);
    let current = this.parent(monitor.id);
    while (current) {
      const next = current.parentId;
      if (seen.has(next))
        throw new SupervisionError(
          "supervision_cycle",
          "The monitor parent links contain a cycle.",
        );
      const ancestor = this.db
        .select()
        .from(monitors)
        .where(and(eq(monitors.id, next), eq(monitors.scope, this.scope)))
        .get();
      if (!ancestor)
        throw new SupervisionError(
          "scope",
          "The parent is outside this monitor's scope.",
        );
      ancestors.push(ancestor);
      seen.add(next);
      current = this.parent(next);
    }
    return ancestors;
  }

  descendants(id: string) {
    return this.db
      .select()
      .from(monitors)
      .where(
        and(
          eq(monitors.scope, this.scope),
          sql`${monitors.id} IN (
        WITH RECURSIVE subtree(id) AS (
          SELECT parent.child_id FROM monitor_links AS parent WHERE parent.parent_id = ${id}
          UNION
          SELECT link.child_id FROM monitor_links AS link JOIN subtree ON subtree.id = link.parent_id
        )
        SELECT id FROM subtree
      )`,
        ),
      )
      .orderBy(asc(monitors.sequence))
      .all();
  }

  stamp(ancestors: Monitor[]) {
    return ancestors.length
      ? hash(
          ancestors.map(({ id, generation, revision }) => [
            id,
            generation,
            revision,
          ]),
        )
      : null;
  }
}

export function withinParentLimits(
  child: Mandate["limits"],
  parent: Mandate["limits"],
) {
  if (
    child.maxEvaluations > parent.maxEvaluations ||
    child.maxActionsPerEvaluation > parent.maxActionsPerEvaluation ||
    (child.maxTimerWakesPerHour ?? Infinity) >
      (parent.maxTimerWakesPerHour ?? Infinity) ||
    (child.maxOperatorWakesPerHour ?? Infinity) >
      (parent.maxOperatorWakesPerHour ?? Infinity) ||
    (parent.deadline !== undefined &&
      (child.deadline === undefined || child.deadline > parent.deadline))
  )
    throw new SupervisionError(
      "scope",
      "The child monitor's limits must stay within its parent's limits.",
    );
}
