import type Database from "better-sqlite3";

export type FeedChange = {
  sequence: number;
  key: string;
  kind: string;
  evidence: string;
};

/** The owning journal calls this in its migration transaction. Expressions are static SQL. */
export function installOperationFeed(
  sqlite: Database.Database,
  table: string,
  columns: {
    scope: string;
    route: string;
    kind: string;
    key: string;
    evidence: string;
  },
  replace = false,
) {
  if (!/^[a-z][a-z_]*$/u.test(table))
    throw new Error("Invalid operation feed table.");
  const install = sqlite
    .prepare("SELECT 1 FROM sqlite_master WHERE type = 'trigger' AND name = ?")
    .get(`${table}_operation_insert`);
  if (install && !replace) return;
  if (install)
    sqlite.exec(
      `DROP TRIGGER ${table}_operation_insert; DROP TRIGGER ${table}_operation_update;`,
    );
  const capture = `INSERT INTO operation_feed(scope, route, kind, operation_key, evidence)
    VALUES (${columns.scope}, ${columns.route}, ${columns.kind}, ${columns.key}, ${columns.evidence})`;
  const backfill = (expression: string) =>
    expression.replaceAll("NEW.", "record.");
  sqlite.exec(`
    CREATE TABLE IF NOT EXISTS operation_feed (
      sequence INTEGER PRIMARY KEY AUTOINCREMENT,
      scope TEXT NOT NULL, route TEXT NOT NULL, kind TEXT NOT NULL,
      operation_key TEXT NOT NULL, evidence TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS operation_feed_route ON operation_feed(scope, route, sequence);
    ${
      install
        ? ""
        : `INSERT INTO operation_feed(scope, route, kind, operation_key, evidence)
      SELECT ${Object.values(columns).map(backfill).join(", ")} FROM ${table} record ORDER BY record.rowid;`
    }
    CREATE TRIGGER ${table}_operation_insert AFTER INSERT ON ${table}
      BEGIN ${capture}; END;
    CREATE TRIGGER ${table}_operation_update AFTER UPDATE ON ${table}
      WHEN (${columns.evidence}) IS NOT (${columns.evidence.replaceAll("NEW.", "OLD.")})
      BEGIN ${capture}; END;
  `);
}

export function readOperationFeed(
  sqlite: Database.Database,
  route: {
    scope: string;
    id: string;
    kinds?: readonly string[];
    kindPrefix?: string;
  },
  after: number,
  limit: number,
) {
  const kinds = route.kinds;
  return sqlite
    .prepare<
      [string, string | null, string, string, number, number],
      FeedChange
    >(`
    WITH filter(kinds, prefix) AS (VALUES (?, ?))
    SELECT sequence, operation_key AS key, kind, evidence FROM operation_feed
    WHERE scope = ? AND route = ? AND sequence > ?
      AND (json_array_length((SELECT kinds FROM filter)) = 0
        OR kind IN (SELECT value FROM filter, json_each(filter.kinds))
        OR kind LIKE (SELECT prefix || '%' FROM filter))
    ORDER BY sequence LIMIT ?
  `)
    .all(
      JSON.stringify(kinds ?? []),
      route.kindPrefix ?? null,
      route.scope,
      route.id,
      after,
      limit,
    );
}
