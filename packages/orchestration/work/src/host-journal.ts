import { randomUUID } from "node:crypto";
import { canonicalDigest, openPrivateDatabase } from "@conductor/operations";
import { z } from "zod";
import { conflict, type Data, missing } from "./host-owner.js";

type Receipt = {
  action: string;
  digest: string;
  state: string;
  reviewId: string | null;
  result: string | null;
};
type Feed = {
  generation: string;
  subscription: string | null;
  checkpoint: string | null;
  pending: string | null;
};
const event = z.object({
  source: z.string().min(1).max(32),
  eventId: z.string().min(1).max(256),
  type: z.string().min(1).max(200),
});
export const eventPage = z.object({
  items: z.array(event).max(200),
  generation: z.union([z.string(), z.int()]),
  acknowledgement: z.string().nullable(),
  nextCursor: z.string().nullable(),
  reset: z.boolean(),
});
export class HostJournal {
  readonly db: ReturnType<typeof openPrivateDatabase>;
  constructor(directory: string) {
    this.db = openPrivateDatabase(directory, "work-host.sqlite3");
    this.db.pragma("busy_timeout = 5000");
    this.db.pragma("journal_mode = WAL");
    this.db.pragma("synchronous = FULL");
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS commands (
        authority TEXT,key TEXT,action TEXT,digest TEXT,state TEXT,reviewId TEXT,result TEXT,updated INTEGER,
        PRIMARY KEY(authority,key));
      CREATE TABLE IF NOT EXISTS decisions (
        authority TEXT,intent TEXT,operation TEXT,reviewId TEXT,decisionId TEXT,state TEXT,updated INTEGER,
        PRIMARY KEY(authority,intent));
      CREATE TABLE IF NOT EXISTS audit (
        sequence INTEGER PRIMARY KEY,authority TEXT,intent TEXT,operation TEXT,decisionId TEXT,reviewId TEXT,state TEXT,at INTEGER);
      CREATE TABLE IF NOT EXISTS feeds (
        authority TEXT PRIMARY KEY,generation TEXT,subscription TEXT,checkpoint TEXT,pending TEXT);
      CREATE TABLE IF NOT EXISTS projection (
        sequence INTEGER PRIMARY KEY AUTOINCREMENT,authority TEXT,generation TEXT,source TEXT,eventId TEXT,type TEXT,
        UNIQUE(authority,generation,source,eventId));
      CREATE INDEX IF NOT EXISTS projection_page ON projection(authority,generation,sequence);
      CREATE TABLE IF NOT EXISTS bindings (
        authority TEXT PRIMARY KEY,revision INTEGER,root TEXT,ancestors TEXT,repository TEXT,detached INTEGER,body TEXT);
    `);
  }
  command(scope: string, key: string) {
    return this.db
      .prepare(
        "SELECT action,digest,state,reviewId,result FROM commands WHERE authority=? AND key=?",
      )
      .get(scope, key) as Receipt | undefined;
  }
  begin(scope: string, key: string, action: string, input: Data) {
    const digest = canonicalDigest([action, input]);
    this.db
      .prepare(
        "INSERT OR IGNORE INTO commands VALUES(?,?,?,?,'submitted',NULL,NULL,?)",
      )
      .run(scope, key, action, digest, Date.now());
    const prior = this.command(scope, key);
    if (!prior || prior.action !== action || prior.digest !== digest)
      conflict("This operation key belongs to a different command.");
    return prior;
  }
  finish(
    scope: string,
    key: string,
    state: string,
    result?: unknown,
    reviewId?: string,
  ) {
    this.db
      .prepare(
        "UPDATE commands SET state=?,reviewId=?,result=?,updated=? WHERE authority=? AND key=? AND state!='completed'",
      )
      .run(
        state,
        reviewId ?? null,
        result === undefined ? null : JSON.stringify(result),
        Date.now(),
        scope,
        key,
      );
  }
  review(scope: string, intent: string) {
    return (
      (
        this.db
          .prepare(
            "SELECT reviewId FROM decisions WHERE authority=? AND intent=?",
          )
          .get(scope, intent) as { reviewId: string | null } | undefined
      )?.reviewId ?? undefined
    );
  }
  decision(
    scope: string,
    intent: string,
    operation: string,
    state: string,
    decisionId?: string,
    reviewId?: string,
  ) {
    const now = Date.now();
    this.db
      .transaction(() => {
        this.db
          .prepare("INSERT OR REPLACE INTO decisions VALUES(?,?,?,?,?,?,?)")
          .run(
            scope,
            intent,
            operation,
            reviewId ?? null,
            decisionId ?? null,
            state,
            now,
          );
        this.db
          .prepare(
            "INSERT INTO audit(authority,intent,operation,decisionId,reviewId,state,at) VALUES(?,?,?,?,?,?,?)",
          )
          .run(
            scope,
            intent,
            operation,
            decisionId ?? null,
            reviewId ?? null,
            state,
            now,
          );
      })
      .immediate();
  }
  feed(scope: string) {
    this.db
      .prepare("INSERT OR IGNORE INTO feeds(authority,generation) VALUES(?,?)")
      .run(scope, randomUUID());
    return this.db
      .prepare("SELECT * FROM feeds WHERE authority=?")
      .get(scope) as Feed;
  }
  subscription(scope: string, generation: string, id: string) {
    if (
      !this.db
        .prepare(
          "UPDATE feeds SET subscription=? WHERE authority=? AND generation=? AND (subscription IS NULL OR subscription=?)",
        )
        .run(id, scope, generation, id).changes
    )
      conflict();
  }
  reset(scope: string, generation: string) {
    this.db
      .transaction(() => {
        if (
          !this.db
            .prepare(
              "UPDATE feeds SET generation=?,checkpoint=NULL,pending=NULL WHERE authority=? AND generation=?",
            )
            .run(randomUUID(), scope, generation).changes
        )
          conflict();
        this.db
          .prepare("DELETE FROM projection WHERE authority=? AND generation=?")
          .run(scope, generation);
      })
      .immediate();
  }
  project(
    scope: string,
    generation: string,
    items: z.output<typeof event>[],
    position?: { nextCursor: string | null; acknowledgement: string | null },
  ) {
    this.db
      .transaction(() => {
        if (this.feed(scope).generation !== generation) conflict();
        const insert = this.db.prepare(
          "INSERT OR IGNORE INTO projection(authority,generation,source,eventId,type) VALUES(?,?,?,?,?)",
        );
        for (const value of items) {
          const row = event.parse(value);
          insert.run(scope, generation, row.source, row.eventId, row.type);
        }
        if (
          position &&
          !this.db
            .prepare(
              "UPDATE feeds SET checkpoint=?,pending=? WHERE authority=? AND generation=? AND pending IS NULL",
            )
            .run(
              position.nextCursor,
              position.acknowledgement,
              scope,
              generation,
            ).changes
        )
          conflict();
      })
      .immediate();
  }
  acknowledge(scope: string, generation: string, token: string) {
    this.db
      .prepare(
        "UPDATE feeds SET pending=NULL WHERE authority=? AND generation=? AND pending=?",
      )
      .run(scope, generation, token);
  }
  page(scope: string, cursor: string | undefined, limit: number) {
    const { generation } = this.feed(scope);
    const [tag, offset, proof] = cursor?.split(".") ?? [];
    const valid =
      !cursor ||
      (tag === generation &&
        offset !== undefined &&
        /^\d{1,16}$/u.test(offset) &&
        proof === canonicalDigest([scope, generation, offset]));
    const after = valid && offset ? Number(offset) : 0;
    const rows = this.db
      .prepare(
        "SELECT sequence,source,eventId,type FROM projection WHERE authority=? AND generation=? AND sequence>? ORDER BY sequence LIMIT ?",
      )
      .all(scope, generation, after, limit) as (z.output<typeof event> & {
      sequence: number;
    })[];
    const next = String(rows.at(-1)?.sequence ?? after);
    return {
      items: rows.map((row) => event.parse(row)),
      generation,
      nextCursor: [
        generation,
        next,
        canonicalDigest([scope, generation, next]),
      ].join("."),
      reset: !valid,
    };
  }
  require(scope: string, key: string) {
    return this.command(scope, key) ?? missing();
  }
  close() {
    this.db.close();
  }
}
