import { canonicalDigest } from "@conductor/operations";
import type { HostJournal } from "./host-journal.js";
import { conflict, type Data, missing } from "./host-owner.js";
import type { Proposal } from "./proposal-contracts.js";

type Snapshot = {
  body: string;
  validated: string | null;
  pending: string | null;
  job: string | null;
};
type Effect = {
  digest: string;
  subject: string;
  result: string | null;
  action: string;
};
export type Row = {
  proposal: Proposal;
  validated: string | null;
  pending: string | null;
  job: string | null;
};
function decode(row: Snapshot): Row {
  return {
    proposal: JSON.parse(row.body),
    validated: row.validated,
    pending: row.pending,
    job: row.job,
  };
}

export class ProposalStore {
  constructor(readonly db: HostJournal["db"]) {
    db.exec(`
      CREATE TABLE IF NOT EXISTS work_drafts(
        authority TEXT NOT NULL,id TEXT NOT NULL,revision INTEGER NOT NULL,
        digest TEXT NOT NULL,body TEXT NOT NULL,validated TEXT,pending TEXT,job TEXT,updated INTEGER NOT NULL,
        PRIMARY KEY(authority,id));
      CREATE TABLE IF NOT EXISTS work_draft_history(
        authority TEXT NOT NULL,id TEXT NOT NULL,revision INTEGER NOT NULL,body TEXT NOT NULL,recorded INTEGER NOT NULL,
        PRIMARY KEY(authority,id,revision));
      CREATE TABLE IF NOT EXISTS work_draft_effects(
        authority TEXT NOT NULL,key TEXT NOT NULL,action TEXT NOT NULL,digest TEXT NOT NULL,subject TEXT NOT NULL,result TEXT,
        PRIMARY KEY(authority,key));
      CREATE INDEX IF NOT EXISTS work_draft_updates ON work_drafts(authority,updated DESC,id);
    `);
  }
  planning(scope: string) {
    return (
      this.db
        .prepare(
          "SELECT id FROM work_drafts WHERE authority=? AND pending IS NOT NULL AND job IS NOT NULL ORDER BY updated LIMIT 50",
        )
        .all(scope) as { id: string }[]
    ).map((row) => row.id);
  }
  effect(scope: string, key: string) {
    return this.db
      .prepare(
        "SELECT action,digest,subject,result FROM work_draft_effects WHERE authority=? AND key=?",
      )
      .get(scope, key) as Effect | undefined;
  }
  get(scope: string, id: string) {
    const row = this.db
      .prepare("SELECT * FROM work_drafts WHERE authority=? AND id=?")
      .get(scope, id) as Snapshot | undefined;
    if (!row) return missing();
    return decode(row);
  }
  page(scope: string, offset: number, limit: number, query: string) {
    const rows = this.db
      .prepare(
        "SELECT body,job IS NOT NULL AS generating FROM work_drafts WHERE authority=? AND instr(lower(json_extract(body,'$.objective')),lower(?))>0 ORDER BY updated DESC,id LIMIT ? OFFSET ?",
      )
      .all(scope, query, limit + 1, offset) as {
      body: string;
      generating: number;
    }[];
    const items: Proposal[] = [];
    let bytes = 0;
    for (const row of rows) {
      bytes += Buffer.byteLength(row.body);
      if (items.length === limit || bytes > 5_000_000) break;
      const proposal: Proposal = JSON.parse(row.body);
      if (row.generating) proposal.state = "generating";
      items.push(proposal);
    }
    return {
      items,
      nextCursor:
        items.length < rows.length ? String(offset + items.length) : null,
    };
  }
  /** Allocate a key before any provider or owner effect. A single pending key
   * prevents concurrent revisions from changing an already dispatched draft. */
  begin(
    scope: string,
    key: string,
    action: string,
    input: Data,
    p: Proposal,
    create = false,
    job?: string,
  ) {
    return this.db
      .transaction(() => {
        const prior = this.effect(scope, key);
        const digest = canonicalDigest([action, input]);
        if (prior) {
          if (prior.digest !== digest || prior.subject !== p.proposalId)
            conflict();
          return;
        }
        if (create) {
          this.db
            .prepare("INSERT INTO work_drafts VALUES(?,?,?,?,?,NULL,?,?,?)")
            .run(
              scope,
              p.proposalId,
              p.proposalRevision,
              p.proposalDigest,
              JSON.stringify(p),
              key,
              job ?? null,
              Date.now(),
            );
        } else {
          const row = this.get(scope, p.proposalId);
          if (
            row.pending ||
            row.proposal.proposalDigest !== p.proposalDigest ||
            row.proposal.state !== p.state
          )
            conflict();
          this.db
            .prepare(
              "UPDATE work_drafts SET pending=?,job=? WHERE authority=? AND id=?",
            )
            .run(key, job ?? null, scope, p.proposalId);
        }
        this.db
          .prepare("INSERT INTO work_draft_effects VALUES(?,?,?,?,?,NULL)")
          .run(scope, key, action, digest, p.proposalId);
      })
      .immediate();
  }
  saveJob(
    scope: string,
    key: string,
    id: string,
    previous: string,
    job: string,
  ) {
    const updated = this.db
      .prepare(
        "UPDATE work_drafts SET job=? WHERE authority=? AND id=? AND pending=? AND job=?",
      )
      .run(job, scope, id, key, previous);
    if (!updated.changes)
      conflict(
        "The planner advanced in another session. Refresh the proposal.",
      );
  }
  cancel(scope: string, key: string, id: string) {
    this.db
      .transaction(() => {
        const updated = this.db
          .prepare(
            "UPDATE work_drafts SET pending=NULL,job=NULL WHERE authority=? AND id=? AND pending=? AND job IS NULL",
          )
          .run(scope, id, key);
        if (updated.changes)
          this.db
            .prepare(
              "DELETE FROM work_draft_effects WHERE authority=? AND key=? AND result IS NULL",
            )
            .run(scope, key);
      })
      .immediate();
  }
  finish(
    scope: string,
    key: string,
    p: Proposal,
    result: Data = p,
    validated: string | null = null,
  ) {
    return this.db
      .transaction(() => {
        const row = this.get(scope, p.proposalId);
        if (row.pending !== key) {
          const prior = this.effect(scope, key);
          if (prior?.result) return JSON.parse(prior.result) as Data;
          return conflict();
        }
        const now = Date.now(),
          body = JSON.stringify(p);
        this.db
          .prepare("INSERT OR IGNORE INTO work_draft_history VALUES(?,?,?,?,?)")
          .run(scope, p.proposalId, p.proposalRevision, body, now);
        this.db
          .prepare(
            "UPDATE work_drafts SET revision=?, digest=?,body=?,validated=?,pending=NULL,job=NULL,updated=? WHERE authority=? AND id=?",
          )
          .run(
            p.proposalRevision,
            p.proposalDigest,
            body,
            validated,
            now,
            scope,
            p.proposalId,
          );
        this.db
          .prepare(
            "UPDATE work_draft_effects SET result=? WHERE authority=? AND key=? AND subject=?",
          )
          .run(JSON.stringify(result), scope, key, p.proposalId);
        return result;
      })
      .immediate();
  }
}
