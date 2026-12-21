import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";
import { afterEach, describe, expect, test } from "vitest";
import {
  LocalWorkflowDefinitions,
  openLocalWorkflowDefinitions,
} from "../packages/workflow/definitions/dist/local.js";

const directories: string[] = [];
const stores: LocalWorkflowDefinitions[] = [];
const binary = process.env.CONDUCTOR_IR_CLI;
const fixture = (name: string) =>
  new URL(`../workflow/ir/${name}`, import.meta.url);

async function scratch() {
  const directory = await mkdtemp(join(tmpdir(), "conductor-definitions-"));
  directories.push(directory);
  return directory;
}

function open(directory: string, scope: string, catalogPaths?: string[]) {
  if (!binary)
    throw new Error("Set CONDUCTOR_IR_CLI for Rust-backed publication tests");
  const store = openLocalWorkflowDefinitions({
    directory,
    scope,
    irCliPath: binary,
    catalogPaths,
  });
  stores.push(store);
  return store;
}

afterEach(async () => {
  for (const store of stores.splice(0)) store.close();
  await Promise.all(
    directories
      .splice(0)
      .map((directory) => rm(directory, { force: true, recursive: true })),
  );
});

test("invalid publication returns diagnostics and creates no revision", async () => {
  const store = new LocalWorkflowDefinitions(await scratch(), "fixture", {
    validate: async () => ({
      valid: false,
      phase: "semantic",
      document: {
        ir_version: "0.1",
        inputs: {},
        body: { kind: "sequence", steps: [] },
        outputs: {},
      },
      diagnostics: [
        {
          code: "fixture",
          message: "Rejected",
          location: "",
          severity: "error",
        },
      ],
    }),
  });
  stores.push(store);
  await expect(
    store.publish({ definitionId: "draft", source: "{}" }),
  ).rejects.toMatchObject({
    code: "definition_invalid",
    details: { diagnostics: [{ code: "fixture" }] },
  });
  await expect(store.list()).resolves.toEqual({ revisions: [] });
});

test("upgrades a saved registry and retains an immutable executable fingerprint", async () => {
  const directory = await scratch();
  const openRegistry = () =>
    new LocalWorkflowDefinitions(directory, "workspace-a", {
      async validate() {
        throw new Error(
          "The saved template fixture requires no IR validation.",
        );
      },
    });
  const first = openRegistry();
  const template = {
    key: "saved-review",
    title: "Review",
    workflow: {
      format: "aixand.chat-workflow",
      version: 2,
      delivery_step: "review",
      steps: [
        { id: "review", title: "Review", instruction: "Read the result." },
      ],
    },
  };
  const registry = first.library.registry;
  const original = first.library.save(template);
  const revised = first.library.save({
    ...template,
    key: "revised-review",
    title: "Revised review",
    workflowId: original.id,
    expectedRevision: original.revision,
  });
  first.close();
  const old = new DatabaseSync(join(directory, "definitions.sqlite3"));
  try {
    old.exec("DROP TABLE saved_workflow_executables; PRAGMA user_version = 6;");
  } finally {
    old.close();
  }
  const owner = openRegistry();
  const other = openRegistry();
  stores.push(owner, other);
  expect(owner.library.registry).toEqual(registry);
  const fingerprint = {
    home: "runner-1",
    submission_key: "retained-submission",
    submission_digest: `sha256:${"a".repeat(64)}`,
  };
  owner.library.recordExecutable(original.reference, fingerprint);
  other.library.recordExecutable(original.reference, fingerprint);
  expect(() =>
    other.library.recordExecutable(revised.reference, fingerprint),
  ).toThrow(expect.objectContaining({ code: "definition_conflict" }));
  expect(() =>
    other.library.recordExecutable(original.reference, {
      ...fingerprint,
      submission_digest: `sha256:${"b".repeat(64)}`,
    }),
  ).toThrow(expect.objectContaining({ code: "definition_conflict" }));
  other.library.retire({
    key: "retire-review",
    workflowId: original.id,
    revision: original.revision,
    digest: original.reference.digest,
    reason: "Superseded by the reviewed revision.",
  });
  expect(() =>
    owner.library.recordExecutable(original.reference, {
      ...fingerprint,
      submission_key: "fresh-after-retirement",
    }),
  ).toThrow(expect.objectContaining({ code: "definition_retired" }));
});

describe.skipIf(!binary)(
  "publishing and resolving verified IR artifacts",
  () => {
    test("pins exact revisions across concurrent publication, publisher updates and reopen", async () => {
      const directory = await scratch();
      const store = open(directory, "workspace-a");
      const concurrent = open(directory, "workspace-a");
      const source = await readFile(fixture("examples/verifier.json"), "utf8");
      const draft = JSON.parse(source);
      const [first, repeated] = await Promise.all([
        store.publish({ definitionId: "review", source }),
        concurrent.publish({
          definitionId: "review",
          source: JSON.stringify(draft),
        }),
      ]);
      expect(repeated).toEqual(first);
      draft.name = "updated_review";
      const updated = await store.publish({
        definitionId: "review",
        source: JSON.stringify(draft),
      });
      expect(updated.reference.digest).not.toBe(first.reference.digest);
      const template = {
        key: "saved-review",
        title: "Review",
        workflow: {
          format: "aixand.chat-workflow",
          version: 2,
          delivery_step: "review",
          steps: [
            { id: "review", title: "Review", instruction: "Read the result." },
          ],
        },
      };
      const saved = store.library.save(template);
      for (const writer of stores.splice(0)) writer.close();

      const previousSchema = new DatabaseSync(
        join(directory, "definitions.sqlite3"),
      );
      try {
        previousSchema.exec(`
          ALTER TABLE workflow_definitions DROP COLUMN retirement_decision_id;
          ALTER TABLE workflow_definitions DROP COLUMN retirement_reason;
          ALTER TABLE workflow_definitions DROP COLUMN retired_at;
          ALTER TABLE workflow_definitions DROP COLUMN policy_decision_id;
          DROP INDEX saved_workflow_retirement_keys;
          ALTER TABLE saved_workflow_revisions DROP COLUMN retirement_key;
          ALTER TABLE saved_workflow_revisions DROP COLUMN retirement_decision_id;
          ALTER TABLE saved_workflow_revisions DROP COLUMN retirement_reason;
          ALTER TABLE saved_workflow_revisions DROP COLUMN retired_at;
          ALTER TABLE saved_workflow_revisions DROP COLUMN policy_decision_id;
          DROP TABLE saved_workflow_registry;
          DROP TABLE saved_workflow_executables;
          PRAGMA user_version = 2;
        `);
      } finally {
        previousSchema.close();
      }
      const reopened = open(directory, "workspace-a");
      expect(reopened.library.resolve(saved.reference)).toEqual(saved);
      const approved = reopened.library.save(
        {
          ...template,
          key: "saved-review-v2",
          workflowId: saved.id,
          expectedRevision: saved.revision,
          title: "Reviewed",
        },
        "fixture-approval-decision",
      );
      expect(reopened.library.resolve(approved.reference)).toMatchObject({
        revision: 2,
        policyDecisionId: "fixture-approval-decision",
      });
      const savedRetirement = {
        workflowId: approved.id,
        revision: approved.revision,
        digest: approved.reference.digest,
        reason: "Replaced with an approved revision.",
        key: "retire-saved-review-v2",
      };
      const savedReceipt = reopened.library.retire(
        savedRetirement,
        "fixture-retirement-decision",
      );
      expect(reopened.library.list().workflows).toEqual([
        {
          id: approved.id,
          revision: approved.revision,
          title: approved.title,
          updatedAt: approved.updatedAt,
          retiredAt: savedReceipt.retiredAt,
        },
      ]);
      const resolved = await reopened.resolve(first.reference);
      expect(resolved.workflow).toEqual(JSON.parse(source));
      expect(
        createHash("sha256").update(resolved.canonical).digest("hex"),
      ).toBe(first.reference.digest);
      const page = await reopened.list({ definitionId: "review", limit: 1 });
      expect(page).toEqual({ revisions: [first], nextAfter: first.sequence });
      await expect(
        reopened.list({ definitionId: "review", after: page.nextAfter }),
      ).resolves.toEqual({ revisions: [updated] });
      await expect(
        reopened.resolve({ ...first.reference, digest: "0".repeat(64) }),
      ).rejects.toMatchObject({ code: "definition_not_found" });

      const other = open(directory, "workspace-b");
      await expect(other.resolve(first.reference)).rejects.toMatchObject({
        code: "definition_scope",
      });
      await expect(
        other.resolve({ ...first.reference, scope: "workspace-b" }),
      ).rejects.toMatchObject({ code: "definition_not_found" });
      await expect(other.list()).resolves.toEqual({ revisions: [] });

      const retirement = {
        reference: first.reference,
        reason: "Replaced by the verified revision.",
      };
      const receipt = await reopened.retire(retirement);
      await expect(reopened.retire(retirement)).resolves.toEqual(receipt);
      await expect(
        reopened.retire({ ...retirement, reason: "Different reason" }),
      ).rejects.toMatchObject({ code: "definition_conflict" });
      await expect(other.retire(retirement)).rejects.toMatchObject({
        code: "definition_scope",
      });
      const restarted = open(directory, "workspace-a");
      expect(restarted.library.registry).toEqual(reopened.library.registry);
      expect(restarted.library.retainedRetirement(savedRetirement)).toEqual(
        savedReceipt,
      );
      expect(restarted.library.resolve(saved.reference)).toEqual(saved);
      expect(restarted.library.resolve(approved.reference)).toMatchObject(
        savedReceipt,
      );
      expect(() => restarted.library.assertActive(approved.reference)).toThrow(
        expect.objectContaining({ code: "definition_retired" }),
      );
      expect(() =>
        restarted.library.retire({
          ...savedRetirement,
          revision: saved.revision,
          digest: saved.reference.digest,
        }),
      ).toThrow(expect.objectContaining({ code: "definition_conflict" }));
      expect(() =>
        restarted.assertActive([updated.reference, first.reference]),
      ).toThrow(expect.objectContaining({ code: "definition_retired" }));
      expect(() => restarted.assertActive([updated.reference])).not.toThrow();
      await expect(restarted.resolve(first.reference)).resolves.toMatchObject(
        receipt,
      );
      await expect(
        restarted.publish({ definitionId: "review", source }),
      ).resolves.toEqual(receipt);
    });

    test("fails closed when stored canonical bytes are altered", async () => {
      const directory = await scratch();
      const store = open(directory, "workspace-a");
      const source = await readFile(
        fixture("examples/branching/workflow.json"),
        "utf8",
      );
      const published = await store.publish({
        definitionId: "branching",
        source,
      });
      expect(published.irVersion).toBe("0.2");
      const tamper = new DatabaseSync(join(directory, "definitions.sqlite3"));
      try {
        tamper
          .prepare(
            "UPDATE workflow_definitions SET canonical = ? WHERE digest = ?",
          )
          .run("{}", published.reference.digest);
      } finally {
        tamper.close();
      }
      await expect(store.resolve(published.reference)).rejects.toMatchObject({
        code: "definition_digest_mismatch",
      });
      await expect(
        store.publish({ definitionId: "branching", source }),
      ).rejects.toMatchObject({ code: "definition_digest_mismatch" });
    });

    test("validates publication against the configured catalog selection", async () => {
      const path = fileURLToPath(
        fixture("crates/aixand-ir/catalogs/verifier.json"),
      );
      const store = open(await scratch(), "workspace-a", [path]);
      await expect(
        store.publish({
          definitionId: "managed",
          source: await readFile(
            fixture("examples/real-agent/workflow.json"),
            "utf8",
          ),
        }),
      ).rejects.toMatchObject({ code: "definition_invalid" });
      await expect(
        store.publish({
          definitionId: "verifier",
          source: await readFile(fixture("examples/verifier.json"), "utf8"),
        }),
      ).resolves.toMatchObject({ irVersion: "0.1" });
      const { revisions } = await store.list();
      expect(revisions.map(({ reference }) => reference.definitionId)).toEqual([
        "verifier",
      ]);
    });
  },
);
