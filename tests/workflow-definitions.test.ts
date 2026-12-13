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
      for (const writer of stores.splice(0)) writer.close();

      const reopened = open(directory, "workspace-a");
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
