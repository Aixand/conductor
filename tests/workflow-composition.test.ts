import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { describe, expect, test, vi } from "vitest";
import {
  expression,
  inputReference,
  sequence,
  type Workflow,
} from "../packages/workflow/authoring/dist/index.js";
import { localAuthoring } from "../packages/workflow/authoring/dist/local.js";
import {
  appendFragment,
  compositionBounds,
  prepareSubworkflows,
  type WorkflowComposition,
} from "../packages/workflow/composition/dist/index.js";
import type { DefinitionReference } from "../packages/workflow/definitions/dist/index.js";
import { openLocalWorkflowDefinitions } from "../packages/workflow/definitions/dist/local.js";

const run = promisify(execFile);
const binary = process.env.CONDUCTOR_IR_CLI;
const fixture = (name: string) =>
  new URL(`../workflow/ir/examples/${name}`, import.meta.url);
const blank = (): Workflow => ({
  ir_version: "0.1",
  inputs: {},
  body: sequence(),
  outputs: {},
});
const text = { kind: "string" } as const;
const boolean = { kind: "boolean" } as const;
const schema = "aixand.workflow-composition/v1" as const;
const scope = "test-workspace";
const fakeReference = (index: number): DefinitionReference => ({
  schema: "aixand.workflow-definition-ref/v1",
  scope,
  definitionId: `def${index}`,
  digest: index.toString(16).padStart(64, "0"),
});
const emptyCall = (id: string, child: DefinitionReference) => ({
  id,
  child,
  arguments: [],
  results: [],
});

test("rejects cycles, undeclared revisions and duplicate calls before resolving anything", async () => {
  const resolve = vi.fn();
  const exportWorkflow = vi.fn();
  const root = fakeReference(0);
  const child = fakeReference(1);
  const validate = (definitions: WorkflowComposition["definitions"]) =>
    prepareSubworkflows(
      { schema, root, definitions },
      { resolve },
      { exportWorkflow },
    );
  await expect(
    validate([
      { reference: root, calls: [emptyCall("child", child)] },
      { reference: child, calls: [emptyCall("root", root)] },
    ]),
  ).rejects.toMatchObject({
    code: "composition_cycle",
    location: "/definitions/1/calls/0/child",
  });
  await expect(
    validate([{ reference: root, calls: [emptyCall("child", child)] }]),
  ).rejects.toMatchObject({ code: "composition_missing_definition" });
  await expect(
    validate([
      {
        reference: root,
        calls: [emptyCall("child", child), emptyCall("child", child)],
      },
      { reference: child, calls: [] },
    ]),
  ).rejects.toMatchObject({ code: "duplicate_call" });
  await expect(
    validate([
      { reference: root, calls: [] },
      { reference: child, calls: [] },
    ]),
  ).rejects.toMatchObject({ code: "composition_unreachable" });
  await expect(
    validate([
      {
        reference: root,
        calls: [emptyCall("child", { ...child, scope: "another-workspace" })],
      },
    ]),
  ).rejects.toMatchObject({ code: "definition_scope" });
  expect(resolve).not.toHaveBeenCalled();
  expect(exportWorkflow).not.toHaveBeenCalled();
});

function boundedChain(size: number, fanout = 1) {
  const canonical = JSON.stringify(blank());
  const digest = createHash("sha256").update(canonical).digest("hex");
  const refs = Array.from({ length: size }, (_, index) => ({
    ...fakeReference(index),
    digest,
  }));
  return {
    schema: "aixand.workflow-composition-prepared/v2",
    root: refs[0],
    diagnostics: [],
    definitions: refs.map((reference, index) => {
      const next = refs[index + 1];
      return {
        reference,
        canonical,
        calls: next
          ? Array.from({ length: fanout }, (_, slot) => ({
              ...emptyCall(`next${slot}`, next),
              forEach: {
                collection: { source: "literal", value: [] },
                itemType: text,
                maxItems: 100,
                parallelism: 8,
              },
            }))
          : [],
      };
    }),
  };
}
test("counts nested map bounds without expanding a shared subtree", () => {
  expect(compositionBounds(boundedChain(8))).toEqual({
    schema_version: 1,
    depth: 8,
    max_items: 100,
    max_parallelism: 8,
    iterations: 101010101010100,
    child_runs: 101010101010100,
  });
  expect(compositionBounds(boundedChain(3, 2))).toMatchObject({
    depth: 3,
    child_runs: 40200,
    iterations: 40200,
  });
  expect(() => compositionBounds(boundedChain(9))).toThrowError(
    expect.objectContaining({ code: "composition_depth" }),
  );
  expect(() => compositionBounds(boundedChain(8, 2))).toThrowError(
    expect.objectContaining({ code: "composition_size" }),
  );
});
test("rejects prepared plans with altered pins, cycles or impossible iteration settings", () => {
  const plan = boundedChain(2);
  const [head, leaf] = plan.definitions;
  const call = head?.calls[0];
  if (!head || !leaf || !call) throw new Error("Missing test plan.");
  leaf.canonical += " ";
  expect(() => compositionBounds(plan)).toThrowError(
    expect.objectContaining({ code: "definition_digest_mismatch" }),
  );
  leaf.canonical = head.canonical;
  call.child = head.reference;
  expect(() => compositionBounds(plan)).toThrowError(
    expect.objectContaining({ code: "composition_cycle" }),
  );
  call.child = leaf.reference;
  call.forEach.maxItems = 1;
  expect(() => compositionBounds(plan)).toThrowError(
    expect.objectContaining({ code: "composition_request" }),
  );
});

test("checks maximum depth through a shared subtree already visited on a shorter path", async () => {
  const chain = Array.from({ length: 10 }, (_, index) => fakeReference(index));
  const root = fakeReference(0);
  const definitions = chain.map((reference, index) => {
    const next = chain[index + 1];
    return { reference, calls: next ? [emptyCall("next", next)] : [] };
  });
  definitions[0]?.calls.unshift(emptyCall("shortcut", fakeReference(8)));
  const resolve = vi.fn();
  await expect(
    prepareSubworkflows(
      { schema, root, definitions },
      { resolve },
      { exportWorkflow: vi.fn() },
    ),
  ).rejects.toMatchObject({
    code: "composition_depth",
    location: "/definitions/7/calls/0/child",
  });
  expect(resolve).not.toHaveBeenCalled();
});

describe.skipIf(!binary)("composition against canonical IR", () => {
  const cliPath = binary ?? "aixand-ir";
  const authoring = localAuthoring(cliPath);

  test("expands a branching fragment with stable IDs and runs both arms on the existing IR runtime", async () => {
    const parent: Workflow = { ...blank(), inputs: { task: { type: text } } };
    const fragment: Workflow = JSON.parse(
      await readFile(fixture("branching/workflow.json"), "utf8"),
    );
    const original = structuredClone(fragment);
    const placement = {
      namespace: "review",
      inputs: { task: inputReference("task") },
      outputs: { passed: "passed" },
    };
    const expanded = await appendFragment(
      authoring,
      parent,
      fragment,
      placement,
    );
    expect(
      (await appendFragment(authoring, parent, fragment, placement)).canonical,
    ).toBe(expanded.canonical);
    expect(expanded.document.ir_version).toBe("0.2");
    expect(expanded.document.body.steps[0]?.id).toBe("review__verify_1");
    expect(expanded.document.outputs.passed?.value).toMatchObject({
      source: "step",
      step: "review__verify_1",
    });
    expect(parent).toEqual({ ...blank(), inputs: { task: { type: text } } });
    expect(fragment).toEqual(original);
    const repeated = await appendFragment(
      authoring,
      expanded.document,
      fragment,
      { ...placement, namespace: "again", outputs: { passed: "passed_again" } },
    );
    const home = await mkdtemp(join(tmpdir(), "conductor-fragments-"));
    try {
      const workflow = join(home, "expanded.json");
      await writeFile(workflow, repeated.canonical);
      for (const passed of [true, false]) {
        const inputPath = fileURLToPath(
          fixture(`branching/inputs-${passed}.json`),
        );
        const result = await run(cliPath, [
          "run",
          workflow,
          "--inputs",
          inputPath,
        ]);
        expect(JSON.parse(result.stdout)).toEqual({
          passed,
          passed_again: passed,
        });
      }
    } finally {
      await rm(home, { recursive: true, force: true });
    }
  });

  test("checks unused fragment bindings and projects a literal object without capturing parent names", async () => {
    const fragment: Workflow = {
      ...blank(),
      inputs: {
        details: {
          type: {
            kind: "object",
            properties: { title: text },
            required: ["title"],
          },
        },
        optional: { type: { kind: "string", nullable: true }, default: null },
      },
      outputs: {
        title: { type: text, value: inputReference("details", "title") },
        fallback: {
          type: { kind: "string", nullable: true },
          value: inputReference("optional"),
        },
      },
    };
    const expanded = await appendFragment(authoring, blank(), fragment, {
      namespace: "label",
      inputs: { details: expression.literal({ title: "Report" }) },
      outputs: { title: "title", fallback: "fallback" },
    });
    expect(expanded.document.outputs.title?.value).toEqual(
      expression.literal("Report"),
    );
    expect(expanded.document.outputs.fallback?.value).toEqual(
      expression.literal(null),
    );
    expect(expanded.document.ir_version).toBe("0.1");
    const unused = { ...fragment, outputs: {} };
    await expect(
      appendFragment(authoring, blank(), unused, {
        namespace: "label",
        inputs: { details: expression.literal("wrong shape") },
      }),
    ).rejects.toMatchObject({
      code: "composition_validation",
      diagnostics: [{ location: "/inputs/details" }],
    });
    await expect(
      appendFragment(authoring, blank(), fragment, {
        namespace: "label",
        inputs: { details: expression.literal({ title: "Report" }) },
        outputs: { title: "same", fallback: "same" },
      }),
    ).rejects.toMatchObject({ code: "fragment_output" });
  });

  test("pins a shared child once, maps typed ports, and ignores later published revisions", async () => {
    const directory = await mkdtemp(join(tmpdir(), "conductor-composition-"));
    const store = openLocalWorkflowDefinitions({
      directory,
      scope,
      irCliPath: cliPath,
    });
    try {
      const publish = async (definitionId: string, workflow: Workflow) =>
        (
          await store.publish({
            definitionId,
            source: JSON.stringify(workflow),
          })
        ).reference;
      const context = {
        kind: "object" as const,
        properties: { task: text },
        required: [],
      };
      const root = await publish("parent", {
        ...blank(),
        inputs: { context: { type: context } },
        outputs: {
          context: { type: context, value: inputReference("context") },
        },
      });
      const branch: Workflow = JSON.parse(
        await readFile(fixture("branching/workflow.json"), "utf8"),
      );
      const child = await publish("branch", branch);
      const leaf = await publish("report", {
        ...blank(),
        inputs: {
          passed: { type: boolean },
          notes: { type: { kind: "string", nullable: true }, default: null },
        },
      });
      const update = await publish("branch", {
        ...branch,
        name: "updated_branch",
      });
      const plan: WorkflowComposition = {
        schema,
        root,
        definitions: [
          {
            reference: root,
            calls: [
              {
                id: "check",
                child,
                arguments: [
                  {
                    input: "task",
                    value: {
                      source: "parent_output",
                      name: "context",
                      path: ["task"],
                    },
                  },
                ],
                results: [{ output: "passed", as: "verified", type: boolean }],
              },
              {
                id: "report",
                child: leaf,
                arguments: [
                  {
                    input: "passed",
                    value: {
                      source: "call_result",
                      call: "check",
                      name: "verified",
                    },
                  },
                ],
                results: [],
              },
            ],
          },
          {
            reference: child,
            calls: [
              {
                id: "nested_report",
                child: leaf,
                arguments: [
                  {
                    input: "passed",
                    value: { source: "parent_output", name: "passed" },
                  },
                ],
                results: [],
              },
            ],
          },
          { reference: leaf, calls: [] },
        ],
      };
      const resolve = vi.fn((reference: DefinitionReference) =>
        store.resolve(reference),
      );
      const prepared = await prepareSubworkflows(plan, { resolve }, authoring);
      expect(prepared.definitions.map((node) => node.reference)).toEqual([
        leaf,
        child,
        root,
      ]);
      expect(prepared.definitions[1]?.canonical).toBe(
        (await store.resolve(child)).canonical,
      );
      expect(resolve).toHaveBeenCalledTimes(3);
      expect(resolve).not.toHaveBeenCalledWith(update);
      expect(prepared.diagnostics).toMatchObject([
        {
          code: "runtime_presence",
          location: "/definitions/0/calls/0/arguments/0/value/path/0",
        },
      ]);
      await expect(
        authoring.validate(JSON.stringify(prepared)),
      ).resolves.toMatchObject({ valid: false, phase: "structural" });

      const invalid = structuredClone(plan);
      const argument = invalid.definitions[0]?.calls[0]?.arguments[0];
      if (!argument) throw new Error("Expected the root call argument");
      argument.value = { source: "literal", value: 123 };
      await expect(
        prepareSubworkflows(invalid, store, authoring),
      ).rejects.toMatchObject({
        code: "composition_mapping",
        location: "/definitions/0/calls/0/arguments/0/value",
      });
      invalid.definitions[0]?.calls[0]?.arguments.push(argument);
      await expect(
        prepareSubworkflows(invalid, store, authoring),
      ).rejects.toMatchObject({ code: "duplicate_child_input" });

      const reordered = structuredClone(plan);
      reordered.definitions[0]?.calls.reverse();
      await expect(
        prepareSubworkflows(reordered, store, authoring),
      ).rejects.toMatchObject({
        code: "unknown_mapping_source",
        location: "/definitions/0/calls/0/arguments/0/value",
      });
      const ambiguous = structuredClone(plan);
      const results = ambiguous.definitions[0]?.calls[0]?.results;
      const mapped = results?.[0];
      if (!results || !mapped)
        throw new Error("Expected a projected call result");
      results.push(mapped);
      await expect(
        prepareSubworkflows(ambiguous, store, authoring),
      ).rejects.toMatchObject({ code: "duplicate_call_result" });

      await expect(
        prepareSubworkflows(
          plan,
          {
            resolve: async (reference) => ({
              ...(await store.resolve(reference)),
              canonical: "{}",
            }),
          },
          authoring,
        ),
      ).rejects.toMatchObject({ code: "definition_digest_mismatch" });
    } finally {
      store.close();
      await rm(directory, { recursive: true, force: true });
    }
  });

  test("rejects opaque workflow interfaces before durable execution", async () => {
    const directory = await mkdtemp(join(tmpdir(), "conductor-composition-"));
    const store = openLocalWorkflowDefinitions({
      directory,
      scope,
      irCliPath: cliPath,
    });
    try {
      const draft: Workflow = {
        ...blank(),
        inputs: {
          handle: {
            type: { kind: "opaque", id: "aixand.agent", version: "1" },
          },
        },
      };
      const { reference } = await store.publish({
        definitionId: "handles",
        source: JSON.stringify(draft),
      });
      await expect(
        prepareSubworkflows(
          { schema, root: reference, definitions: [{ reference, calls: [] }] },
          store,
          authoring,
        ),
      ).rejects.toMatchObject({
        code: "composition_mapping",
        location: "/definitions/0/workflow/inputs/handle",
      });
    } finally {
      store.close();
      await rm(directory, { recursive: true, force: true });
    }
  });
});
