import { readFile } from "node:fs/promises";
import { describe, expect, test } from "vitest";
import type {
  OperationDefinition,
  Workflow,
} from "../packages/workflow/authoring/dist/index.js";
import {
  AuthoringError,
  AuthoringProtocolError,
  authoringSchema,
  branch,
  expression,
  findOperation,
  inputReferences,
  invoke,
  sequence,
  WorkflowAuthoring,
} from "../packages/workflow/authoring/dist/index.js";
import { localAuthoring } from "../packages/workflow/authoring/dist/local.js";

const binary = process.env.CONDUCTOR_IR_CLI;
const fixture = (file: string) =>
  readFile(new URL(`../workflow/ir/examples/${file}`, import.meta.url), "utf8");

test("decodes v1 envelopes and keeps compiler error details", async () => {
  const transport = new WorkflowAuthoring(async (request) => {
    expect(request).toEqual({
      schema: authoringSchema,
      operation: { op: "catalogs" },
    });
    return {
      schema: authoringSchema,
      status: "ok",
      result: { catalogs: [{}] },
    };
  });
  await expect(transport.catalogs()).rejects.toBeInstanceOf(
    AuthoringProtocolError,
  );
  const wrongVersion = new WorkflowAuthoring(async () => ({
    schema: "v2",
    status: "ok",
    result: { catalogs: [] },
  }));
  await expect(wrongVersion.catalogs()).rejects.toBeInstanceOf(
    AuthoringProtocolError,
  );
  const failed = new WorkflowAuthoring(async () => ({
    schema: authoringSchema,
    status: "error",
    error: {
      code: "compiler",
      message: "Invalid source",
      details: { diagnostics: [{ code: "syntax" }] },
    },
  }));
  const response = failed.compilePython("broken");
  await expect(response).rejects.toBeInstanceOf(AuthoringError);
  await expect(response).rejects.toMatchObject({
    code: "compiler",
    details: { diagnostics: [{ code: "syntax" }] },
  });
});

test("builds stable, typed mappings for known operation and input names", () => {
  const contract = {
    id: "example.inspect",
    version: "1.0.0",
    inputs: { title: { type: { kind: "string" }, required: true } },
    outputs: { result: { type: { kind: "json" } } },
  } as const satisfies OperationDefinition;
  const input = inputReferences({ title: { type: { kind: "string" } } });
  const invocation = invoke("inspect_draft", contract, {
    title: input("title"),
  });
  expect(invocation.step).toMatchObject({
    id: "inspect_draft",
    operation: { id: contract.id, version: contract.version },
  });
  expect(invocation.output("result", "items", 0)).toEqual({
    kind: "ref",
    source: "step",
    step: "inspect_draft",
    output: "result",
    path: ["items", 0],
  });
  // These assertions are checked by TypeScript as part of the SDK's type verification.
  // @ts-expect-error An unknown workflow input cannot be selected by this mapper.
  input("typo");
  // @ts-expect-error The known contract requires a title expression.
  invoke("inspect_draft", contract, {});
  invoke("inspect_draft", contract, {
    title: input("title"),
    // @ts-expect-error A misspelled input port is rejected for a known contract.
    typo: input("title"),
  });
  // @ts-expect-error An unknown output of a known contract cannot be referenced.
  invocation.output("missing");
});

describe.skipIf(!binary)("authoring against the Rust IR service", () => {
  const authoring = localAuthoring(binary ?? "aixand-ir");

  test.each(["verifier.json", "branching/workflow.json"])(
    "round-trips existing %s",
    async (file) => {
      const raw = await fixture(file);
      const imported = await authoring.importWorkflow(raw);
      expect(imported.source).toBe(raw);
      expect(imported.validation).toMatchObject({
        valid: true,
        document: JSON.parse(raw),
      });
      if (!imported.validation.valid)
        throw new Error("Expected a valid fixture");
      const validatedAgain = await authoring.exportWorkflow(
        imported.validation.document,
      );
      expect(validatedAgain).toEqual(imported.validation);
    },
  );

  test("retains unsupported or invalid import text and available draft identity", async () => {
    for (const raw of [
      '{"ir_version":"0.1","ir_version":"0.1"}',
      '{"ir_version":"0.3"}',
    ]) {
      expect(await authoring.importWorkflow(raw)).toMatchObject({
        source: raw,
        validation: { valid: false, phase: "structural" },
      });
    }
    const draft: Workflow = JSON.parse(await fixture("verifier.json"));
    const step = draft.body.steps[0];
    if (step?.kind !== "operation")
      throw new Error("Expected a verifier invocation");
    step.operation.version = "99.0.0";
    const raw = JSON.stringify(draft);
    expect(await authoring.importWorkflow(raw)).toMatchObject({
      source: raw,
      validation: { valid: false, phase: "semantic", document: draft },
    });
  });

  test("builds branches using exact catalog ports and looks up arm-local references", async () => {
    const catalog = await authoring.catalogs();
    const verifier = findOperation(catalog, {
      id: "verifier.verify",
      version: "1.0.0",
    });
    if (!verifier) throw new Error("Missing verifier contract");
    expect(
      findOperation(catalog, { id: "verifier.verify", version: "0.0.0" }),
    ).toBeUndefined();
    const inputs = {
      task: { type: { kind: "string", nullable: true }, default: null },
    } as const;
    const payload = expression.literal({
      title: "Review",
      body: "workflow",
      labels: [],
    });
    const check = invoke("first", verifier, { document: payload });
    const review = invoke("only_on_pass", verifier, { document: payload });
    const authored = await authoring.exportWorkflow({
      ir_version: "0.2",
      inputs,
      body: sequence(
        check.step,
        branch(
          "decision",
          expression.and(
            check.output("result", "passed"),
            expression.not(
              expression.compare(
                "eq",
                inputReferences(inputs)("task"),
                expression.literal("skip"),
              ),
            ),
          ),
          sequence(review.step),
          sequence(),
        ),
      ),
      outputs: {
        passed: {
          type: { kind: "boolean" },
          value: check.output("result", "passed"),
        },
      },
    });
    if (!authored.valid) throw new Error(JSON.stringify(authored.diagnostics));
    expect(JSON.parse(authored.canonical).inputs.task.default).toBeNull();
    expect(
      (
        await authoring.references(
          authored.canonical,
          { kind: "boolean" },
          {
            sequence: "/body/steps/1/then",
            before: 1,
          },
        )
      ).map((ref) => ref.label),
    ).toEqual(["first.result.passed", "only_on_pass.result.passed"]);
    expect(
      (
        await authoring.references(
          authored.canonical,
          { kind: "boolean" },
          {
            sequence: "/body/steps/1/else",
            before: 0,
          },
        )
      ).map((ref) => ref.label),
    ).toEqual(["first.result.passed"]);
  });

  test("keeps canonical output and JSON object keys when decoding the host response", async () => {
    const result = await authoring.exportWorkflow({
      ir_version: "0.1",
      inputs: {},
      body: sequence(),
      outputs: {
        payload: {
          type: { kind: "json" },
          value: expression.literal(JSON.parse('{"__proto__":{"keep":true}}')),
        },
      },
    });
    if (!result.valid) throw new Error(JSON.stringify(result.diagnostics));
    const value = result.document.outputs.payload?.value;
    if (
      value?.kind !== "literal" ||
      !value.value ||
      typeof value.value !== "object"
    )
      throw new Error("Expected object output");
    expect(Object.hasOwn(value.value, "__proto__")).toBe(true);
    expect(result.canonical).toContain('"__proto__":{"keep":true}');
  });

  test("loads examples and compiles Python with the frontend's source map", async () => {
    const result = await authoring.compilePython(
      await fixture("branching/workflow.py"),
      "branch.py",
    );
    expect(result.document).toEqual(await authoring.example("branch-python"));
    expect(result.source_map["/body/steps/1/then/steps/0"]).toMatchObject({
      file: "branch.py",
    });
  });
});
