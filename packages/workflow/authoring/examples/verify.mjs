import {
  expression,
  findOperation,
  inputReferences,
  invoke,
  sequence,
} from "@conductor/workflow-authoring";
import { localAuthoring } from "@conductor/workflow-authoring/local";

const binary = process.argv[2];
if (!binary)
  throw new Error("Pass the path to a frontend-enabled aixand-ir binary");

const authoring = localAuthoring(binary);
const contract = findOperation(await authoring.catalogs(), {
  id: "verifier.verify",
  version: "1.0.0",
});
if (!contract) throw new Error("The verifier contract is unavailable");

const inputs = { body: { type: { kind: "string" } } };
const input = inputReferences(inputs);
const check = invoke("review", contract, {
  document: expression.object({
    title: expression.literal("Workflow review"),
    body: input("body"),
    labels: expression.array(expression.literal("example")),
  }),
  required_terms: expression.array(expression.literal("workflow")),
});
const result = await authoring.exportWorkflow({
  ir_version: "0.1",
  name: "review",
  inputs,
  body: sequence(check.step),
  outputs: {
    passed: {
      type: { kind: "boolean" },
      value: check.output("result", "passed"),
    },
  },
});
if (!result.valid) throw new Error(JSON.stringify(result.diagnostics));
console.log(result.canonical);
