# Conductor workflow authoring SDK

`@conductor/workflow-authoring` builds portable IR 0.1 and 0.2 documents and calls Conductor's v1 authoring service. It provides catalog discovery, typed operation and port mappings, branch expressions, visible references, validation, examples, and restricted Python compilation. Rust owns validation, including type compatibility, operation versions, and branch scope.

From the Conductor root, build the SDK and generate its TypeDoc reference.

```sh
pnpm build
pnpm --filter @conductor/workflow-authoring run docs
```

Open `packages/workflow/authoring/dist/docs/index.html` for the generated reference. The [verifier example](examples/verify.mjs) builds and exports a sequence. It uses the built-in verifier catalog and requires a frontend-enabled `aixand-ir` binary.

```sh
cargo build --locked --manifest-path workflow/ir/Cargo.toml -p aixand-ir-cli --features frontend
node packages/workflow/authoring/examples/verify.mjs workflow/ir/target/debug/aixand-ir
```

`invoke` takes an exact operation definition and a caller-selected invocation ID. When a definition is known at build time, TypeScript checks the supplied port names and required input mappings. Catalog definitions discovered at runtime are checked by the service. `inputReferences` links expressions to declared inputs, and `invocation.output` links them to outputs. Branches use IR 0.2 and caller-selected IDs.

## Import and export

Pass portable JSON text to `importWorkflow`. The result retains `source` verbatim and includes the service's `validation`. Syntactically and structurally valid drafts retain their `document` even when the selected catalog cannot validate them. A structural failure still returns the original source with diagnostics.

Pass a `Workflow` or the original JSON text to `exportWorkflow`. Write `canonical` only when `valid` is `true`. Use original JSON text when round-tripping an untouched import. Version selection, operation identities, invocation IDs, and explicit `null` defaults are carried by the document. Keep any surrounding application draft or revision identifiers with the draft record. Suite's canvas archives use Suite's draft loader.

## Suite transport

Use the existing authenticated request function for `/api/workflows/ws`. It must return the outer gateway frame's `result` field and reject transport failures. The SDK decodes the v1 response and exposes service errors through `AuthoringError`.

```ts
import { WorkflowAuthoring } from "@conductor/workflow-authoring";

const authoring = new WorkflowAuthoring((request) => connection.request("author", request));
const draft = await authoring.importWorkflow(text);
const exported = await authoring.exportWorkflow(draft.source);
if (exported.valid) {
  save(exported.canonical);
}
```

The Node-only `@conductor/workflow-authoring/local` entry point uses the same API through `aixand-ir author`. Both entry points accept and return portable authoring records. Workflow execution uses the existing Runner or IR execution entry point.

## Verify against Rust and Suite

Set `CONDUCTOR_IR_CLI` to the absolute path of the built binary when running `pnpm test` in Conductor to enable the Rust-backed SDK tests. In Suite's `apps/server`, set `AIXAND_TEST_WORKFLOW_AUTHORING_SDK` to the absolute path of this package's built `dist/index.js` before running `npm run test:workflows:protocol`. That test builds a workflow with Suite's editor helpers and the SDK, compares both canonical exports, then executes both through the authenticated gateway.


## Orchestration MCP permissions

With Sentinel configured, Conductor checks `workflow.draft.prepare` before sending source to the IR executable. Set `CONDUCTOR_WORKFLOW_SCOPE` even when a connection provides only authoring tools. Without a valid scope the draft tools return `policy_unavailable`. Configure Sentinel's `policy grant-workflow-author` with the trusted actor, project, scope, permitted languages and a source byte limit.

| Tool | Resource | Language |
| --- | --- | --- |
| `validate_workflow_draft` | `validate` | `json` |
| `compile_workflow_draft` | `compile` | `python` |

The request binds the exact source and optional filename by digest. The owner route identifies the configured executable path by digest. Approvals use the operation key from the pending review. Catalog discovery and example lookup do not submit draft text. The local SDK does not implicitly load the MCP policy.

A publisher needs [registry authority](../definitions/README.md#sentinel-policy-for-publication-and-reads) to create a revision. Publication performs its own mandatory validation. A publisher can publish a validated artifact without access to the two interactive draft tools.
