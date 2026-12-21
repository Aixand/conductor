# Published workflow definitions

`@conductor/workflow-definitions` publishes validated portable IR artifacts in one trusted workspace scope. Each reference uses the schema `aixand.workflow-definition-ref/v1` and contains `scope`, `definitionId`, and `digest`. The digest is the lowercase SHA-256 of the canonical UTF-8 JSON returned by the Rust authoring validator.

## Local SDK

Use the Node entry point with a private state directory, a scope selected by your host, and a frontend-enabled Conductor IR executable. Publication accepts the SDK's canonical export or the editor's original IR JSON text. The validator selects the IR version from the document. Identical canonical bytes under the same scope and definition ID return the original publication receipt.

```ts
import { openLocalWorkflowDefinitions } from "@conductor/workflow-definitions/local";

const definitions = openLocalWorkflowDefinitions({
  directory: "/absolute/path/to/definition-state",
  scope: "workspace-example",
  irCliPath: "/absolute/path/to/conductor/workflow/ir/target/debug/aixand-ir",
});
try {
  const published = await definitions.publish({ definitionId: "document-review", source });
  const artifact = await definitions.resolve(published.reference);
  await submit({ key: submissionKey, workflow: artifact.workflow, inputs });
} finally {
  definitions.close();
}
```

`resolve` verifies the stored digest before returning canonical bytes and the parsed workflow for admission. `list` takes optional `definitionId`, `limit`, and `after` fields and returns metadata in publication order. Use `nextAfter` to continue a listing. Drafts keep their existing owner and can contain diagnostics. Publication and submission are separate explicit actions.

## Sentinel policy for publication and reads

The Conductor orchestration MCP authoring group uses the host's configured Sentinel policy. A local SDK host can pass an `OperationPolicy` as `policy` when opening the registry. The registry evaluates `workflow.definition.publish` for each fresh publication and retains the decision ID in the publication receipt. The decision binds the canonical digest, IR version, definition ID, scope, and registry route. Supply a stable `key` in `publish` to redeem an approval for the same content and target.

`workflow.definition.list` evaluates the requested definition filter and page. `workflow.definition.read` evaluates an exact definition ID and digest when resolving an artifact or recovering a prior publication receipt. A host can grant individual reads and filtered listings independently. Draft validation remains available through the configured authoring tools.

## Retire a revision

Enable `CONDUCTOR_MCP_RETIRE_DEFINITIONS=1` on the trusted orchestration MCP authoring connection to expose `retire_workflow_definition`. Pass the complete reference, a reason, and a stable `key` if the host needs to redeem approval. The `workflow.definition.retire` decision binds the exact revision and reason. The registry keeps the original artifact and stores the retirement receipt alongside it.

Use the same registry scope and directory for publication, retirement, and Conductor execution. Workflow Control checks the selected reference and any prepared composition references at fresh submission or continuation registration. A retirement returns `definition_retired` for a new admission, and a scheduled workflow records a rejection for that occurrence. Accepted jobs and accepted continuation registrations retain their IDs and results. A retry after retirement can recover an exact previously accepted continuation through Runner. Policies for direct Runner access, inline IR, and individual child starts inside an accepted workflow apply at their own entry points.

### Protected revisions

With a policy configured, the registry supplies `context.publication_effects` on each fresh publication. Conductor counts the operation records across both arms of every branch. It exposes `agent_launches`, `agent_actions`, `chats`, `local_checks`, `other`, `branches`, `source`, `protected` and `schema_version`. Only the bundled verifier at version 1.0.0 counts as a local check. Explicit catalogs and injected validators are treated as custom. Unknown step shapes fail before a write.

Use Sentinel's `policy review-workflow-effects` for `workflow.definition.publish` and separately for `workflow.template.save`. Every saved template is protected because its execution context can change outside the step body. The save route takes a snapshot before authorization, and the approved digest covers the title and complete template. Use a fresh request key after any edit. A replay of an existing revision still requires read access.

## Suite gateway

Build the Conductor packages with `pnpm build` and build the IR CLI with `cargo build --locked --manifest-path workflow/ir/Cargo.toml -p aixand-ir-cli --features frontend`. Configure the following absolute paths on the Suite development host before starting Suite Server.

```sh
export SUITE_CONDUCTOR_DEFINITIONS_MODULE=/absolute/path/to/conductor/packages/workflow/definitions/dist/local.js
export SUITE_CONDUCTOR_DEFINITIONS_HOME=/absolute/path/to/private/definition-state
export SUITE_CONDUCTOR_IR_CLI=/absolute/path/to/conductor/workflow/ir/target/debug/aixand-ir
```

Suite derives the trusted scope from its authenticated workspace database path. Clients use the scope in the returned publication receipt. When Suite has `WORKFLOW_CATALOG_PATHS` configured, publication uses the same catalog selection as editor validation.

The authenticated `/api/workflow-jobs/ws` gateway accepts these commands in the usual `{ id, op, args }` envelope.

| Operation | `args` | Result |
| --- | --- | --- |
| `publish_definition` | `definitionId`, `source` | Publication receipt with the exact revision reference |
| `resolve_definition` | The complete reference | Canonical artifact, parsed workflow, and publication metadata |
| `list_definitions` | Optional `definitionId`, `after`, `limit` | Scoped publication metadata and an optional cursor |
| `submit_definition` | `submission` containing `key`, `reference`, optional `inputs` and `metadata` | Existing Runner admission receipt |

Suite resolves the reference and forwards the materialized workflow through Runner's normal `submit` operation. On that route it records the verified reference as `conductor.definition_ref` in submission metadata. Runner persists the workflow and handles execution, key conflicts, and replay. Use the existing `lookup` operation with the key to recover a receipt when the registry is unavailable after submission.

The SDK and gateway report `definition_scope` for a foreign scope, `definition_not_found` for an absent exact revision, and `definition_digest_mismatch` for changed stored bytes. Invalid publication returns `definition_invalid` with IR diagnostics. Suite returns `definition_unavailable` when its local registry cannot open or complete an operation.

## Suite supervisor workflow library

The Suite Command library uses the same private registry and authenticated workspace scope. `command-workflows` lists the latest revisions, `command-workflow-save` creates an immutable revision under a stable request key, and `command-workflow-get` returns the full template with an exact revision reference. Updates supply the current `expectedRevision`. The older revision and its reference remain available after an edit.

The library preserves the complete version 2 native chat template or executable graph, including its outer execution policy. A monitor receives explicit `workflowGrants` with a saved workflow ID and revision. A live evaluation can run a granted revision through `run_command_workflow`. Suite prepares the template for the captured project and Workflow Control submits it to Runner. The monitor retains the accepted job identity and observes its outcome.

## Workflow Manager handoff

The initial registry uses a private SQLite database. A Workflow Manager adapter can implement `WorkflowDefinitions` once its public API can bind the trusted workspace scope, publish idempotently, list revisions, and retrieve exact canonical bytes that match the reference. Qualify both implementations with the same scope, digest, and replay checks before selecting the Manager as the owner. Agent-facing publication belongs to the [agent-facing orchestration MCPs](../../../docs/guides/mcp.md#agent-facing-orchestration-mcps).

The local registry tests use `CONDUCTOR_IR_CLI`. To qualify Suite with real Runner, set `AIXAND_TEST_CONDUCTOR_DEFINITIONS_MODULE`, `AIXAND_TEST_CONDUCTOR_IR_CLI`, and `AIXAND_TEST_WORKFLOW_RUNNER` to the built module and binaries, then run `npm run test:e2e -- test/workflow-jobs.e2e-spec.ts` from Suite's `apps/server`.
