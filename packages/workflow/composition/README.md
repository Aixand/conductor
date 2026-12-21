# Workflow composition

`@conductor/workflow-composition` expands reusable fragments and prepares plans for nested published definitions. Both operations use the existing Rust IR validator for type compatibility, reference paths, and portable document rules.

## Author-time fragments

A fragment is an ordinary IR 0.1 or 0.2 workflow used as an isolated template. `appendFragment` validates the template, checks input bindings against the parent at the insertion point, and appends its steps to the parent's root sequence. Caller bindings can use parent inputs and earlier root-visible outputs. An omitted binding uses the fragment input's default when present. The caller explicitly selects which fragment outputs the resulting workflow exports.

```ts
import { inputReference } from "@conductor/workflow-authoring";
import { appendFragment } from "@conductor/workflow-composition/fragments";

const expanded = await appendFragment(authoring, parent, reusableReview, {
  namespace: "review",
  inputs: { task: inputReference("request") },
  outputs: { passed: "review_passed" },
});
```

The namespace prefixes the fragment's invocation IDs and internal references. Reusing the same namespace with colliding IDs fails validation. Branch-local visibility continues to follow IR rules. Fragment inputs are substituted as expressions within the parent's execution scope. Projecting a known literal or constructed value requires that the selected member exists. The result is a validated ordinary workflow with canonical JSON. It uses IR 0.2 if either workflow uses IR 0.2.

## Published subworkflow plan v1

Use `compositionBounds(prepared)` to inspect the maximum work implied by a prepared plan before submission. Each occurrence of a shared subtree counts, including each possible mapped item. The function checks pinned digests and rejects cycles, invalid iteration settings and counts above the exact JSON integer range. The [Sentinel composition policy](https://github.com/Aixand/sentinel/blob/main/docs/integrations/workflows.md#limit-a-resolved-workflow-composition) enforces those bounds in Workflow Control and Runner. A depth of eight includes the root, so the exported `MAX_SUBWORKFLOW_DEPTH` permits seven child levels.

The plan schema `aixand.workflow-composition/v1` describes a root published definition and an array of exact revisions. Each entry includes `reference` and `calls`, including an empty `calls` array for a leaf. For each call, `id` is unique within its owning definition and `child` is the full published reference. The full reference contains the workspace scope, definition ID, and content digest. The plan uses one trusted workspace scope. Every listed revision must be reachable from the root, cycles are rejected, and every path can contain up to eight definitions including the root. Reusing an exact revision on independent paths is valid.

```ts
import { prepareSubworkflows } from "@conductor/workflow-composition";

const prepared = await prepareSubworkflows({
  schema: "aixand.workflow-composition/v1",
  root: parentReference,
  definitions: [
    { reference: parentReference, calls: [{
      id: "review",
      child: reviewReference,
      arguments: [{ input: "task", value: { source: "parent_output", name: "summary" } }],
      results: [{ output: "passed", as: "verified", type: { kind: "boolean" } }],
    }] },
    { reference: reviewReference, calls: [] },
  ],
}, definitions, authoring);
```

The authored order is a success-gated sequence after the owning workflow body completes. A call can read an owning `parent_input`, a body `parent_output`, an earlier sibling's declared `call_result`, or a `literal`. Named sources can carry an optional IR `path`. `arguments` names a child input at most once and covers every required input. A missing optional input uses the child's pinned default. `results` maps a child body output to a unique call alias with a declared type. An alias is visible to later siblings in that owning definition. Nested aliases belong to their own call records. Inline calls within an IR branch or operation sequence need a separate semantics decision.

All root and child public ports must carry JSON values. Preparation verifies the exact canonical artifact from the scoped resolver and validates argument types, result types, and paths through Rust. It reports duplicate mappings, missing ports, and forward call references before admission. Paths with conditional presence produce diagnostics and require a runtime check before child submission. The prepared snapshot includes exact canonical definitions with their call declarations in dependency order. The snapshot has schema `aixand.workflow-composition-prepared/v1`.

## Collection iteration v2

Use `aixand.workflow-composition/v2` and add `forEach` to a call to run its pinned child once per element of a JSON array. `collection` uses the same sources as plain arguments. `itemType` describes each element, and arguments can use `iteration_item` with an optional `path` or `iteration_index` for its zero-based position. `maxItems` is required and can be at most 100. `parallelism` is required and can be at most 8 and no greater than `maxItems`. Runner's worker pool can lower actual concurrency.

```ts
{
  id: "review_documents",
  child: reviewReference,
  forEach: {
    collection: { source: "parent_output", name: "documents" },
    itemType: { kind: "string" },
    maxItems: 20,
    parallelism: 3,
  },
  arguments: [{ input: "task", value: { source: "iteration_item" } }],
  results: [{ output: "passed", as: "verified", type: { kind: "boolean" } }],
}
```

The parent uses its retained inputs, body result, and prior aliases to resolve the array after its body completes. Runner checks its size and all item input mappings before admitting the first child. An empty array yields an empty array for every declared alias. A successful iteration publishes `{ "verified": [true, false] }` under its call ID in source order. Ordinary v2 calls keep scalar aliases. Later calls can read an entire alias array or project an item with an IR path.

Each child's durable key includes the parent job ID, call ID, and element index. Repeated values at different positions each get a child. Restart skips settled items and reconciles existing child jobs under their original keys. A failed, blocked, cancelled, or uncertain child closes admission, waits for already admitted siblings to settle, and prevents aliases and later calls from publishing. Uncertainty takes precedence over other child failures. Explicit parent cancellation uses the existing child cancellation and tombstone rules.

## Human approval v3

Use `aixand.workflow-composition/v3` with `humanWait` on a child call to require approval before admission. The request contains `prompt`, `responder`, and `timeoutMs` up to seven days. For example, `humanWait: { prompt: "Release the follow-up?", responder: "suite-operator", timeoutMs: 3_600_000 }`. A gate on an iterated call covers the full collection. Runner opens the wait after the parent body and earlier calls succeed. It retains the request and deadline without occupying a worker slot.

Read waits through `WorkflowControl.humanWaits` using the root submission key. It returns waits in the composed job tree, including their IDs and retained replies. Use `answerHumanWait` with the wait ID, stable response key, and `approve` or `reject`. The host supplies the authorized responder identity. Authenticated Suite operators use `suite-operator`. An operator-controlled MCP host can set `CONDUCTOR_WORKFLOW_RESPONDER` to register the answer tool. The ordinary workflow MCP host exposes wait inspection.

Approval releases the call. Rejection and expiry fail the requesting workflow before admission. Cancellation closes pending requests. The first accepted response remains authoritative, and replaying its original payload returns the same decision. Provider-specific turn approvals continue through Conversation Manager.

## Runner compatibility

| Definition or artifact | Current Runner behavior |
| --- | --- |
| Plain IR 0.1 or 0.2 | Existing execution path |
| Canonical expanded fragment | Existing execution path for its resulting IR version |
| Graph and native chat v1/v2 | Existing host-specific paths |
| Success-gated continuation | Existing Runner link and separate child job |
| Subworkflow authoring plan v1 | Resolve and validate it with `prepareSubworkflows` before submission. |
| Prepared snapshot v1 | Submit as the Runner `workflow` when `capabilities.workflow_composition` contains `1`. |
| Prepared snapshot v2 | Submit as the Runner `workflow` when `capabilities.workflow_composition` contains `2`. |
| Prepared snapshot v3 | Submit as the Runner `workflow` when `capabilities.workflow_composition` contains `3`. Approval inspection and response use `workflow_human_wait: [1]`. |

Submit the entire prepared snapshot as the inline workflow, with the root's normal JSON inputs and a stable submission key. The operation facade verifies that every pinned definition is published and active in the caller's registry. Runner retains the entire snapshot and checks each definition pin, even when the registry publishes newer revisions. The submission digest includes the call declarations. Configure the same registry on Runner to also check the pins at the final handoff. [Runner definition admission](../../../workflow/runner/README.md#workflow-definition-admission)

Runner owns the durable parent link, child job, input materialization, and result publication. It saves the parent body result before releasing the worker slot. Each call reserves a versioned deterministic key derived from the parent job ID and call ID. Runner commits child admission and the parent link together. A call publishes its aliases after the child and its required descendants complete. Missing values and type mismatches block the corresponding child submission. Child failure blocks later calls, and an uncertain child stays available at its original job ID.

The composed result is `{ "body": { ...rootOutputs }, "calls": { ...aliasesByCallId } }`. Aliases from nested calls stay on their owning child result and events retain the child job IDs. A cancelled parent blocks unsubmitted child keys through Runner's cancellation tombstones and propagates cancellation to admitted jobs. It retains uncertainty if a child's outcome cannot be reconciled.

Existing plain IR and success-gated continuations keep their original result shapes. An older Runner can execute a standalone definition or an expanded fragment. Composed calls require the advertised capability and the complete prepared snapshot. The composition and IPC conformance tests cover restart, single-worker availability, cancellation, and child failure. Set `CONDUCTOR_IR_CLI` and `CONDUCTOR_RUNNER_BINARY` to enable the registry-to-execution tests.
