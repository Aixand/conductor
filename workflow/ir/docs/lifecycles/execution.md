# Execution, branching and host graphs

Normal workflow execution is a recursive sequential interpreter. Each operation awaits its binding-defined completion, validates the entire output record, then publishes it atomically. Unused results do not remove producing effects. Failure prevents later operations and final output evaluation.

```mermaid
sequenceDiagram
  accTitle: One operation publication boundary
  accDescr: After whole-workflow preparation the executor evaluates inputs, invokes a resolved binding, checks the complete output record and only then publishes and advances. Any failure stops progression.
  participant E as Executor
  participant B as Binding
  participant P as Published values
  E->>E: Evaluate inputs, defaults, type and scope checks
  E->>B: InvocationContext and values
  B-->>E: Complete result or Failure
  E->>E: Normalize and validate complete outputs
  E->>P: Publish immutable record
  E->>E: Advance to next selected step
```

## Observable transitions

| Observation | Meaning | Does not establish |
| --- | --- | --- |
| `Prepared` with warnings | Runtime preparation passed | Any binding invocation happened |
| `Started` | Arguments evaluated and checked; dispatch begins | External effect completed |
| `Published` | Complete checked output record entered the environment | Durable checkpoint or exactly-once external effect |
| `BranchEvaluated` | One condition evaluation succeeded, boolean result and selected arm known | Unselected-arm invocations occurred |
| `Failed` | Contextual execution failure emitted on instrumented step paths | Every possible preparation/output/host failure emits this event |
| `Completed` | Final outputs evaluated and checked | Owning-scope cleanup succeeded |

Observers are synchronous host callbacks, not a retained event store. The returned result/failure remains authoritative, including failures outside step-event emission. [runner.rs](../../crates/aixand-ir-runner/src/runner.rs) defines event placement.

## Resume a standalone run after approval

Use an SDK-enabled `aixand-ir` and the same prepared SDK configuration for both commands. Put the journal in a private directory. A new run creates the journal and records each invocation before dispatch.

```sh
aixand-ir run workflow.json --sdk-config sdk.json --state run.jsonl
```

When a binding requires review, read `details.policy.approval_id` in the CLI error and have an authorized operator review it in Sentinel. Resume with the same workflow, inputs, catalogs, SDK configuration, and working directory.

```sh
aixand-ir run workflow.json --sdk-config sdk.json --state run.jsonl --resume
```

The CLI supplies the retained approval only to the original binding. The effect owner decides whether to accept it. A pending approval can be resumed again after review. Concurrent processes cannot own the same run journal. A completed journal returns its saved JSON result.

The interpreter restores published JSON values from the journal. It reopens external Carrier mailboxes using configured credentials and verifies saved messages against authenticated history. It can retry an interrupted keyed Carrier send or reply, or an acknowledgment. The journal can contain message text, screen content, and workflow outputs.

### Review a rejected terminal write

If a journaled `aixand.agent.send` fails with `UndercurrentError`, inspect the session before deciding whether to resume. The CLI allows fresh admission when `details.product_category` is `revision_precondition_failed`, `details.effect_certainty` is `known_absent` and the SDK's `details.blocked_input_id` identifies that exact step. Undercurrent checked the revision before writing anything. The CLI keeps the job budget open and discards the redeemed input approval.

Use `--resume` on the original journal if the input is still appropriate. The SDK requests a new decision and checks readiness and the process identity before another guarded write. The CLI never retries this write automatically. Missing evidence, a different delivery key or an uncertain outcome still require reconciliation. This rule covers direct sends. Launch setup and peer delivery have their own recovery rules.

### Recover a Carrier send or reply

With `--state`, version 3 journals assign a stable message key to each `carrier.message.send` and `carrier.message.reply` when `idempotency_key` is omitted or null. The key uses the run and invocation identities. The same step in a separate run gets a different key. An explicit key keeps its original value and sender scope.

If the CLI exits before saving the receipt, resume uses the original key and any pending approval. Carrier returns the existing message for an identical committed request and rejects a conflicting destination, content or reply parent. Acknowledgment remains a separate operation. Keep the same external Carrier database, mailbox credentials and run journal available.

Version 1 and 2 journals still require an explicit key to retry interrupted sends and replies. A key generated after a crash cannot identify an earlier unkeyed write. In that case resume returns `effect_uncertain` before dispatch. Runs without a journal continue to use the keys supplied by the workflow.

### Resume a reviewed mailbox read

With Carrier mailbox read enforcement enabled, `carrier.mailbox.wait` and `carrier.message.wait_for_reply` can pause for a `carrier.message.read_pending` review. Approve the exact request shown in `details.policy` and resume the same journal. That approval applies to the first poll. An empty page does not authorize future polls.

When a completed step has a saved message, the CLI verifies it against the original sender's sent history or the recipient's inbox. Each such read can require its own `carrier.message.read_sent` or `carrier.message.read_inbox` review. The CLI reports `details.restore_message_id` and retains the review per invocation and message in a `history_review` record. Update all CLI installations that share a journal before using this record.

Carrier rechecks the exact page and current authority on every resume. If a previous review no longer applies, the CLI stops and discards that read approval. Resume again to request review of the current page. An approved read still has to match the original message identity and content. Rechecking history does not repeat a published send, consume an acknowledgment approval or settle an open run budget. A completed run returns its saved result.

### Recover a host application

A host can install a [read-only result lookup](../integrations/sdk.md#recover-a-host-application-result) for an application before dispatch. After an interruption, use `--resume` with the original journal. A matching completed receipt releases the next step. Missing or inconsistent evidence keeps the original job budget open and returns `effect_uncertain`. An application without a lookup stays on hold for owner reconciliation. Resume never calls its dispatch function again for the interrupted step.

### Recover a managed launch

For a journaled launch, `ProviderPlacementChanged` can occur before the SDK provisions any mailbox or contacts Agent Manager to start a process. The CLI requires both `details.effect_certainty = "known_absent"` and an exact `details.blocked_launch_id` for this invocation. Inspect the directory and profile before using `--resume`. The SDK resolves the target again and requests fresh admission under the original job budget. An error after mailbox provisioning or a launch attempt does not carry that proof. Keep the original SDK files for reconciliation.

Keep the entire SDK state directory and the IR journal. For agents without a mailbox and for external Carrier bindings, the SDK records a stable managed run ID before dispatch. If the CLI exits during launch, resume looks up the existing run. Agent Manager must have saved the original Undercurrent start time. The live session must match the run ID, workflow label and original process. Missing or ambiguous evidence keeps dependent steps on hold. Resume never starts another process.

If Agent Manager lost the runtime's start reply, its supervisor can verify the first running process against the original private launch marker and saved configuration. Wait for reconciliation and resume the same journal. A matching label on a restarted session cannot establish the original start. Leave the job budget open while the launch is uncertain.

A pending launch can finish its first setup under normal SDK input policy. The SDK checks the process after admission and consumes the pending record before sending any input. A crash during recovery can leave the launch record and the active manifest in separate run directories.

If the process is running but the first setup write failed, inspect the session before using `--resume`. A matching Suite SDK can reopen setup when Undercurrent explicitly reports `revision_precondition_failed` with `known_absent`. It discards the spent setup approval. Resume verifies the original process, requests fresh input authorization and checks that the original delivery key still has no receipt. The launch step stays in progress with the same job budget. This covers both plain instructions and Carrier setup.

If setup might have reached the terminal, recovery requires the exact terminal receipt. For an agent without a mailbox, Undercurrent confirms the write under the launch key. Recovery restores the receipt used by the next wait without sending the instructions again. Older unbound checkpoints support reattachment only when launch setup supplied no instructions.

For a new journaled `aixand.agents.get`, use a matching Suite SDK. The CLI retains a reference to the private SDK manifest and an identity digest. On resume the SDK checks the original runtime home, managed agent, session and process start. An attached agent remains outside `--stop-owned` cleanup. An explicit authorized stop can still terminate it. Older session-only checkpoints cannot establish the original process start.

New journals assign a stable delivery key to each `aixand.agent.send`. For an unbound agent, resume can restore a saved receipt or recover a lost receipt from Undercurrent's retained evidence for the exact write. This requires terminal receipt inspection in both the SDK and the daemon. Resume waits using the saved revision or a newly sampled revision after owner confirmation. The query never sends input. Missing, uncertain, or conflicting evidence stops recovery. Interrupted writes in version 1 journals still lack the stable key needed for this lookup.

Journaled runs use detached SDK scopes. Use an explicit workflow stop when the workflow owns agent termination. A completed binding with an opaque output that lacks a restore contract yields `checkpoint_unavailable` on recovery. An interrupted effect without a safe retry or reconciliation contract yields `effect_uncertain` and requires owner reconciliation.

### Restore a Carrier-bound agent

Use an external Carrier service, a persistent SDK `connection.state_dir`, and matching builds of the Suite SDK and IR CLI. Keep the original private SDK directory, credentials, delivery database and workflow journal together. The CLI records the launch key, SDK directory name and a digest of the original owner identity. It never stores mailbox credentials in the workflow checkpoint.

Resume can restore the original running process with its existing inbox and receipt mailbox. If the CLI exited before recording the launch result, the SDK uses the launch key to locate the original private manifest. Once setup was submitted, it verifies the exact setup prompt, terminal delivery and Carrier acceptance, then waits for stable readiness. This path never launches a replacement.

For each direct input, the SDK checks the exact prompt and delivery key against the locked delivery database and Undercurrent, then confirms the sender and acceptance token in Carrier history. The inbox and new sends wait until all recorded writes have been verified. A lost write reply does not trigger another prompt.

An interrupted peer delivery also requires the original message from authenticated inbox history. Recovery verifies the recipient, message ID, reconstructed prompt, terminal delivery and acceptance. It acknowledges the message only if still pending, then waits for the same process to become ready.

For a Carrier history or acknowledgment review during acceptance, approve the operation in `details.policy` and resume with the original SDK directory. If this blocks a later send before its own admission, the SDK returns `details.blocked_input_id`. Only an exact match with that send's delivery key permits fresh admission. An absent or mismatched key leaves the send in reconciliation. The receipt approval cannot authorize the later input.

If verification fails while a later step awaits approval, the original run budget stays open. Restore the evidence and resume the same journal. An unexpected exit, replacement process, missing proof of terminal delivery, missing Carrier acceptance or an interrupted launch without a unique SDK locator requires owner reconciliation. A private Carrier service cannot be reopened across CLI processes.

### Verify a journaled agent stop

Each explicit `aixand.agent.stop` in a new journal uses its own invocation key. The SDK checks the process after policy admission and sends the observed revision as a precondition. Keep the original private SDK directory and the terminal session record. Use matching versions of the CLI, Suite SDK, Undercurrent Python client, bridge and daemon.

After a lost reply, `--resume` checks the original stop receipt at Undercurrent. That check includes the process start time, force setting, expected revision, delivery key and session ID. It never sends a second stop. A confirmed stop allows the workflow to verify earlier inputs on the terminated session and advance to later steps. A stopped Carrier agent stays detached from its inbox.

An independent stop, a missing receipt or a replacement process blocks recovery. A daemon restart preserves the receipt. Starting a new process in the session clears it. The contract applies to explicit journaled steps. Host cleanup with `--stop-owned` has a separate lifecycle.

If Undercurrent rejected a stale revision before signaling the process, inspect the session before using `--resume`. Fresh admission requires `revision_precondition_failed`, `known_absent` and a `blocked_stop_id` matching the original invocation. The SDK retains the rejected stop in its private directory. Resume checks the original run, session, process start and force mode before another decision. A new attempt uses the same delivery key and a newly observed revision. It cannot reuse the previous approval. The job budget stays open during review. Cleanup with `--stop-owned` leaves an explicit pending workflow stop to its original step.

## Branch state and resource lifetime

A branch evaluates its condition once, executes only its selected arm in order, restores the parent's publication environment and continues. A missing else is an empty false arm. Both arms are validated and all bindings resolved during preparation, including literal-false arms.

| Value / ID | Visibility |
| --- | --- |
| Workflow input and pre-branch operation value | Both arms and later enclosing steps |
| Value produced in one arm | Later steps in that arm and its descendants |
| Arm-local value after branch or in sibling arm | Rejected; no merge or branch outputs |
| Branch ID | Globally unique but has no output ports |
| Opaque resource created in selected arm | Remains in workflow Scope even after value environment is restored |

Global uniqueness includes mutually exclusive arms. `visible_operations` exposes the same lexical rules to authoring clients. Read the exact [0.2 contract](../branching-v0.2.md#lexical-values-and-ids), [runner branching tests](../../crates/aixand-ir-runner/tests/branching.rs) and [core branching tests](../../crates/aixand-ir/tests/branching.rs).

## Review standalone placement

Set `AIXAND_IR_SENTINEL_PLACEMENT` to a trusted installation ID and enable [standalone run budgets](#standalone-run-budgets). Publish a [placement rule](https://github.com/Aixand/sentinel/blob/main/src/sentinel/examples/standalone-placement.json) for the project. The CLI calls `standalone.workflow.place` before starting a budget or entering live recovery. The journal binds enrollment to the original submission. Removing the setting on resume fails the journal check. A different installation can continue the same journal only after fresh placement admission.

The request identifies the actor, installation, OS, architecture and CLI version. `context.engine_digest` is the SHA-256 of the executable. `context.workspace_path_digest` hashes the canonical working directory in the platform's native path encoding. Provider launches have separate environment and directory identity checks. The workflow and submission digests bind the workflow revision and its inputs and configuration. A placement decision cannot authorize a budget, provider launch, input or stop.

For `policy_approval_required`, review the operation and `details.approval_id` and resume the original journal. A pending review stays on the same attempt while the target is unchanged. A different target or a subsequent execution attempt gets a new decision. If a redemption reply is lost, the CLI reuses its evaluation key with approval revalidation. Review delays can consume a running job's deadline. Recovery still checks the budget before dispatch. Completed results and terminal failures retain their existing settlement paths.

## Standalone run budgets

If Sentinel returns `budget_queue_waiting`, resume the same state file with `--resume` before the deadline reported in `details.job_queue.expires_at`. The CLI retains the exact entry and asks Sentinel for admission again before initializing the workflow. A terminal expiry or withdrawal requires a new execution.

Set `AIXAND_IR_SENTINEL_ROOT_BUDGETS=1` and configure `AIXAND_IR_SENTINEL_URL`, `AIXAND_IR_SENTINEL_TOKEN`, `AIXAND_IR_SENTINEL_PROJECT`, and `AIXAND_IR_SENTINEL_ACTOR` in the trusted CLI environment. `AIXAND_IR_SENTINEL_SCOPE` defaults to the project. Supply `--state` with a private journal path so approval and settlement can be recovered on `--resume`. The optional `AIXAND_IR_SENTINEL_USAGE_ESTIMATE` takes the same runtime, token, or cost estimate as Runner.

If a run spans a [scheduled Sentinel rotation](../../../../docs/guides/sentinel.md#rotate-sentinel-credentials), set `AIXAND_IR_SENTINEL_NEXT_TOKEN` alongside the current token. Resume the same journal after the switch. The project, actor, scope and Sentinel origin must still match.

When the project requires estimate evidence, include the configured `source` in that estimate. An independent project meter posts an attestation for `job.run` on the `standalone-ir` route. After a missing or stale attestation is replaced, use `--resume` with the same state file and estimate. [Sentinel estimate evidence](https://github.com/Aixand/sentinel/blob/main/docs/guides/admission.md#require-independently-attested-usage-estimates)

Publish a `job.run` policy for `context.conductor_operation = "workflow.submit"` and `context.owner_route = "standalone-ir"`. The request includes the workflow's IR version and a digest of its content, inputs, and trusted configuration. Sentinel records the budget start before the CLI initializes SDK bindings or runs a workflow step. SDK effect policies continue to apply separately.

When a review is required, approve the reported ID in Sentinel and run the same command with `--resume`. The CLI retains and reuses its journaled decision, confirms a heartbeat before entering the workflow, and reports heartbeats while it runs. A process exit during a review or an uncertain effect leaves the run available for recovery or operator reconciliation. An operator-reconciled budget prevents further execution from that journal. A completed journal can recover a lost settlement reply and return its original output.

Governed runs also support `--stop-owned` with `--state`. The journal retains the selected cleanup mode. Run settlement accounts for workflow execution. Detached agent sessions retain their own lifecycle and effect policies.

## Host graph APIs

The executor also exposes flat graph execution for a host such as durable Runner. Dependencies are separate Rust API arguments, not workflow document fields. This API does not change the sequential semantics of ordinary `run`/`run_json`.

| API / state | Current behavior | Host responsibility |
| --- | --- | --- |
| `validate_graph` | Flat operations only; dependencies cover every operation, name distinct earlier parents, and cover every step-reference via ancestry | Supply graph dependency map in document order |
| `run_graph_json` | Prepares JSON interfaces; schedules ready independent operations concurrently; validates restored records; callback receives JSON-serializable publications | Own scope, persistence, trustworthy restored state and failure/recovery policy |
| Opaque graph outputs | Remain in live scope; cannot be persisted as JSON | Do not treat a missing JSON callback as a serializable checkpoint |
| `GraphRevision` | Workflow, dependency map, revision, held flag, previously claimed IDs | Keep admitted active work consistent with revisions |
| `run_graph_controlled` | Polls control, claims before admission, keeps active invocation state, publishes and seals through host callbacks | Implement admission/revision/storage authority |
| Held revision | Previously claimed work may reconcile; new admission remains held | Distinguish reconciliation from new effects |
| Controlled operation failure | Calls `fail` except for `effect_uncertain` and `binding_panic`, then cancels child token | Preserve uncertainty and inspect original identities |

[GraphControl](../../crates/aixand-ir-runner/src/control.rs) has no storage dependency. Graph methods borrow a caller-owned scope and do not provide the owned JSON wrapper's detached cleanup supervisor. Review host cancellation and recovery separately; portable tests do not prove durable graph safety. Integration evidence is in [Runner graph tests](../../../runner/tests/graph.rs), with the [Runner source entry](../../../runner/src/lib.rs) as the boundary to follow.

Normal invocation failure, partial-output rejection, panic context and uncertain-effect retention are covered by [executor conformance tests](../../crates/aixand-ir-runner/tests/conformance.rs). There is no automatic retry or rollback in the interpreter.

## Rust embedding

```rust
use aixand_ir::{parse_catalog, parse_workflow, CatalogRegistry, VERIFIER_CATALOG};
use aixand_ir_runner::{BindingRegistry, CleanupPolicy, Runner};
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
let workflow = parse_workflow(&std::fs::read_to_string("examples/verifier.json")?)?;
let catalogs = CatalogRegistry::new([parse_catalog(VERIFIER_CATALOG)?])?;
let mut bindings = BindingRegistry::default();
aixand_ir_verifier::register(&mut bindings)?;
let result = Runner::new(catalogs, bindings).run_json(
    &workflow,
    serde_json::json!({"title":"Architecture", "body":"A workflow invokes operations."}),
    CleanupPolicy::Detach,
    CancellationToken::new(),
).await?;
assert_eq!(result["result"]["passed"], true);
Ok(())
}
```

For opaque inputs/results, create a `Scope`, register bindings and call `Runner::run`. Keep that scope live while using returned capabilities and call `scope.close().await` when finished. `Scope::insert` stores native values separately from identity tokens; `Scope::get` checks registration and adapter compatibility. A cloned token preserves identity. Creating an `Opaque` token by hand does not make it valid.

`run_json` owns its scope; `run_scoped_json` consumes a scope configured by the caller. Both require JSON-only workflow interfaces, close the scope on every ordinary outcome, and supervise cleanup when the calling future is dropped. Cancellation is cooperative and never promises rollback or exactly-once effects. Bindings must implement cancellable I/O; a blocking implementation cannot be forcibly interrupted safely.
