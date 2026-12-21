# Runner outcomes and recovery

Recovery preserves the distinction between a retained job outcome and an external effect whose completion is unconfirmed. Repeating the original submission never creates a replacement attempt just because the client lost a response. Native reconciliation can resume existing identities; opaque execution cannot be reconstructed from event history.

```mermaid
flowchart TD
  accTitle: Recovery after an interrupted running attempt
  accDescr: Exclusive startup holds interrupted work that requires budget recovery approval. Other active attempts are reconciled according to the effective plan and the engine's resumability rules.
  O[Acquire exclusive home lock] --> R[Read active jobs and legacy suspensions]
  R --> B{Budget recovery required and no accepted cancellation?}
  B -->|Yes| H[Uncertain until Sentinel authorizes resume]
  B -->|No| W{Parked composition?}
  W -->|Yes| K[Retain parked parent]
  W -->|No| Q{Active attempt is resumable?}
  Q -->|Yes| C[Queue with retained checkpoint]
  Q -->|No| U[Uncertain: service_interrupted]
  C --> P[Check pinned engine before execution]
  U --> I[Inspect existing effects through their owner]
```

## Job outcome contract

| State | Meaning and follow-up |
| --- | --- |
| `queued` | Accepted, waiting for eligible claim or resumed reconciliation |
| `running` | Attempt claim and new `ATT-` identity retained; execution active |
| `completed` | Execution returned JSON and cleanup succeeded; caller still evaluates application result |
| `failed` | Execution error or result over 8 MiB; absence of external effects is not implied |
| `cancelled` | Unstarted queued job removed, or cooperative cancellation returned with successful cleanup |
| `blocked` | Effective plan's pinned engine differs at claim; inspect configuration before new reviewed work |
| `uncertain` | Interrupted work that needs budget recovery review or external inspection, panic, unconfirmed cleanup or effect, failed journaling, or shutdown timeout |

An SDK failure with `details.effect_certainty = "unknown"` leaves the job and tracked operation uncertain. Runner retains the original error code, invocation and attempt. It keeps the budget open and withholds dependent failure notices. Inspect the original owner record before taking further action. An opaque SDK graph still cannot resume automatically. A confirmed rejection with `known_absent` can follow ordinary failure handling when cleanup is complete.

If cancellation, a background error or a failed parallel step interrupts a pending SDK write, inspect the job's `error.cleanup_errors`. Each unconfirmed call has code `effect_uncertain`, the invocation ID and the operation identity. The primary error still identifies the original failure. Runner holds the budget and skips the failure notice even if closing the resource scope succeeds. Submitting the same key returns the original job and attempt.

This check covers launches, terminal writes and stops, application execution, mailbox provisioning, and Carrier sends, replies and acknowledgments. Cancelling while waiting for Runner placement review precedes the launch. Read-only waits and inspections can be interrupted without creating an unresolved write. Custom bindings can wrap the owner call with `InvocationContext::track_effect` after approval to get the same behavior.

The model considers every state except queued/running settled. Uncertain is therefore settled for polling, although eligible native work can later be explicitly resumed. Job state, plan phase and per-task status are separate dimensions.

## Resumability is an engine decision

| Work | Current recovery behavior |
| --- | --- |
| Native chat format | `WorkflowEngine` declares resumable; checkpoint retains stage identities, results, acknowledgment and delivery |
| Graph containing only `workflow.value`, `workflow.text`, `verifier.verify`, `aixand.project.chat`, `carrier.human.deliver` | Resumable; restore published JSON and reconcile host effects using stable job/step IDs |
| Graph with other operations, including opaque SDK resources | Not resumable, even if some values happen to be JSON |
| Standalone portable IR through `IrEngine` | Not resumable; no generic automatic retry or step restoration |
| Custom embedded engine | Must explicitly implement resumability and journal semantics; default trait behavior is false |

Startup normally converts active resumable attempts to queued and nonresumable attempts to uncertain. When the job's budget requires a recovery check, Runner keeps the interrupted attempt in `uncertain` with `budget_recovery_authorization_required`. This also covers parked compositions and legacy attempts automatically requeued before upgrade. Runner retains the attempt identity, checkpoint, and budget reservation while the job waits. Accepted cancellation can still resume cleanup. The next worker claim creates a new attempt ID while keeping the job and effect identities. `resume` checks the effective submission's resumability, applies the required policy to the exact job and control revision, and emits `reconcile_requested` when accepted.

After a chat start returns progress, a resumed native chat or resumable graph inspects the same job and step. Even a reply without a task ID leaves a checkpoint. Runner retains any original `chat_id` and `turn_id` until the host confirms them together with a `task_id`. The task then identifies the delegation across turns. A missing or changed identifier, or a structured report that names another task, leaves the job `uncertain`. Runner withholds acknowledgment and dependent output. Verify the assignment with the original host before resuming. A retry uses the same submission key.

Runner can retry a failed connection. After connecting, it checkpoints an outstanding chat assignment before sending the start request. For guarded workers it records that checkpoint after the required provider and tool checks, before sending the final confirmation. An explicit owner refusal restores the prior checkpoint. Explicit graph retries reconcile the recorded attempt through the owner's retry receipt protocol.

After a crash, or if the start reply is lost, malformed or oversized, Runner inspects the original job and step. A crash between the checkpoint and the write can leave a job uncertain even when the owner received nothing. Check the owner's records before deciding how to resolve that job. Resuming it repeats the inspection.

After a guarded chat or graph stage reserves a provider start, a failed task or an error from the owner cannot settle that reservation. Runner keeps the job uncertain until Sentinel confirms that the original execution started or that the owner never submitted it. A retained assignment needs that confirmation on each recovery. If a graph attempt was rejected before reservation, Runner can instead verify the exact retry ID and ordinal and evaluate a new attempt under its retry policy.

A guarded Codex or OpenCode start can lose its refusal before the worker has a session. Resume the original job. For an uncertain native step without a chat or turn, Runner asks the owner to check the original start. Suite can return a failed task with an `unsubmitted_start` receipt only after matching Conversation Manager's refusal to its retained launch. Runner checks the job, step and task before releasing the same payer reservation. It keeps the step uncertain if the receipt conflicts or Sentinel cannot confirm the release. Inspection never starts a new worker.

Suite can exit after a worker accepts the first prompt and before the delegation or step records the turn. Keep the execution association database and the original Conversation Manager store. Suite checks the delegated attempt, worker launch and first send, including any required worker admission, quota or tool review. For native Codex and OpenCode workers without a provider start window, the original send must pin the native session. Inspection can restore a missing turn even when the step already has a task ID.

For OpenCode, preserve the original workspace and any OpenRouter capture files. Suite checks the resolved workspace, adapter, saved session and capture settings against the launch. If the send reply is missing, Suite looks up the exact prompt and child operation in the local Manager journal. It never sends a replacement prompt during inspection. An older unpinned send or a different capture cannot establish acceptance.

If Carrier accepted a report before Suite recorded the turn, Suite checks the message receipt and the digest recorded at acceptance. It preserves the outcome and acknowledgment state. Missing or conflicting evidence leaves the step uncertain. Resume the same job to keep its original budget and avoid another prompt.

If inspection returns `not_found`, an invalid state or a malformed structured report, restore the original assignment and correct the host's reply before resuming. Runner retains the task identity and inspects it again. This also lets an in-flight job recover when an older Runner saved an invalid observation alongside a valid task ID.

For a structured task result, the [host acknowledgment](../integrations/effect-hosts.md#adapter-operations) must match the exact report saved by Runner. If the host confirms a different attempt or content, restore or reconcile the original owner's records before resuming. A native workflow resumed with only an older boolean acknowledgment rechecks its saved report before admitting dependent work.

If Suite reports `report_binding_required`, a reply looked unstructured even though Suite retained a structured task result. Keep the original job and worker records. Resume after restoring the host response. Runner checks the same task ID and terminal outcome, then asks the host to confirm the full report digest. A failed task stays pending reconciliation until the report is confirmed, including when normal polling has already stopped.

When Suite accepts a native chat report but detects a permanent gap in required token usage, it returns `workflow_token_meter_gap` with the digest of the report it acknowledged. Runner compares the digest with its checkpoint before ending the job with that error. A missing or conflicting confirmation for a bound report keeps the job uncertain. Neither outcome releases dependent steps or publishes the report.

Graph chat operations retain a terminal report in the job checkpoint before acknowledging it at the effect host. A recovering operation with a saved report retries the acknowledgment on the original job and step IDs. Success becomes available to dependents after acknowledgment and output publication. An unconfirmed acknowledgment outside cancellation keeps the outcome uncertain. Once the outputs are published, the checkpoint retains the published result and drops the temporary report.

For cancellation, Runner uses the task ID saved when the owner accepted work. It attempts every outstanding sibling and records each confirmed stop. If any stop is unconfirmed, the job stays uncertain. Check the original assignment before resuming. After a restart Runner retries only the outstanding stops, without another chat start.

A resumable graph saves the original execution failure before cancelling remaining effects. Failure delivery and compensation wait for the owner to confirm cleanup. If recovery creates another Runner attempt, the owner must acknowledge the original structured failure report again before Runner can issue compensation evidence for that attempt. A changed report leaves the failure uncertain. The original failure remains available after recovery.

Opted-in graph bindings save new attempt ordinals only after confirmed rejection before admission. A lost reply keeps the original attempt and effect identities. Explicit resume reconciles those identities. [Binding retry policy](plans.md#binding-retry-policy-v1)

For a Suite inbox delivery, upgrade Carrier and its SDK, the orchestration MCP and Suite Server before upgrading Runner. A changed positive message ID or a receipt for a different request leaves the workflow uncertain. Restore the original publication records and resume the same job. A pre-upgrade receipt may need a Carrier delivery status read with a content digest under the original sender. Keep the same mailbox, key and report.

Runner database version 26 records the private publication request before writing it to the effect host. This includes failure notices. Keep the Runner home private and back it up before upgrading. Older binaries cannot open this version. For sends interrupted before the upgrade, check the owner records separately because Runner cannot reconstruct a missing request.

A required token meter can block a graph report before Suite creates the Carrier send. Suite returns `workflow_token_meter_gap` and binds `unsubmitted_publication` to the exact request frame, including its newline, followed by the UTF-8 error code. Runner checks the SHA-256 digest and removes only the matching pending success report. It can then deliver a failure notice without the withheld output. An older host, an unmatched refusal or a conflicting receipt leaves the publication uncertain. Keep the original job and recover its delivery before retrying.

If cancellation interrupts publication, Runner inspects the saved send without sending again. A confirmed message records `publication_confirmed`. A verified permanent refusal records `publication_refusal_confirmed`. Either can resolve the pending delivery while preserving cancellation. If the owner cannot establish either outcome, the job stays uncertain and holds its budget. Restore the owner records and read permissions, then resume the same job to repeat the inspection.

For `policy_approval_required` events with `event = carrier_receipt_review`, have the reviewer check the named mailbox operation. Resume the same job after approval. A missing message can require a second review for the permanent refusal. Denying a lookup leaves the outcome uncertain. The original send approval grants no read access.

A composed parent parked at a human wait keeps its body result and releases its worker slot. Restart preserves the exact prompt, assigned responder, and deadline. Runner admits the child after approval. Rejection and expiry fail the parent before admission. Cancellation and replies serialize against the same wait, and a recorded response remains inspectable after the parent settles.

An operator can hold a composition once its parent has parked. A hold survives restart and pauses new child admission and publication of the composition's results. Previously admitted children can settle, and an authorized cancellation can still perform cleanup. Runner binds each new child admission to the hold generation and rechecks that generation in the write transaction. Releasing the parent requires a new child admission decision for pending children and preserves their original submission keys.

When a protected parent awaits budget recovery, its queued descendants retain their job identities and wait before claiming work or starting a new budget request. Runner can reconcile an existing budget request during that pause. A nested human wait keeps its original identity and deadline. Its answer waits for recovery of the protected ancestor. A parent can also remain parked while a child awaits its own budget recovery review.

A composition's retained wall deadline applies to its nested workflows. Runner checks it before child admission and again in the transaction that commits the child. An admitted child with no execution attempt is blocked once its own deadline or an ancestor's deadline elapses. Runner withdraws a pending budget queue ticket and reconciles a reservation that Sentinel already accepted. Previously started attempts can recover their checkpoints and settle accepted effects.

Runner rechecks retained ancestor budgets after child authorization, before funding a new child, and before assigning its first attempt. New child chat dispatches recheck the ancestor budgets and their own budget before starting an effect. When Sentinel is temporarily unavailable, Runner leaves the unclaimed child queued and can select unrelated work. A confirmed refusal blocks further dispatch with the original budget decision and reason. Previously accepted budget requests and claimed effects keep their existing reconciliation path.

Before starting a new portable IR effect, Runner checks the live run and ancestor budgets after obtaining any required effect approval. When the budget decision is temporarily unavailable, the binding waits. Read and stop operations can proceed under their own policy. Managed graph chat and publication retain their existing dispatch and reconciliation paths. For embedded SDK agents, Runner checks the budget again after workspace placement approval and before launching the worker.

Version 1 chat workflows check their live budget and deadline before recording a new chat handoff. A native step with a saved start or a graph stage with a retained claim can still reconcile. For an older graph without a claim, the owner can confirm an existing preparation by the original job and stage.

Runner stops waiting for approval to start a binding, chat, or worker when the retained wall deadline elapses. With a current Sentinel service, the exact dispatch review expires at the earlier of its usual review expiry and the retained run or ancestor deadline. The run reports `run_deadline_exceeded` and can settle its budget while the approval remains unanswered. Previously handed-off work can still reconcile. For an older graph with an earlier attempt and no local handoff record, Runner checks for the exact owner receipt before treating the stage as unstarted. An older Sentinel service retains its usual review expiry while Runner enforces the local deadline.

When a job settles, Runner closes its pending and unredeemed approved dispatch reviews in Sentinel. Runner retries the closure after a service outage or restart. Sentinel rejects late evaluation retries and retains the history of redeemed reviews. An uncertain job keeps its reviews available for reconciliation.

When a hold changes the dispatch generation or an amendment advances the plan revision, Runner reports the new values to Sentinel. Sentinel supersedes unused reviews bound to earlier values and rejects evaluation retries for those dispatches. Runner retries this update after an outage or restart. Accepted handoffs keep their recovery path, and a release or amended operation uses its current dispatch authorization.

Runner also reports the workflow digest of the installed plan. Sentinel supersedes placement reviews for competing candidates at that revision and continues accepting placement checks for the installed plan. Runner checks the amendment's expected revision before requesting placement so a stale amendment cannot open another review.

When the evidence for a pending native workflow control changes, Runner retires its original review and records that retirement before asking Sentinel to close it. Runner retries the closure after an outage or restart. Sentinel closes unused approvals for the exact control intent and rejects late evaluation retries. A completed control keeps its existing owner receipt.

Composition child admission reviews use the parent's retained deadline and hold generation. Runner truncates fractional milliseconds so its cutoff stays at or before Sentinel's timestamp. Runner supersedes earlier reviews after a hold and closes unused reviews after the parent settles. A continuation from a completed parent has its own review lifetime. Runner closes that review when the continuation registration is cancelled, blocked, or materialized.

## Cancellation and shutdown

`cancel` durably sets intent before signaling the selected live token. An unstarted queued job becomes cancelled immediately. A resumable queued job with a previous attempt stays queued so cleanup can execute; cancelling an uncertain resumable job likewise queues it. `cancel_key` additionally records a permanent tombstone that prevents late acceptance under that key.

Cancellation does not roll back effects. A successful execution can win the race and remain completed. Runner chooses the [host cancellation operation](../integrations/effect-hosts.md#adapter-operations) from the task, chat or job and step identifiers in the checkpoint. The owner must confirm cancellation with a boolean `true` and return the original job ID, step ID and any requested task or chat identifiers. An unconfirmed stop keeps the job uncertain and its budget reserved. When upgrading, update the effect host first so it returns both IDs. Resume the original job to reconcile the stop. Service shutdown suspends resumable work and retains its native chat identities for reconciliation. A suspended job that requires budget recovery review goes directly to `uncertain`. Nonresumable shutdown requests cancellation and cleanup. The service waits ten seconds, then records `shutdown_timeout` if possible.

Errors after an observed workflow completion, cleanup errors, `binding_panic`, `runner_panic`, `runner_task` and `effect_uncertain` take precedence over ordinary failure/cancellation and yield uncertainty. A journal failure also takes precedence.

## Inspection path

Retain key, job ID, attempt ID, event cursor and host chat/session IDs. Use `lookup`, `inspect`, `plan`, `events` and `result` before mutation. Correct host/storage availability and reconcile eligible native work using existing identities. For nonresumable work, inspect effects in their owning systems before submitting reviewed follow-up under a new key. There is no generic compensation or exactly-once guarantee for arbitrary bindings.

[Recovery and cancellation implementation](../../src/store.rs), [outcome classification](../../src/service.rs), [resumability allowlist](../../src/graph.rs), [native engine](../../src/native.rs), [crash test](../../tests/process.rs), [cleanup and cancellation tests](../../tests/jobs.rs), [lost-reply tests](../../tests/workflow_transport.rs).
