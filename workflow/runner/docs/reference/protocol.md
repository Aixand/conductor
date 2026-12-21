# Local protocol reference

Protocol 1 exposes job facts and explicit mutations over one local stream exchange per request. It is shared by the binary, Rust client and separately owned Python client. The exact authoritative request enum is [model.rs](../../src/model.rs); CLI argument mapping is [main.rs](../../src/main.rs).

```mermaid
sequenceDiagram
  accTitle: One request per local connection
  accDescr: A client opens the platform transport, sends one newline JSON request and reads one newline response. Further queries use another connection; event follow is repeated paginated requests.
  participant C as Client
  participant S as Service
  C->>S: Connect and platform admission
  C->>S: JSON request plus newline
  S-->>C: JSON response plus newline
  Note over C,S: Next operation opens another connection
```

## Operations

| `op` | Request fields besides op | Successful data |
| --- | --- | --- |
| `health` | None | Service/version/protocol, engine digest, workers, capabilities |
| `submit` | `submission` with key/workflow and optional inputs/metadata | `{job,replayed}` |
| `submit_with_budget` | `submission`, `budget` | `{job,replayed}`. For Conductor-owned runs, an optional `budget.dispatch_budget_grant` carries the Sentinel origin and scoped bearer alongside the exact metering binding. Runner retains it as private accounting data. |
| `list` | Optional `after`, `limit` | `{jobs}` summaries in sequence order |
| `inspect` | `id` | Job state and original submission |
| `inspect_workflow_budget_job` | `id`, optional exact `effect` | Budget decision, Runner home, submission key, and execution state, or `null`. Child jobs include `budget_operation: "runner.child.run"`. For an effect with a retry policy and required token metering, `effect.retry_attempt` must contain the `id` and `ordinal` of the current claimed handoff. |
| `legacy_workflow_budget_jobs` | Optional `after`, `limit`, `include_children` | Active root job and decision IDs from budgets admitted without a Runner home identity. Set `include_children` to `true` to include child entries with `budget_operation: "runner.child.run"`. |
| `lookup` | `key` | Job or null |
| `result` | `id` | `{id,state,result,error}` |
| `events` | `id`, optional `after`, `limit` | `{events,state,next_after,has_more}` |
| `human_waits` | `id` of workflow, optional `after`, `limit` | `{waits,next_after,has_more}` for the workflow and its composed descendants |
| `human_wait_answer_target` | `id`, `submission_key`, `wait_id`, and the exact proposed `answer` | The workflow ID, wait owner ID, wait ID, deadline, and whether this exact answer already committed. The response omits the prompt and answer. Health advertises `workflow_human_wait_answer_target` v1. |
| `answer_human_wait` | `id` of workflow, `wait_id`, `answer` with `key,responder,decision` and optional `comment` | Durable approval receipt. With workflow read policy enabled, the receipt contains wait status and timing, null `request` and `answer`, and `wait_payload_withheld: true`. |
| `cancel` | `id` | Job after recording cancellation intent |
| `cancel_key` | `key` | Existing job or null plus durable tombstone |
| `seal_unsubmitted` | `key` | `{sealed}`. Atomically blocks future admission if the key has no accepted job. Existing jobs keep their current lifecycle. |
| `resume` | `id` | Requeued uncertain resumable Job |
| `plan` | `id` | Effective PlanSnapshot |
| `amend` | `id,key,expected_revision,workflow`, optional `authoring` | `{revision,replayed,plan}` |
| `hold`, `release` | `id` | PlanSnapshot. These controls also apply to a sealed version 2 plan whose final successful delivery is awaiting dispatch or confirmed owner review. |
| `continue` | `id,key,target`, optional `input_map` | Continuation record |
| `replay_continuation` | Same fields as `continue` | Exact previously accepted continuation or `null`. Creates no registration. A changed target or map returns `conflict`. |
| `workflow_continuation_fingerprint` | Same fields as `continue` | Runner home, generated child submission key, and digest of the normalized saved continuation registration. Requires the saved registry, Runner child budgets, and reserved metadata set by the trusted workflow host. Creates no registration. |
| `continuations` | `id` of parent | `{continuations}` |
| `cancel_continuation` | `id` of registration | Continuation, or `child_submitted` |
| `inspect_bound_continuation` | `id`, `parent_id`, `submission_key`, `registration_key` | Requires capability `workflow_continuation_read` version 1. Reads a single registration in a transaction after checking the parent and both keys. With protected reads, `runner.workflow.continuation` governs the exact snapshot including errors. |
| `cancel_bound_continuation` | `id`, `parent_id`, `submission_key`, `registration_key` | Requires capability `workflow_bound_continuation` version 1. Verifies the parent job and both keys before review and in the cancellation transaction. A mismatch returns `not_found`. The accepted receipt can be recovered after restart by retrying the exact request. |
| `runs` | Optional `offset`, `limit` | `{runs,has_more,next_offset}`; selected Suite-origin jobs in newest-first order |
| `enable_edits` | `id,key`, optional `authoring,groups,identities` | Adopted PlanSnapshot or pending/conflict error |
| `workflow_control` | `key`, `request` containing one native workflow control | The native command's result. Retains the exact request when owner policy is enabled. |
| `workflow_recovery_control` | `control` with the exact revision and a release or resume action, `decision_id` from Conductor's Sentinel authorization, and `native` | For a Conductor-owned job whose `job_control_target` reports `delegated_recovery`, Runner verifies the decision and live budget with its retained version 4 grant. Returns the native plan or job when `native` is true, or the keyed intervention receipt otherwise. An exact retry recovers the committed result. |
| `failed_chat_effect` | `id`, `submission_key`, `attempt_id`, `invocation_id`, and optional `effect_operation` | Exact terminal failed-chat owner task ID and its acknowledged report digest, or `null` when that evidence is unavailable |
| `failed_delivery_effect` | `id`, `submission_key`, `attempt_id`, `invocation_id` | Exact Carrier publication ID, digest, and policy decision, or `null` when that evidence is unavailable |
| `job_incident_control` | `control` with the exact attempt and a hold or cancel action. `incident` carries `id` and `decision_id`, plus `last_sequence` for a heartbeat incident or `kind` of `run_deadline_exceeded` or `run_usage_exceeded`. | The durable job control receipt after verifying the current Sentinel run incident. Conductor-owned jobs with `run_incident_guard` use their version 3 dispatch grant for this check. `usage_incident_guard` advertises support for usage incidents, including with a retained version 2 grant. |

Success envelope is `{"ok":true,"data":...}`. Error envelope is `{"ok":false,"error":{"code":"...","message":"..."}}`, with optional details. Requests deny unknown fields. Timestamp fields are Unix milliseconds. `events --follow` is CLI polling every 250 ms after draining pages; it exits once page state is settled.

`runs` filters jobs whose metadata origin is `suite.chat` or `aixand.workflow-builder`, or whose declared agent-context app is `aixand-suite`. Its offset is bounded to 1,000,000. Rows include the title, project, origin chat, parent, workflow, and namespace. With workflow read policy enabled, each row includes `plan_payload_withheld: true` and returns null for `plan`, `error`, and `delivery`. The separate `plan` and `result` operations authorize full details. Without read policy, the page includes the effective plan, error message, and detected delivery receipt. See the [projection implementation](../../src/plans.rs).

In a home with workflow read policy enabled, job views that withhold the stored result include `result_payload_withheld: true`. Clients should request `result` to authorize the payload and associated run error.

With workflow read policy enabled, `cancel`, `cancel_key`, and `resume` also return `submission: null` and `submission_binding: {key,digest}` for an existing job. The digest is the lowercase SHA-256 hex digest of the workflow, inputs, and metadata using Conductor's operation journal JSON ordering. The key is verified separately. This binding lets Conductor reconcile the job identity while `inspect` and `lookup` separately govern access to the original submission. The same response shape applies to a retained native control receipt.

## Bounds and cursors

| Boundary | Value |
| --- | --- |
| Request frame | 4 MiB, including framing as checked by the stream/client |
| Response body | 16 MiB; oversized serialized responses become `response_limit` |
| Job result / checkpoint | 8 MiB each |
| Row page | Default 100, range 1–500; negative `after` rejected |
| Event cursor | Global event sequence filtered to one job; use returned `next_after` |
| Job list cursor | Submission sequence, independent of event sequence |
| Human wait cursor | Wait sequence within the requested workflow tree |
| Rust client | Whole request timeout 30 seconds; timeout may follow commit |
| Service stream | Five-second request read and response write deadlines |

## Error families

| Code/family | Interpretation |
| --- | --- |
| `request`, `request_limit`, `protocol`, `validation` | Framing, envelope or workflow admission failed |
| `conflict` | Reused submission/amendment/continuation key with different content |
| `cancelled` | Key tombstone or execution cancellation, depending on operation |
| `not_found`, `state`, `legacy_plan` | Unknown job or operation invalid for retained lifecycle |
| `engine_changed` | Effective execution environment no longer matches pin |
| `policy_denied`, `policy_scope` | Sentinel denied a guarded operation, or the operation is outside the Runner's policy scope |
| `policy_approval_required`, `policy_unavailable` | A guarded operation needs approval or a confirmed policy decision |
| `stale_control` | The owner state changed before an approved workflow control could commit |
| `stale_incident` | The job or current Sentinel run evidence has changed since the incident was reviewed |
| `budget_recovery_authorization_required` | A delegated release or resume requires a valid Sentinel decision for the exact control |
| `revision_conflict`, `step_locked`, `identity_retired`, `run_finalizing` | Plan mutation rejected by concurrent/admitted work |
| `responder`, `wait_closed` | The caller is outside the wait's assigned identity or the request has expired or closed |
| `effect_uncertain`, `journal_failed`, `shutdown_timeout` | Execution evidence or cleanup is incomplete; inspect before retry |
| `service_owned`, `storage`, `storage_version`, `socket` | Home ownership/storage/endpoint failure |

Host transport codes are described separately in [effect hosts](../integrations/effect-hosts.md). The list is a reading aid, not a closed enumeration: binding failures preserve their own codes and structured failure details. [Error conversions](../../src/error.rs), [socket tests](../../tests/jobs.rs), [CLI process tests](../../tests/process.rs).

With [Runner effect policy](../../README.md#sentinel-policy-for-runner-effects) enabled, the `policy_effect_authorized` job event carries `operation`, `invocation_id`, and `decision_id`. A `policy_approval_required` event for an effect also carries `invocation_id`.

When Suite reports a pending Carrier acknowledgment review for a graph or native chat stage, Runner emits `policy_approval_required` with `operation: "carrier.message.ack"`, the invocation, the approval and decision IDs, and `carrier_message_id` as a decimal string. The same review survives Runner restart. An acknowledgment denial leaves the job `uncertain` with `details.reason: "carrier_acknowledgment_denied"` and the exact receipt references. The existing workflow resume control reconciles that report after acknowledgment becomes authorized. Dependent stages and output release require confirmed acknowledgment.

The `failed_chat_effect_receipts` capability exposes `failed_chat_effect` for a terminal `task_failed` chat. Version 1 covers `aixand.project.chat`, the default `effect_operation`. Version 2 also accepts `runner.chat.start` for a native SDK chat whose owner acknowledges the exact failed report and its digest. A receipt requires the matching submission, job, attempt, invocation, and a persisted, explicitly acknowledged failed owner task report observed in that attempt. Runner returns the report digest and task ID. When Runner workflow-read admission is enabled, `runner.workflow.failed_chat_effect` governs release of that exact reply.

Version 1 of `failed_delivery_effect_receipts` covers a blocked `carrier.human.deliver` graph publication. Version 2 also covers a refused graph failure notice on a failed or blocked job. Use `invocation_id: "failure-delivery"` for that notice. Runner preserves the original failure and matches the Suite owner’s retained Carrier refusal to the exact job, submission, attempt, and invocation. The result contains `publication_id`, `publication_digest`, and `decision_id` alongside the matching identities and operation. Pending approvals, uncertain sends, and failed cleanup keep the receipt unavailable. When workflow-read admission is enabled, `runner.workflow.failed_delivery_effect` governs receipt release.

Version 3 covers a native Suite chat workflow’s Carrier result or failure notice. Use `invocation_id: "delivery"` for either. The underlying job retains its original chat failure and acknowledged chat receipt when Carrier refuses the failure notice. The generic SDK effect adapter records its workflow result locally and returns no Carrier refusal receipt.

With [Runner workflow controls](../../README.md#sentinel-policy-for-workflow-controls) enabled, a command can return `policy_approval_required` with `details.approval_id`. Retry the same control after review. A committed control records `operation`, `operation_key`, and `policy_decision_id` in the `workflow_control_applied` job event.
