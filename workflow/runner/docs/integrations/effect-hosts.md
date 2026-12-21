# Effect hosts and captured execution policy

Runner owns scheduling while a configured compatible host owns chat effects and Carrier-facing delivery. `serve --effect-host SOCKET` selects that host; `--suite-socket` remains an alias. Portable submissions cannot select arbitrary adapter code or override the host socket.

```mermaid
sequenceDiagram
  accTitle: Native chat effect acceptance and result retention
  accDescr: Runner persists a starting identity, asks the host to start it, polls its retained progress, saves the result and acknowledges it before allowing dependent work.
  participant R as Runner
  participant D as SQLite
  participant H as Effect host
  R->>D: Persist starting job and step identity
  R->>H: start or graph_start using same identity
  H-->>R: Accepted progress and chat ID
  R->>H: inspect job_id and step_id
  H-->>R: Completed result
  R->>D: Retain result/checkpoint
  R->>H: ack_result
  R->>D: Retain acknowledgment/publication
```

## Adapter operations

| Native plan | Graph binding | Responsibility |
| --- | --- | --- |
| `validate` | `graph_validate` | Host-side context/readiness admission; graph request includes whether chats exist |
| `start` | `graph_start`, controlled `graph_start_v2` | Accept chat work under stable job/step identity |
| | `graph_stage_worker_dispatch` | Resolve the worker for a placed graph stage and identify whether Suite has already recorded the handoff |
| `chat_stage_worker_dispatch` | `graph_stage_worker_dispatch_v3` | Select a worker with resource and payer evidence for account review |
| `chat_start_guarded` | `graph_start_guarded` | Recheck the selection and acknowledge provider capacity before launch |
| | `graph_retry_support`, `graph_start_retry` | Negotiate durable pre-admission refusal receipts and start or reconcile one exact retry attempt |
| `inspect` | `inspect` | Observe the existing external task |
| `ack_result` or `metered_ack_result` | `ack_result` | Confirm the retained terminal report and its Carrier acknowledgment |
| `cancel_task`, `cancel_chat`, `cancel` | `cancel_task`, `cancel_chat`, `cancel` | Interrupt the original assignment or fence an unconfirmed handoff |
| `publish` or `metered_publish` | `graph_publish` | Deliver the final report using the retained job identity |
| `inspect_publish` or `inspect_metered_publish` | `inspect_graph_publish` | Check the original delivery after cancellation without submitting a send |

RPC sends `{op,args}` as one newline JSON frame. Response is `{ok:true,data:...}` or a structured error. Exchange timeout is 25 seconds; response framing is bounded to 4 MiB. Empty/truncated responses and connection/write/read failures use `suite_unavailable`; malformed complete envelopes use `suite_protocol`; oversized replies use `suite_response_limit`. Frame diagnostics include byte counts and operation name without response bodies/prompts. The retry classes are exactly `suite_unavailable`, `carrier_unavailable`, `io`; retries reuse identities. Permanent errors must remain visible.

For publication, retain the exact report and destination under one stable delivery key. Return the saved receipt on a matching replay. A positive integer or nonblank string `message_id` confirms delivery. Hosts that record a result without a message ID can return `{"recorded":true}` or `{"acknowledged":true}`. Every supplied confirmation flag must be true and any supplied message ID must be valid. A validation response alone does not confirm delivery. If the receipt is missing, malformed or contradictory, Runner keeps the outcome uncertain. Recover the owner's receipt before resuming the same job.

For `publish`, `metered_publish` and `graph_publish`, Suite returns a top-level `publication_binding` alongside `ok` and `data`. Runner requires it for a graph with `context.suiteRoute` or a receipt containing `address` or `workflow_id`. It checks any supplied binding and exposes only `data` to the job. Record-only adapters that return a bare acknowledgment can continue using the previous envelope.

After an interrupted send, cancellation can trigger the corresponding `inspect_` operation with the original arguments. Return only a confirmed receipt for that exact request. All inspection successes require `publication_binding`, including record-only hosts. Never send a message, provision a mailbox or act on a pending approval during inspection.

If the sender holds a permanent refusal, the inspection can instead return exactly `{"refused":true,"publication_id":"<job ID>:delivery","decision_id":"<decision ID>","publication_digest":"sha256:<64 lowercase hex digits>"}` in `data`. The host must verify the original sender, destination, key, content and decision before binding this reply. A missing message alone cannot establish refusal. Return `effect_uncertain` if evidence is missing or inconsistent.

For a protected receipt lookup awaiting review, return `effect_uncertain` with `details.reason` set to `carrier_receipt_review`, the `approval_id`, `decision_id` and `operation`. Runner accepts only `carrier.message.delivery_status` and `carrier.message.read_sent_refusal` here. The `policy_approval_required` event identifies this read separately from the send. Retain the approval with the exact owner request for the next inspection.

Compute the binding as `sha256:` followed by the lowercase SHA-256 hex digest of the exact incoming UTF-8 request frame including its final newline followed immediately by the canonical JSON bytes of `data`. Suite receipts use string fields, booleans and a positive integer message ID. The effect host must confirm the result against its saved publication before calculating this digest. This check detects an unrelated or damaged reply on the trusted local transport. Keep the transport and host storage private.

Chat start and inspection replies must identify a state of `running`, `waiting`, `offline`, `uncertain`, `completed`, `failed` or `cancelled`. Once the host supplies a task ID, every inspection must confirm it. Runner reserves `pending` and `starting` for its own scheduler. An unknown state or an inspection error such as `not_found` cannot authorize another start or establish a terminal outcome.

For a failed turn without a report, include `task_id`, `chat_id` and `turn_id` with the optional `turn_failure` object. The host must verify the original assignment and failed turn. Runner copies the code to `error.details.turn_failure.code` on `task_failed` for both graph and native chat steps. Valid codes are `quota_evidence_changed`, `quota_exhausted`, `provider_rate_limited` and `provider_quota_exhausted`. Only the two provider errors may include `retry_after_ms`, an integer from 0 through 9007199254740991. These fields do not authorize another attempt or establish a Carrier report. The original acknowledgment and recovery rules still apply.

For a structured `orchestration-mcp/task-result-1` result, Runner sends `job_id`, `step_id` and `report_binding` in the acknowledgment request. The binding is `sha256:` followed by the lowercase SHA-256 hex digest of the canonical UTF-8 JSON array `[1, job_id, step_id, report]`. The report must name the task and attempt, contain nonblank text and match the `completed` or `failed` outcome. The binding covers any artifact references. The request carries no report text.

The host independently computes that digest from the original task's retained report. It must check the task assignment, accepted attempt, outcome, Carrier receipt and applicable metering requirements before returning `{"acknowledged":true,"report_binding":"sha256:…"}`. A missing or different digest leaves the job uncertain. Runner ignores acknowledgment flags in start and status replies. A host that returns unstructured legacy results still receives the original two-field request.

Reserve the schema prefix `orchestration-mcp/task-result-` for task reports. An object containing `task_id`, `attempt_id` and either `outcome` or `report` also needs the supported task report schema. Runner withholds acknowledgment if the schema is absent, changed or unsupported.

If an unbound acknowledgment request refers to a structured report, return `effect_uncertain` with `details.reason` set to `report_binding_required` before observing usage. When the task ID is known, Runner saves it with the expected outcome and inspects that assignment on resume. A bound request always retains its original report, even if the host returns this reason.

All three cancellation operations require the original `job_id` and `step_id` in the response. Upgrade the effect host before Runner. If either field is missing or different, Runner keeps the job uncertain and retains any budget reservation. Resume the same job after correcting the owner.

Runner sends `cancel_task` with `job_id`, `step_id` and the retained `task_id` for an outstanding assignment. Verify all three before recording cancellation or interrupting work. Return `{"cancelled":true,"job_id":"…","step_id":"…","task_id":"…"}` only after observing that task in a terminal state. If it finished during cancellation, this receipt confirms that no work remains. It does not confirm delivery of a report.

For a legacy assignment without a task ID, Runner sends `cancel_chat` with the original job and step plus every known `chat_id` and `turn_id`. Check those fields against the assignment before interruption and again before returning `cancelled: true` with the same identifiers. An unsupported request leaves the job uncertain.

Runner uses `cancel` only when the job and step are the sole identifiers. Return `{"cancelled":true,"job_id":"…","step_id":"…"}` after confirming that the assignment has stopped or that the host has prevented a late start. A generic success response, `acknowledged: true` or a string containing `"true"` leaves cleanup unconfirmed.

Upgrade the effect host before Runner. A pending structured report or cancellation from an older host can be reconciled by resuming the same job after upgrading the host. Keep the original task, Carrier records and Runner journal available.

Before a new bounded graph retry sequence, the owner advertises `{"receipt_version":1}` through `graph_retry_support`. Runner invokes `graph_start_retry` with the normal version 2 arguments and `retry_attempt` containing `id` and `ordinal`. The owner returns ordinary task progress for an accepted start. A refusal before admission returns `retry_rejection` containing the same attempt identity after the owner records it. Replaying a refusal returns that receipt. A later ordinal requires the preceding refusal for the same request. After an ambiguous reply, Runner reconciles the retained ordinal before it schedules a fresh attempt.

`graph_stage_worker_dispatch` takes the graph start arguments and returns the existing worker `placement` plus a `new_dispatch` boolean. A retained preparation, admitted task, or refusal receipt sets `new_dispatch` to false. A fresh selection sets it to true so Runner can recheck the budget after placement authorization. Both placement operations preserve the exact job, stage, and retry identity.

For account review, pass the original start arguments as `request` alongside `max_age_seconds`. Return `placement` and `new_dispatch`. A selected worker includes its resource snapshot evidence and `start_route`. For a native OpenRouter route, the optional `start_route.openrouter_quota` comes from the same reading as `quota_fingerprint`. For a billing listener, optional `start_route.capture_quota` comes from the key reading bound to `launch_digest`. Both quota objects use the following fields, with account credits available only on a capture route.

| Field | Contract |
| --- | --- |
| `cap_state` | Required. One of `available`, `unknown`, `exhausted`, `disabled` or `unlimited`. |
| `remaining_microusd` | Required only for `available`. Omit in every other state. Round the tightest finite USD cap down to millionths. |
| `free_daily_remaining` | Include only when the selected model has a verified daily free request count. |
| `account_remaining_microusd` | Optional for `capture_quota` only. Use the same billing key to read purchased credits less usage. Exclude grants, clamp at zero and round down to millionths of a US dollar. Bind this amount to the launch digest. |

Counts must be integers from 0 through 9007199254740991. Omit both quota objects for Codex. A `capture-openrouter:` route may supply only `capture_quota`. A native OpenRouter route may supply only `openrouter_quota`. Omit the field when that route has no reading. A denied placement consumes no provider start.

For a guarded start, Runner sends `operation`, `request` including `provider_worker`, and the boolean `review_tools`. Recheck a fresh selection before reserving capacity. If the selected worker or proof changed, return `provider_worker_changed` so Runner can repeat placement. For a retained dispatch, reconcile the exact saved assignment.

Exchange these newline-delimited frames on the same connection before the final result. Wait for each acknowledgment.

| Host frame | Runner acknowledgment |
| --- | --- |
| `{"provider_start":"reserve"}` before a new launch | `{"accepted":"reserve"}` |
| `{"provider_start":"started","execution":"…"}` after owner confirmation | `{"accepted":"start"}` |
| `{"provider_start":"unsubmitted"}` after verified refusal before submission | `{"accepted":"unsubmitted"}` |

Send one outcome. Leave an uncertain reservation in place until the owner can prove what happened. If tool review is enabled, send `{"review_tools":inventory}` after the start acknowledgment and wait for `{"allow_tools":"…"}` matching the inventory digest before the first prompt.

The default socket resolves `SUITE_WORKFLOW_SOCKET`, otherwise `AGENTS_STATE_DIR/native-workflows.sock`, otherwise the XDG/HOME state `aixand/chats/native-workflows.sock` path. Explicit service configuration is preferable when hosts coexist.

## Policy ownership

| Contract | Runner checks and carries | Host owns |
| --- | --- | --- |
| Permission mode | `read-only`, `workspace-write`, `workspace-auto`, `full-access`; explicit stage coverage where required | Enforcement of sandbox/access |
| SDK approval | Compatible provider/backend pair and `ask` or `deny`; rejects claiming Codex presets for SDK execution | Actual approvals and tool execution |
| Profile selection | Controller, specific profile or validated auto pool | Provider quotas and account choice at stage launch |
| Resource capture | `stage` or `workflow`; strict workflow capture requires immutable resources for every chat | Resource resolution before submission and stage materialization |
| Agent context | Valid declared maps, forwarded context and Runner identity | Agent creation and authoritative session state |

Strict workflow resources use `agent-manager/resource-request-1` or `-2`, `inherit_profile:false`, instructions off or replace, explicit absolute stores, managed SHA-256 revisions or versioned release references, and explicit skills/MCP add arrays. Runner validates this shape; it does not import resource managers or resolve selections. Profile auto-selection timing is independent of resource identity capture.

Only `metadata.agent_context` is forwarded to execution, not arbitrary job metadata. Each labels/metadata map has at most 64 entries, 64-byte keys, values up to 256/4096 bytes respectively, no controls or reserved `agent_manager.*` keys. Context participates in submission identity. SDK setup adds orchestrator/job/run context and invocation step identity; native task IDs supply step identity at the host boundary.

[Effects and RPC](../../src/graph.rs), [native plan and provider validation](../../src/native.rs), [resource/profile validation](../../src/profiles.rs), [permission enum](../../src/permissions.rs), [agent-context envelope](../../src/model.rs), [transport failure tests](../../tests/workflow_transport.rs), [Server integration](https://github.com/Aixand/aixand-suite/blob/main/apps/server/docs/integrations/native-workflows.md), [independent Orchestration MCP](https://github.com/Aixand/aixand-suite/blob/main/mcps/orchestration/README.md).

## Agent context example

```json
{"metadata":{"agent_context":{"labels":{"app":"pathspec","workflow.run_id":"run-42"},"metadata":{"inputs.path":"/work/inputs.json"}}}}
```

This fragment belongs in a submission. Only the declared string maps are forwarded; the policy and bounds above apply.
