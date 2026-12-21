# Aixand Runner

Submit durable workflows, disconnect and return to their results. Runner is a local Rust service with retained jobs/events and 1–64 workers. Independent graph work may overlap; callers own effect conflicts. Use [IR directly](../ir/README.md) for process-owned execution or the [Python client](python/README.md) for submission.

## When to use Runner

Read [When to use Runner](docs/README.md).

## Installation

Use the [standalone Runner installer](https://installer.aixand.org/aixand-suite/runner)
for the published product, or use Runner as part of full Suite or Server.
Follow the [Suite platform requirements](https://github.com/Aixand/aixand-suite/blob/main/README.md#platform-requirements)
for the published payloads. Standalone product installation preserves shared-store
ownership; it does not start a service or install login startup automatically.

For source development, [prepare the Runner dependencies](../../docs/getting-started/installation.md#build-runner). [Product installation](docs/installation.md) covers qualified
artifact builds, shared/private prefixes, state homes, and maintenance. Use a
separate explicit home for each service; never point two services at one home.

## Shared workflow graphs

Read [Shared workflow graphs](docs/lifecycles/scheduling.md).

## Native chat workflows

Read [Native chat workflows](docs/integrations/effect-hosts.md).

## Editing and chaining runs

Read [Editing and chaining runs](docs/lifecycles/plans.md#cli-editing-and-continuation-recipes).

### Verify dependent workflow outputs

Every continuation binds its completed source job, attempt, result digest and mapping to the resolved target inputs in `context.producer_output`. Runner checks the parent again in the transaction that creates the child. Both the child's queued event and the parent's `continuation_submitted` event carry the evidence. [Sentinel can require review](https://github.com/Aixand/sentinel/blob/main/docs/integrations/workflows.md#verify-the-producer-before-releasing-workflow-outputs). A Suite report still requires the task owner's own handoff check and `output_release_digest`.

For a producer with a retained budget, Runner waits until the reporter confirms success. A missing confirmation delays the release across restarts. A failed or reconciled budget blocks the continuation. Unbudgeted local jobs rely on completed Runner state and a matching attempt. In a composition, each `subworkflow_published` event lists its exact producers in source order and records a digest of the prior publications, producer receipts and output. The next child admission incorporates that digest. The parent remains active during these calls.

Upgrade Sentinel before Runner. For an older Conductor admission, Runner sends a digest of the original metering contract so Sentinel can verify the submission without disclosing its key. A conflicting stored binding blocks the handoff.

When an older journal lacks a publication chain, Runner checks the completed calls before continuing the composition or mapping its final result into another workflow. It reconstructs each child submission, checks the recorded attempts, successful budgets, saved aliases and any Suite handoff, then appends one `subworkflow_publication_recovered` event per call in a single transaction. Recovery never resubmits a child. If settlement is pending, keep the reporter running. If records conflict, retain the journal and inspect the original child results and attempts before starting any replacement work.

## Workflow definition admission

Set `RUNNER_WORKFLOW_DEFINITIONS_HOME` to the absolute Conductor definition registry directory and `RUNNER_WORKFLOW_DEFINITIONS_SCOPE` to its authorized scope. Use the same values as the Conductor workflow host. Runner health advertises `workflow_definition_admission` when configured. An existing Runner home retains the registry identity and scope on restart.

For Suite saved workflow submissions, use `RUNNER_SAVED_WORKFLOWS_HOME`
and `RUNNER_SAVED_WORKFLOWS_SCOPE` with the initialized Suite library
directory and the exact saved reference scope. Runner advertises
`saved_workflow_definition_admission` with the registry identity and
scope. Runner serializes admission of tagged submissions with retirement
in the saved registry. It rechecks the saved revision before a
Runner-owned root budget starts execution.

Runner checks the exact pins in prepared compositions and workflows submitted by published reference. It serializes that check with registry retirement before inserting the job or continuation. A continuation checks again before creating a child job. When the registry is temporarily unavailable, an unmaterialized continuation waits. Retirement blocks it before child creation. Exact retries recover accepted jobs and registrations. A running composition retains its accepted snapshot, and its child jobs still go through the configured Sentinel admission policies.

When Runner owns the budget, queued roots and materialized continuations check their pinned revisions again at budget admission. If a revision was retired while capacity or approval was pending, Runner blocks the job with `definition_retired` and closes its Sentinel budget admission. If Sentinel had already accepted the exact start before the job was blocked, Runner recovers and settles it.

For a saved continuation, the Conductor workflow MCP accepts `target.savedReference` on `continue_workflow` when its definitions directory contains the saved library. Configure the same saved registry and scope on Runner and enable `RUNNER_SENTINEL_CHILD_BUDGETS=1`. The host records Runner's fingerprint of the exact registration with the saved revision. Runner checks the fingerprint at registration, materialization, and budget admission, and Sentinel charges the child to the same workload as a root saved launch. The fingerprint binds the parent job, static target, and input map. Runner resolves the mapped values from the successful parent's retained result and binds the child budget to that exact resolved submission. Where Runner read policy is enabled, grant `runner.workflow.continuation_fingerprint` to the workflow host.

## Sentinel workflow policy

Start a policy-managed service with `runner --home <private-home> serve --require-sentinel`.
Runner validates the admission settings before opening the job database or
recovering work. This check covers configuration. Each protected operation
still needs its own decision from Sentinel.

Set `RUNNER_SENTINEL_URL`, `RUNNER_SENTINEL_TOKEN`, `RUNNER_SENTINEL_PROJECT`, `RUNNER_SENTINEL_ACTOR`, `RUNNER_SENTINEL_SCOPE`, and `RUNNER_SENTINEL_ROUTE` in the Runner service environment. Use an HTTPS origin or a loopback HTTP origin and a matching Sentinel client credential. A configured Runner home retains the identity used for its admission checks across restarts. Keep its project, actor, scope, and route stable. Token rotation with those same identities is supported. A configured service advertises `workflow_child_policy` in Runner health.

To schedule a credential change, supply `RUNNER_SENTINEL_NEXT_TOKEN` alongside the current credential before starting Runner. [Rotate Sentinel credentials](../../docs/guides/sentinel.md#rotate-sentinel-credentials) without changing the project, actor, route, scope or Runner home. A queued job keeps its ticket. On the next deployment use the replacement as the current token and clear the next token.

### Fingerprint reviewed workflow inputs

Run `runner fingerprint workflow.json --inputs inputs.json --metadata metadata.json` locally before submitting work. Each omitted object defaults to `{}`. The command checks the submission envelope and hashes the workflow, inputs and metadata separately using canonical JSON. It does not start a service, submit a job or run workflow preflight.

[Configure the Sentinel input policy](https://github.com/Aixand/sentinel/blob/main/docs/integrations/workflows.md#restrict-workflow-inputs-by-destination) for each enabled root, child or amendment decision. Runner supplies `context.workflow_material` after mapping child inputs and adding inherited metadata. For amendments, it hashes the proposed workflow with the retained inputs and metadata. Include the enforcing actor, scope and owner route in the reviewed destination. An operation key identifies a submission independently of these three content digests.

### Limit composition size before admission

Runner derives `context.composition_bounds` from the validated, pinned plan. [Set project limits](https://github.com/Aixand/sentinel/blob/main/docs/integrations/workflows.md#limit-a-resolved-workflow-composition) on `job.run` to check native roots and on `runner.continuation.admit` to cover continuation targets. A subworkflow decision counts the subtree starting at that child. Runner reuses the counts for the corresponding child budget. An ordinary workflow has zero counts. A composition leaf has depth one and zero child runs. The aggregate uses declared maximum sizes even for a currently empty collection.

### Sentinel policy for child jobs

Publish `runner.subworkflow.admit` and `runner.continuation.admit` policies. Runner evaluates each resolved child before queueing it, including individual mapped items. Policy facts include the owner scope and route, root job, child depth, and counts of admitted and active descendants. The counts describe the tree before the candidate, so a rule can allow another child while `admitted_descendants` is below the limit. Prepared targets carry their definition ID and digest. Inline targets carry `target_format: "inline"` and the exact workflow digest. Subworkflow facts also include `call_id`, `item_index`, `item_count`, and `parallelism`. A single child uses an item index of `-1` and a count and parallelism of one. Runner seals the request to the resolved inputs and engine digest without sending workflow inputs or output contents to Sentinel.

A denied submission blocks the remaining mapped work after previously admitted siblings settle. A denied continuation becomes `blocked` before it has a child job. An unavailable policy service delays new child admissions. For an approval requirement, read the parent job's `policy_approval_required` event and have an authorized operator review its `approval_id` in Sentinel. Runner polls scoped status and redeems the exact approval under a stable retry key. The admitted child or continuation event records the governing decision ID.

When a native Chat or project graph continuation selects managed resources, also grant `runner.continuation.share` for the parent job. [Configure both decisions](https://github.com/Aixand/sentinel/blob/main/docs/integrations/workflows.md#review-resources-for-a-workflow-continuation). Each target stage must request a pinned, ordered subset from one parent stage in the same project and controller Chat. Runner checks the final parent plan, binds both reviews to the same target and records the grants together. A new selection requires a separate continuation. The policy sees digests and counts in `context.continuation_resources`. Prompt inputs, store paths and resource contents stay with the owner.

Continuations that map reports from a Suite project graph or native SDK chat workflow require the effect host to verify the producing task attempts and required settlement. Runner follows the mapped JSON pointers through the parent's final plan. For these handoffs, `runner.continuation.admit` and any `runner.child.run` budget carry `context.parent_attempt_id` and `context.output_release_digest`. The same binding is recorded on `continuation_submitted`. An unavailable effect host delays the handoff. A confirmed settlement gap blocks the registration before it creates or charges a child.

When Runner admits a mapped continuation, it stores the original report owners and input locations with the child. Further continuations from a graph or a portable IR workflow can carry the same origin forward. A downstream Suite chat or delivery checks the original accepted report in its project, including after a Runner restart.

The native SDK workflow owner verifies Carrier acknowledgment before accepting a report for a dependent step or recording the workflow result. Continuations can map its delivery report at `/result`, a specific stage at `/steps/<stage>/result`, or fields within those reports. The receiving workflow retains the original task attempt for those mappings.

Prepared compositions carry imported report evidence through body ports, earlier call aliases, and collection items. Runner verifies the evidence before admitting a child or publishing a call result. It saves the alias evidence with the published result, so a continuation can resolve the original report attempt from `/body` or `/calls`. Protected subworkflow admissions and child budgets use `context.parent_attempt_id` and `context.output_release_digest`. Large result payloads use bounded Suite verification requests for the referenced reports, while the digest covers the full handoff.

### Project budgets for root jobs

Set `RUNNER_SENTINEL_ROOT_BUDGETS=1` in the Runner service environment to govern direct root submissions, including those from the Suite workflow gateway. Publish a `job.run` policy. Set `RUNNER_SENTINEL_ROOT_USAGE_ESTIMATE` to a trusted JSON estimate when the project requires one. Runner retains the estimate and exact submission digest when it queues the job. Policy facts include the owner scope, workflow schema, and the verified definition reference when a registry is configured.

For projects that enforce estimate evidence, include the configured `source` in `RUNNER_SENTINEL_ROOT_USAGE_ESTIMATE` or `RUNNER_SENTINEL_CHILD_USAGE_ESTIMATE`. Have a separate project meter attest the estimate for the configured `RUNNER_SENTINEL_ROUTE` and the relevant operation, `job.run` or `runner.child.run`. With a configured Sentinel project job queue, the same Runner job can wait for a fresh report until its ticket expires. [Sentinel estimate evidence](https://github.com/Aixand/sentinel/blob/main/docs/guides/admission.md#require-independently-attested-usage-estimates)

The submission returns a durable job ID while the job waits for Sentinel. Inspect `root_budget` or read the job's `policy_approval_required` event for the approval ID. Runner rechecks configured definitions before starting an approved job, records `job_budget_started` once, and uses a 30-second heartbeat timeout. It reports settlement to Sentinel. Denial blocks the job before execution. An uncertain result retains its slot for reconciliation.

Conductor can use this Runner budget with the same Sentinel origin, project, actor, and workflow scope. If Conductor supplies an estimate, it must match Runner's estimate. Runner checks the budget owner at submission time so a fresh job uses one reservation. A Runner home keeps its configured root budget authority on restart.

When Conductor owns the budget, it confirms `started` in Sentinel before sending the workflow to Runner. If an applicable policy revision or UTC window changed after reservation, Conductor releases the confirmed unstarted reservation and asks Sentinel to evaluate the same submission again. Both immediate and queued admissions retain the current approval in the Conductor journal and can resume after review and restart.

When Sentinel configures a pending job queue for the project, Runner retains the same budget evaluation and leaves the job queued. The `root_budget.queue_id` field identifies the exact ticket during the wait. Runner retries admission until it obtains capacity, Sentinel denies or expires the request, or the owner cancels it. Cancellation withdraws a known pending ticket and reconciles a decision that committed first. Runner child budgets use the same queue and compete for the same project capacity.

For Conductor-owned admission, a retry reports the specific rejection or expiry of a retained budget review. A terminated queue ticket requires a new submission key. With immediate admission, a subsequent retry after expiry can request fresh approval for the same submission. A restarted Runner can inspect its original ticket to close a waiting job after Sentinel releases its queue place.

If an older queued job loses budget headroom or its estimate evidence, Sentinel can admit another eligible job while the older one waits. Runner keeps the older job and ticket through a restart. When eligibility returns, the ticket competes using its original queue age.

Sentinel lets other eligible jobs proceed after a queued job's authorizing credential is revoked or its policy evaluation becomes stale. While the original ticket is live and current policy requires a fresh review, Runner records the new `approval_id` under the same `queue_id` and waits for review.

Conductor can send review notices for retained Runner-owned runs during a Runner outage. With workflow controls enabled, Runner advertises `workflow_root_incident_control` for automatic hold and cancellation. The control must name the current attempt, root budget decision, incident, and last heartbeat sequence. Runner checks these after workflow policy approval and serializes the final Sentinel incident check with its own heartbeat reporting.

Runner advertises a persistent `workflow_root_budget_home` in health and includes it in each new root budget request. A matching Conductor route retains that identity and queries Sentinel for overdue jobs, including direct submissions. The identity also lets Conductor verify that a live control is going to the home that owns the budget.

To request an emergency slot in a Sentinel shared pool, set `metadata["sentinel.emergency_capacity"]` to `{"pool_id":"team","reason":"Recover the service"}`. Sentinel requires a review from one of the pool's authorized independent operators. For a Conductor-owned budget, Runner needs a configured Sentinel client for the same origin, project, and reporting actor. Runner verifies that the active decision named the requested pool, this Runner home, and the exact submission before it accepts the workflow. Scheduled workflow targets set the same object in `input.emergency_capacity`.

### Project budgets for Runner children

Set `RUNNER_SENTINEL_CHILD_BUDGETS=1` to account for Runner-created subworkflows, mapped items, and continuations. Publish `runner.child.run` alongside the child admission policies. It shares project capacity and measured usage limits with Conductor's `job.run`. The parent continues to occupy its slot while it waits for children, so the concurrency limit must also cover the children that run alongside it.

Runner journals each queued child before asking Sentinel to claim its slot. An approval requirement appears in the child job's `policy_approval_required` event. An allowed decision records the `child_budget_started` event and makes the child eligible for dispatch. A denied child budget blocks that child before execution. A Runner home retains this setting across restarts and advertises `workflow_child_budgets` in health.

A continuation can request emergency capacity in the target submission metadata when child budgets are enabled. Each continuation requires its own approval. A parent's emergency request applies only to its own run.

When Sentinel returns `heartbeat_time_required` for a run, Runner captures the observation time before reading run status, sends it in `observed_at_ms` on heartbeats, and verifies the same timestamp on the receipt. Keep the Runner clock synchronized with Sentinel. Terminal events still use the owner's sequence and can settle a run after a heartbeat gap.

Runner uses a 30-second heartbeat timeout and reports settlement when the child finishes or its cancellation is confirmed. It retains the exact request across interrupted replies. Uncertain outcomes retain their slot for reconciliation, and a clean shutdown attempts to report known settlements before closing.

For composition children, Runner passes the earliest retained ancestor deadline to Sentinel. Sentinel caps the child's budget queue and approval at that deadline. When an unstarted job is cancelled or blocked, Runner retires its exact budget request. Sentinel withdraws its pending ticket, closes unused approvals, and returns any start that already committed for settlement. Runner retains unfinished cleanup through restart. Deploy the Sentinel service with the Runner budget admission routes to enable remote deadline enforcement and retirement.

Runner advertises the incident source's Sentinel authority, workflow scope, and home in `workflow_budget_incidents`. New child budgets are registered under that home. A Conductor host with child incidents enabled can discover overdue children through Sentinel. When reachable, Runner can also list active children admitted before home registration. With workflow control policy enabled, the owner verifies the child, budget, attempt, and heartbeat sequence before applying an approved incident action.

Set `RUNNER_SENTINEL_CHILD_USAGE_ESTIMATE` to a trusted JSON estimate such as `{"tokens":10000,"runtime_seconds":60}` for each newly queued child. Cost estimates use `{"cost":{"currency":"USD","amount":"0.10"}}` with the project's currency. Runner retains the estimate with the queued child's exact request. Sentinel can enforce the estimate alongside other project reservations and measured usage.

### Sentinel policy for workflow controls

Set `RUNNER_SENTINEL_WORKFLOW_CONTROLS=1` in the Runner service environment. The Runner home retains the configured control authority across restarts and advertises `workflow_control_admission` in health.

A client with the original parent and registration can use `cancel_bound_continuation`. Runner applies `runner.workflow.cancel_continuation` to the exact registration without requiring a `runner.workflow.continuations` history read. A successful cancellation can be replayed with the same four identifiers. A continuation that has already submitted a child requires cancellation of that child under its own policy. With protected reads enabled, the refusal withholds the child ID.

Publish policies for `runner.workflow.cancel`, `runner.workflow.hold`, `runner.workflow.release`, `runner.workflow.resume`, `runner.workflow.amend`, `runner.workflow.enable_edits`, `runner.workflow.continue`, `runner.workflow.cancel_continuation`, and `runner.workflow.answer_human_wait`. These checks apply at Runner, including direct IPC and Suite Builder requests. A request through Conductor can also require its existing `workflow.*` permissions. Runner uses the configured host actor for Sentinel authorization. Policy can inspect the recorded responder and expiry when the control answers a human wait.

Runner supplies the wait's recorded deadline as `context.wait_expires_at` in Unix milliseconds. Sentinel caps a new answer review at that deadline. Runner rejects late answers even if the review was approved earlier. Retained exact answer receipts remain available through the original operation key.

Approval binds the request digest to the current job, attempt, and plan. Runner also binds the current continuation or wait when applicable. Runner refreshes Sentinel approval before applying a pending control and rechecks owner state in the SQLite write transaction. A changed request under the same key returns `conflict`. A change to the owner state returns `stale_control` and calls for a new operation key and review. Accepted controls retain their receipts across restarts.

Direct clients can submit a control in a `workflow_control` envelope with a stable `key` and the native command in `request`. When `policy_approval_required` returns, use `details.approval_id` for independent review and retry the same request with the same key. Suite Builder supplies stable keys for its controls. Runner records the policy decision ID with the committed control in the job event history.

For a conditional keyed control, read `job_control_target` using the job ID and
submission key. Pass its `revision` as `expected_control_revision` in
`job_control`. The reply includes the last successful keyed control identity
and receipt sequence when one exists. Runner compares the revision atomically
before applying the control, including when native Sentinel workflow-control
admission is disabled. Read the original outcome with `job_control_receipt`
using the same request. Review the current target and use a new operation key
after a stale receipt.

### Sentinel policy for workflow reads

Set `RUNNER_SENTINEL_WORKFLOW_ACCESS=1` on Runner to require policy before
returning workflow reads through the native client, Conductor MCP, or the
authenticated Suite workflow gateway. Health advertises
`workflow_read_admission`. The Runner home retains its Sentinel authority
and rejects startup with the access setting removed or the authority changed.

Publish the operations the route needs under `runner.workflow.`.

| Operation suffix | Response |
| --- | --- |
| `list`, `runs` | Job summaries or a Suite run page. With read policy enabled, the Suite page marks the plan as withheld and omits the plan payload, delivery, and detailed error. Individual `plan` and `result` reads control those fields. |
| `inspect`, `lookup` | Job state and retained submission. With read policy enabled, these responses and job mutation receipts mark the stored result as withheld and omit its payload and detailed run error. |
| `continuation` | A single bound registration. The continuation ID is the resource. The query includes the parent job ID and digests of the parent submission key and the registration key. Grant this operation to inspect one registration without granting history access. |
| `result`, `events`, `plan`, `human_waits`, `continuations` | The selected result, event page, plan, waits, or continuation records. |
| `control_target`, `control_receipt`, `budget_job`, `budget_jobs` | Scoped evidence used by control, incident, and budget reconciliation. Allow only the reads needed by the configured host. |
| `human_wait_answer_target` | The exact wait deadline and whether the proposed answer already committed. Grant this read to the Conductor route that answers human waits. It omits the prompt and answer and does not grant access to wait history. |

Sentinel receives the host’s configured actor, Runner home, exact target,
page bounds, and response digest. The payload stays in Runner until the read
is accepted. Use `details.approval_id` from a pending response to review the
read. Repeat the original request to redeem the approval. A changed page or
response requires a new decision, and Runner revalidates approved reads
against current policy. Review records stay out of workflow event pages, so
requesting approval does not change the page being reviewed.

The standalone Conductor cross-scope input and result commands use Runner's
protected `workflow_disclosure` request. They bind the job ID and retained
submission key to the Sentinel grant. Runner applies the corresponding
`runner.workflow.inspect` or `runner.workflow.result` policy and returns a
decision ID with the exact payload digest. Sentinel uses the decision when
confirming the final cross-scope release.

Set `RUNNER_SENTINEL_WORKFLOW_CONTROLS=1` as well when the same route needs
separate authorization for mutations. With workflow read policy enabled, hold,
release, amend, and enable-edits receipts expose the job ID, revision, held
state, phase, and status sequence. The plan summary includes
`plan_payload_withheld: true`. Request `plan` separately for the workflow and
authoring data. Continuation controls return only the failure code from a
stored error. Request `continuations` for the stored failure details. The same
read restrictions apply when a control returns a retained receipt.

Human-wait answers return the wait identity, timing, and resolution state with
`wait_payload_withheld: true` and null `request` and `answer` fields. Use a
separately authorized `human_waits` read for the prompt, responder, and recorded
answer. The answer receipt can be recovered with the original response key
even when the read is denied.

Cancel, cancel-by-key, and resume receipts replace the submitted workflow,
inputs, and metadata with `submission: null` and a `submission_binding`
containing the original key and the digest used by Conductor's operation
journal. Conductor can bind a receipt after a lost submit reply without
reading the submission. Request `inspect` or `lookup` for the submitted
contents. A cancel-by-key tombstone for an unsubmitted job still returns null.

`inspect_workflow_budget_job` accepts an optional `effect` containing the exact
retained project chat request. A trusted meter can use it to confirm that a
stage belongs to the job whose decision it will charge. With workflow read
policy enabled, `runner.workflow.budget_job` covers the effect request digest
and the returned receipt. Runner advertises `workflow_budget_metering` for
Conductor-owned submission bindings.

### Sentinel policy for Runner effects

Set `RUNNER_SENTINEL_EFFECTS=1` alongside the child policy settings to enforce effect policy. Deploy rules for the operations your workflows need before enabling it. A Runner home retains this requirement across restarts, and the service advertises `workflow_effect_policy` in its health response.

| Operation | Evaluated before |
| --- | --- |
| `runner.binding.invoke` | A resolved IR binding runs. Policy receives the binding ID, version, invocation ID, and whether its inputs include opaque handles. |
| `runner.chat.start` | A native chat workflow sends a start request. |
| `runner.chat.publish` | A native chat workflow sends a delivery, including a failure notification. |
| `runner.graph.chat.start` | A graph dispatches a project chat. Each new attempt under a graph retry policy receives its own admission. |
| `runner.graph.publish` | A graph sends a result or failure notification to its delivery host. |

The chat and delivery gates include the configured provider, backend, permission mode, target project, and origin chat where available. Graph gates add the stage and attempt ordinal. Approval binds to a digest of the resolved action. The request to Sentinel carries that digest and policy facts. The workflow inputs, prompts, and result contents stay on the execution side.

For `runner.graph.chat.start`, policy receives `context.retry_policy.max_attempts`, `delay_ms` and `owner_receipts` alongside `context.attempt_ordinal`. The first two values come from the sealed stage definition. The receipt flag records whether this attempt uses the owner's durable refusal protocol. A stage without retries reports one attempt, zero delay and a false receipt flag. Check the settings even on attempt one to reject an excessive schedule before any chat launches. Review each new ordinal separately. After an upgrade, Runner can recover an already claimed handoff using its old receipt. A pending attempt requires admission under the sealed settings.

For graph stages with bounded retries, Runner and Suite can retain an exact receipt when Suite refuses preparation before admitting work. A lost refusal reply leaves the stage uncertain. Resuming replays the same attempt and recovers the owner's refusal. Runner records the configured backoff and asks Sentinel to authorize the next ordinal before owner dispatch. Runner retains the negotiated receipt protocol with the attempt. An in-flight retry created by an earlier Runner keeps its existing protocol.

Graphs with required token metering and bounded retries need a Suite owner that supports version 1 of the retry meter binding. Suite checks the exact retained Runner handoff before it prepares a metered attempt. A durable refusal before preparation finishes leaves the stage eligible for a new ordinal. The attempt that reaches launch registers the stage's expected token source.

For version 2 native chat and graph workflows, Runner checks the hold and any Runner-owned budget heartbeat before recording a chat-start handoff. A recorded handoff can proceed to exact reconciliation during a hold. A hold or release changes the `dispatch_generation` for unclaimed starts and retries. The next admission uses that generation, even if the earlier generation was approved. This guard applies to starts Runner first claims with this version.

Runner also retains the Sentinel run's wall deadline and refuses a new chat start or graph retry with `run_deadline_exceeded` when it claims the handoff at or after that deadline. Runner reads the deadline from Sentinel for its own root and child budgets. With Conductor-owned budgets, Conductor forwards the deadline from its authenticated run read when Runner advertises `workflow_budget_chat_deadline` version 1. The submission carries `budget.wall_deadline_at` alongside the exact Conductor metering binding. Already claimed handoffs can reconcile and report usage after the deadline. Incident controls still govern holds and cancellation of active work.

After effect authorization and before claiming a version 2 chat start or graph retry, Runner checks Sentinel's current enforced usage limits and the run's remaining reservations. This applies to its own root and child budgets. For Conductor-owned budgets, Conductor includes `budget.dispatch_budget_authority` when Runner's advertised `workflow_budget_dispatch_reporter` matches Conductor's Sentinel origin, project, and actor. Otherwise, a Runner advertising `workflow_budget_dispatch_grant` version 1 can receive `budget.dispatch_budget_grant` from the original reporter. Runner keeps the grant in its private accounting record and checks its bound submission before claiming dispatch. Required recovery uses matching workflow-control authority or a version 4 grant for a Conductor-owned run. The version 4 route checks a Sentinel decision for the exact release or resume and the current reservation before applying the control. A denial returns `budget_dispatch_blocked` with Sentinel's reason. Runner waits while it cannot confirm the check.

With `RUNNER_SENTINEL_PLACEMENT` configured, Runner asks Suite for `graph_stage_worker_dispatch_v2` before starting a project chat stage. The selected worker supplies a versioned resource snapshot digest, a flag for instructions and counts of skills and MCP servers. Runner includes these fields in `context.provider_worker.resources` on `runner.graph.worker.place` and sends the selected worker back to Suite. A different snapshot at launch requires another placement decision. Recovery of a prepared assignment uses its stored snapshot.

Runner can use the earlier worker protocols when the owner does not support this request. To require the new check, deny placements missing `context.provider_worker.resources.snapshot_digest`. A malformed response from a version 2 owner fails before authorization.

Set `RUNNER_SENTINEL_WORKER_ROUTE_MAX_AGE_SECONDS` to an integer from 1 through 3600 alongside `RUNNER_SENTINEL_PLACEMENT` to require worker account review. Runner calls `graph_stage_worker_dispatch_v3` with the placement request and freshness limit. It refuses older protocols and checks the selected worker's resource snapshot, provider-specific route reference and exact freshness window. Native accounts supply a quota fingerprint and server mode. Native OpenRouter placements can also provide `start_route.openrouter_quota` for the selected model. Runner validates the spending cap state, available millionths of a US dollar and optional daily free request count before forwarding the placement. When Manager's purchased credit reader is enabled, `account_remaining_microusd` carries the account balance separately. The [native placement floor](https://github.com/Aixand/sentinel/blob/main/src/sentinel/examples/runner-openrouter-credits.json) denies missing or insufficient purchased funds. [Configure worker thresholds](https://github.com/Aixand/sentinel/blob/main/docs/integrations/workflows.md#require-openrouter-headroom-for-workflow-workers) separately for graph and native chat workers. Metered OpenRouter stages supply a separate capture credential reference and launch digest. With [billing key checks](https://github.com/Aixand/sentinel/blob/main/docs/reference/costs.md#check-the-billing-key-before-each-completion) enabled, Suite binds the listener's own `start_route.capture_quota` to that digest and the listener checks the key again before each model request. With [purchased credit checks](https://github.com/Aixand/sentinel/blob/main/docs/reference/costs.md#require-purchased-openrouter-credits), the same listener also supplies the account balance separately from the spending cap. Runner rejects mixed proof formats. The review includes these fields under `context.provider_worker.start_route` and `context.provider_worker.resources`. Use a Sentinel policy requiring independent approval for `runner.graph.worker.place`. A changed account or launch observation before preparation requires a fresh decision. Recovery preserves the accepted assignment.

A reviewed route requires Suite's `graph_start_guarded` protocol. Runner includes `context.worker_start_protocol = 1` in placement requests. It reserves a slot in Sentinel's provider start window after Suite checks the selected route. When the window is full, Runner repeats placement and checks the current budget before retrying. A confirmed start counts before the first prompt. A proven refusal releases capacity. Runner reuses the same home, job, step and attempt on recovery. A lost reply cannot create a second charge.

Set `RUNNER_SENTINEL_WORKER_TOOL_REVIEW=1` alongside the route freshness setting to review the live MCP catalog before the first task prompt. Publish a `runner.graph.worker.place` policy that requires `context.provider_worker.tool_review_required` and independent approval. Selection and tool review are separate decisions. The latter includes `context.provider_worker.tool_inventory` with counts and digests from the native session. The control and budget checks run again before dispatch. Rejecting the catalog blocks the job. Losing the connection while waiting for approval leaves the effect uncertain. The host waits up to five minutes and the native owner requires the approved inventory at handoff.

For version 1 and 2 `aixand.chat-workflow` jobs with a provider workspace, enable placement and the same route freshness setting. Runner advertises `worker_start_protocol = 1` at workflow placement, requests `chat_stage_worker_dispatch` from Suite and requires `chat_start_guarded`. Publish account and optional live tool policies for `runner.chat.worker.place`. Graph policies apply separately. A project with provider start limits refuses a workspace placement without this protocol.

To review an existing version 1 job, Suite needs a registered workspace, the exact environment ID as the profile and the captured resources. A previously unguarded start cannot be upgraded during recovery. A budget requiring verified token metering still needs version 2.

A native stage has one start identity per Runner home, job and step. Retrying a delivery reuses that identity. Graph attempts have a separate namespace, and both kinds of worker draw from the same verified payer window. After a lost reply, Suite checks the saved request and worker receipt before returning the existing task. Keep the workspace, selected environment and review settings stable during recovery.

When Suite reports a new graph worker selection, Runner checks the current budget and deadline again after placement approval. Suite's placement response identifies previously recorded preparations so Runner can reconcile under their original identity. Earlier Suite effect hosts continue to use the budget check at the chat handoff.

For version 1 workflows, Runner checks the live budget and deadline after effect approval, before the native start checkpoint or graph start claim. A retained start can still reconcile. If an older graph run lacks a Runner claim and its budget check cannot authorize new work, Runner asks the owner for the exact job and stage receipt before withholding the start.

When automatic incident controls are configured, Conductor can send a version 3 dispatch grant with a new Conductor-owned budget. Runner advertises this version in `workflow_budget_dispatch_grant` and reports `run_incident_guard` in the job view when it retains the grant. Before recording a hold or cancellation receipt, it verifies the incident against the exact job, current attempt, and original Sentinel run. Recovered telemetry invalidates a missed-heartbeat control. A terminal run invalidates its wall-time control, and an extension or a cost correction can invalidate a usage control. Runner returns `stale_incident` when the evidence no longer applies. Version 2 grants continue to support usage-incident checks and report `usage_incident_guard`.

Update Runner and the Suite effect host together for exact report bindings on project graphs. Runner traces the claimed inputs through aliases, field projections, nested data, and text rendering. It binds the producing tasks and attempts from its checkpoints. Before starting dependent work or publishing a report, Suite checks the completed tasks, any embedded reports at their declared input locations, and any required token settlement. New Carrier delivery receipts bind the full publication request and its producing attempts for replay.

For an approval requirement, use the `approval_id` and `invocation_id` in the job's `policy_approval_required` event. An unavailable Sentinel delays new effects. A denial blocks the guarded action. Runner records admitted effects as `policy_effect_authorized` with the decision ID and retains the receipt for retries of the exact same invocation and intent. Cleanup and reconciliation of accepted work continue under Runner's lifecycle rules. Direct SDK callers outside Runner need their own owner-side enforcement.

For Suite graph delivery, Carrier can require its own independent approval under `carrier.message.send`. The Runner event identifies the Carrier operation, and the approval belongs to Carrier's configured Sentinel project. Suite retains the approval and retries the same publication as its status changes. An approved send keeps the original delivery key. A refusal of the final publication blocks the run. A refused failure notification preserves the workflow's original failure. [Carrier policy configuration](https://github.com/Aixand/carrier/blob/main/README.md)

For version 2 graph and native chat workflows, a final successful delivery can be held while Runner or Carrier is waiting for review. The plan stays sealed. Release requires publication authorization for the new dispatch generation. Runner treats an unconfirmed send as a handoff in progress and reconciles the original delivery key.

## Run the MVP

From `workflow/runner`, start the data-only verifier service.

```sh
cargo build --locked
./target/debug/runner --home .runner serve
```

In another terminal:

```sh
./target/debug/runner --home .runner submit examples/verify.json \
  --inputs examples/inputs.json --key verifier-demo
```

Retain the returned job ID and inspect `result JOB-ID` using the same home. Expect completed execution and `passed: true`; acceptance alone is insufficient. Follow the [inspection, retry and cleanup steps](docs/development/verification.md#pure-development-service).

### Verify and finish the example

Read [verification, reconnect and disposal steps](docs/development/verification.md#verify-and-finish-the-example).

## Run under Undercurrent

Read [Run under Undercurrent](docs/development/verification.md#run-under-undercurrent).

## Python client

Read [Python client](python/README.md).

## Operations and validation

Read [Operations and validation](docs/integrations/ir-sdk.md).

### Optional Aixand SDK operations

Read [embedded SDK setup](docs/integrations/ir-sdk.md#optional-embedded-sdk).

## Outcomes and restart behavior

Startup queues interrupted resumable native work for reconciliation; interrupted standalone IR and opaque SDK execution become uncertain. Shutdown suspends resumable work and requests cancellation/cleanup for nonresumable work. Cancellation provides no rollback. Read the [exact recovery and outcome contract](docs/lifecycles/recovery.md).

Portable IR bodies execute sequentially; graph dependencies allow independent overlap. Runner does not isolate external effects between jobs.

## Local protocol and storage

Read [Local protocol and storage](docs/reference/protocol.md).

## Development

Read [Development](docs/development/verification.md#commands-and-prerequisites).

## Agent context

Read [Agent context](docs/integrations/effect-hosts.md#agent-context-example).

## Effect hosts and resource capture

Read [Effect hosts and resource capture](docs/integrations/effect-hosts.md).

## Documentation

Read [Documentation](docs/README.md).

## Component architecture

Read [Component architecture](docs/README.md).
