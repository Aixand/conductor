# Conductor supervision

The supervision service retains a scoped mandate, exact watch evidence, one current evaluation per monitor, and stable action keys. The existing Conversation Service owns invocation and turn receipts. The supervisor's checkpoint stays staged until the owner records a successful result for the exact evaluation turn.

When an evaluation ends with an unconfirmed action, the service saves a receipt check and looks up the original operation in the background. Checks survive host restart and use passive owner reads. A checkpoint held for receipts takes effect once those receipts are confirmed under the same mandate and evaluation generation.

For the standalone local route, set `CONDUCTOR_MANAGER_DESCRIPTOR`, `CONDUCTOR_WORKSPACE` and an absolute private `CONDUCTOR_STATE_DIR` using the same settings as the conversation CLI. An optional `CONDUCTOR_AUTHORITY` selects the same workspace scope for both services. Run `pnpm build` and start `pnpm --silent supervision serve` to reconcile watches and evaluations. `supervision tick` performs one observation and reconciliation pass.

The `create` command takes a stable `key` and a `mandate`. Here is a monitor for an already recorded target turn and a separate supervisor conversation.

```json
{
  "key": "review-release-check",
  "mandate": {
    "title": "Review the release check",
    "instruction": "Read the observed result and record whether the release criteria passed.",
    "completionCriteria": "The retained check reports its outcome.",
    "supervisor": { "conversationId": "existing-supervisor-id" },
    "watches": [
      { "kind": "conversation_turn", "conversationId": "target-id", "turnId": "accepted-turn-id" }
    ]
  }
}
```

The TypeScript service also accepts a scoped conversation send receipt, a Runner job with its original submission key and exact job ID, or a delegation with its exact assignment and attempt. The trusted host supplies scoped Workflow Control and Delegation Service readers for those source kinds. A delegated report is retained independently of the conversation's final text.

A timer watch attaches its schedule to the evaluation it wakes. Suite keeps
that history on delegated assignments, replacements and cancellations. The
supervisor reads the exact assignment and attempt when a report arrives.
Ordinary Chat commands cannot supply a schedule, and Chat results and
monitor evidence omit the private schedule history.

To observe a supervisor's follow-up in Suite, set the receipt watch's
`targetId` to the action ID returned by `follow_up_monitor`. Conductor
checks that the action is a follow-up in the current scope. An internal
evaluation prompt cannot serve as a follow-up receipt. Ordinary Chat sends
use their original send keys.

Turn, history, receipt and queue watches combine the schedules that sent
and steered the exact delivered turn. After a lost reply, Conductor checks
the owner's operation receipt before attributing an effect. A failed steer
does not contribute a schedule. Older controls without a recorded target
turn cannot supply that link.

## Authorize watch targets

Set `CONDUCTOR_SENTINEL_SUPERVISION_ACCESS=1` with enforcing credentials on each participating host. Grant `supervision.watch` for the selected targets alongside the normal supervision read grants. A host checks requested targets before preparation and checks active targets again on each poll. This applies to automatic watches from confirmed actions as well. An existing action receipt remains valid if observation is subsequently denied. A denied source keeps its cursor and reports the error on that watch.

To compute the policy resource locally, pipe the exact watch JSON to `pnpm supervision watch-target`. For example, use `{"kind":"workflow_job","key":"release-check","jobId":"job-id"}`. The command prints the resource ID and the normalized policy fields. It performs no owner reads. When a queue, receipt or history entry resolves to a turn, the host checks the turn separately and binds the original resource in `context.source_watch_digest`. Work verification is checked again before completion. Use a separate `supervision.replay` policy for retained chat or inbox history.

## Bound monitor creation

On an enforcing host, Sentinel can restrict `supervision.create`, `supervision.spawn_child`, `supervision.create_work_escalation` and `supervision.revise` using the effective `context.mandate_admission`. The host derives `can_intervene` from child status, follow-up and steering grants, workflow or delegation actions, workflow launches, Work reassignments, human escalation and nesting. The other fields are `completion_defined`, `deadline_set` and a SHA-256 `target_digest` covering the requested watches, assignment, verification targets, follow-up targets, workflow grants, Work assignments and escalation destinations.

Set `completionCriteria` to a testable outcome and `limits.deadline` to a future Unix timestamp in milliseconds. Enforcing hosts check any supplied deadline inside the transaction immediately before saving the mandate. An exact replay still returns the earlier receipt after the deadline. A revision must supply a future deadline if the existing one has elapsed.

## Preserve the mandate author

With an enrolled Sentinel principal, an enforcing host records the decision that admitted each mandate revision in the same transaction as the monitor change. A different supervisor service in the same Sentinel project can launch or resume the worker, send evaluations and act within the admitted scope. Sentinel sees the current principal and the initiating author separately. The owner includes the saved revision and recomputes the mandate digest at each handoff. Restoring a worker triggers another authorization check before the evaluation prompt leaves Conductor.

For protected monitors, grant `supervision.watch` to the supervisor even when general supervision read checks are disabled. Polling, turn resolution, verification, history replay and evaluator reads use the retained mandate. An unavailable or revoked grant leaves the source cursor in place. Enable general supervision access to check the author's initial registration and independent operator views. The author's initial registration occurs before a mandate exists.

Set `require_mandate_authority` on each supervisor owner entry that must reject missing proof. Grant fallback delivery separately on its Carrier dataset. Use a revision by an enrolled author to bring an existing monitor under this check. Restore the original Sentinel origin and project after a restart to continue protected work. A local host can still pause or cancel, and already submitted operations can reconcile. Revoking the creation decision also withdraws authority inherited by revisions and child monitors.

## Limit wake frequency

Set `limits.maxTimerWakesPerHour` to 0–10000 and `limits.maxOperatorWakesPerHour` to 1–10000. Both are optional. A timer limit of zero keeps timers pending. Each limit counts the monitor and all descendants over a rolling hour using persisted observation times. At the exact hour an old wake leaves the count. Pausing, cancelling a child or restarting the host does not release capacity early.

A timer waits until an eligible tick. A scheduled wake, a resume or a revision that queues a wake returns `wake_limit` when full. Conductor rolls back that operation. Creation, replay of an accepted key, pause and cancel use no operator capacity. Limits on the total evaluations and actions per evaluation still apply. An increase to either hourly limit is a mandate expansion.

## Control a monitor

Pass the displayed `expectedRevision` and `expectedGeneration` when pausing, resuming or cancelling. The operator MCP takes both fields alongside the monitor ID and stable key. For example, replace the sample values with those returned by `inspect`.

```sh
pnpm supervision pause <<'JSON'
{"monitorId":"efaa62d6-a80e-47f7-a6e2-286910bdb94d","expectedRevision":1,"expectedGeneration":3}
JSON
```

On hosts with a policy, call `applyOperatorControl` for these transitions. Direct synchronous controls are available on local services without a policy. Older clients that omit the version still receive a policy decision bound to the current state. They cannot detect a change that happened before the server received the command. A stale version returns `revision_conflict`.

Sentinel evaluates `supervision.pause`, `supervision.resume` and `supervision.cancel` separately. Retry the same command and key after review. A resume checks ancestor availability, deadline and total evaluation capacity before queuing a wake. A blocked resume leaves the original state, error and evidence intact.

## Revise a monitor

Read the current monitor and use its revision and generation together. For example, this request raises the action limit and adds a follow-up target.

```sh
pnpm supervision revise <<'JSON'
{
  "monitorId": "11111111-1111-4111-8111-111111111111",
  "revision": {
    "expectedRevision": 2,
    "expectedGeneration": 4,
    "followUpTargets": ["review-chat"],
    "limits": {"maxActionsPerEvaluation": 5}
  }
}
JSON
```

The lists in `followUpTargets`, `delegationActions` and `workflowActions` replace the corresponding grants. Omitted fields stay unchanged. Use `allowSteering` for active-turn guidance and `humanEscalation` for the owner's exact human target. An existing primary and fallback pair stays fixed. A child cannot add intervention grants. Remove affected child grants or cancel the child before withdrawing the parent's grants.

New intervention grants require Sentinel enforcement. Under enforcement, an increase in authority, a higher limit or a later deadline requires an independently reviewed `supervision.revise` approval. Repeat the exact CLI command after review. The operator MCP accepts a stable key. In Suite, use `followUpChatIds` and `allowHumanEscalation` so the owner resolves those targets. Repeat `update_monitor` with the returned `retryKey` after review. A change in generation requires reloading the monitor.

## Workflow controls

To watch and control an existing Runner job in standalone supervision, give
the host and evaluation MCP connection the workflow owner's
`CONDUCTOR_STATE_DIR`, `CONDUCTOR_WORKFLOW_SCOPE`, and absolute
`WORKFLOW_RUNNER_HOME`. Set the same `CONDUCTOR_WORKFLOW_ROUTE` if the
submission used an explicit route. Set `CONDUCTOR_WORKFLOW_STATE_DIR` to the
workflow journal's absolute directory when supervision uses separate state.
Use a `workflow_job` watch with the
original submission key and exact job ID. List the permitted controls in
the mandate's `workflowActions`. The evaluation MCP tool
`control_monitored_workflow` takes an action key, `workflowKey`, `jobId`,
and `action`, with `expectedAttemptId` when the control refers to an exact
attempt. The trusted local CLI accepts the same request through
`workflow-intervention` with the current evaluation actor.

When two monitors share a Runner job, set
`CONDUCTOR_SENTINEL_SHARED_INTERVENTIONS=1` on both hosts. Supply the live
`expectedAttemptId` and use the same owner scope. Runner returns its last
successful control in the revision snapshot, even if the first monitor
lost the reply. With the [control handoff policy](https://github.com/Aixand/sentinel/blob/main/docs/guides/http.md#release-a-hold-from-another-monitor),
Sentinel checks that the previous hold had an earlier grant for that
attempt. Runner still checks the revision atomically before applying the
release. Replaying the original hold key recovers its receipt.

To let a standalone supervisor start a published workflow, add an entry to
`mandate.workflowGrants` with the exact `aixand.workflow-definition-ref/v1`
reference, a title, the granted `runnerRoute`, and a `projectId` or `null`.
Set `CONDUCTOR_WORKFLOW_DEFINITIONS_HOME` and `CONDUCTOR_IR_CLI` on the
supervision host and evaluation MCP. Set Runner's
`RUNNER_WORKFLOW_DEFINITIONS_HOME` and `RUNNER_WORKFLOW_DEFINITIONS_SCOPE`
to the same registry directory and scope. Runner must advertise
`workflow_definition_admission`.

The evaluation MCP tool `run_command_workflow` takes a stable `key`, the
granted `reference`, and `inputs`. The trusted CLI takes the same fields
with `kind: "workflow_launch"` and the current `actor` through
`workflow-launch`. The accepted launch adds a watch for the exact job.
Nested monitors can inherit an exact reference selected from their parent's
grants.

With Sentinel configured, `supervision.create` and
`supervision.spawn_child` include the granted references and routes in
`context.workflow_grants`. `supervision.workflow_launch` receives
`context.workflow_reference` and `context.workflow_runner_route`.
Workflow Control then checks `workflow.submit` or the configured
`job.run` budget and rechecks evaluation authority before submitting to
Runner. Runner checks the revision in its admission transaction. A pause
or revision change before dispatch stops the launch. An accepted job
keeps its original receipt after retirement or an authority change.

Use `{ "kind": "conversation_history", "conversationId": "target-id" }` to watch successive settled turns and requests for approval or input. The watch starts at the current history cursor by default. Set `includeExisting` to replay retained observations. The conversation owner supplies a bounded projection from its durable history, so live replay buffer gaps preserve these observations.

For conversation history, the cursor records the last consumed position. While a page has more results, `pendingHead` records the highest position the owner has reported. A later page from the same dataset must reach at least that head, even after restart. The final page can advance past filtered transcript rows. A stalled page, a rollback or a different dataset leaves the last accepted cursor intact.

A history watch requires a Manager projection with `history_proof`. It records the native session digest, the first retained event and the event at its saved cursor. Reconnecting can change the live transport while preserving those retained events. An owner that omits the proof, replaces the boundary or supplies a conflicting turn result pauses the watch. A legacy settlement without a shared event reference contributes only its status. Observations recorded before this upgrade remain available for inspection. Start a reviewed replay to obtain new evidence for intervention or completion.

An evaluation that received or cites affected history can still retain evidence and request help. It must wait for reconciliation before starting another intervention or reporting completion. A queued follow-up also needs current history at delivery. Keep the watch active and restore the owner so Conductor can retry. Removing a failed watch does not clear the failure. Registering a replacement dataset leaves the old results available for review only.

For either history source, set `includeExisting` to true and optionally set a positive integer `replayLimit` to request only the latest cursor positions. An enforcing host asks for the current head without receiving an evidence page. The owner must have a complete mailbox tail. Retry after synchronization if it reports `history_catching_up`.

Sentinel authorizes `supervision.replay` for the exact target, dataset and range at registration and before each historical page. The disclosure is `turn_results` for conversation history and `message_content` for inboxes. The span counts cursor positions, so a sparse range can yield fewer observations. Revocation pauses that watch without advancing its cursor. A pre-upgrade replay without a saved range needs to be unregistered and registered again under enforcement. Live-only watches require no replay grant.

An embedding host can supply `observationOwners.carrier.observations` with Suite's passive Carrier observation contract. A `carrier_inbox` watch uses the authorized mailbox ID and retains the dataset and message cursor. `includeExisting` opts into retained messages. Observations preserve Carrier delivery acknowledgments and Suite inbox preferences.

A `timer` watch takes `at` as Unix milliseconds, `intervalSeconds` (30 seconds to 365 days), or both. With just an interval, the first deadline is one interval after registration. The shared Automation Scheduler keeps the deadlines and occurrence receipts. On restart or resume, a recurring timer delivers one overdue occurrence and advances to the next future interval. A one-shot watch becomes inactive after delivery.

A mandate with no watches queues an initial evaluation. With watches, set `evaluateOnCreate` to `true` to also evaluate immediately. New directions and operator resumes queue a wakeup. These wakeups record the reason to evaluate. Completion still requires evidence from an observed operation.

`inspect`, `activity`, `evidence`, `action` and `evaluation` read only the selected monitor's records. `checkpoint` and `follow-up` are trusted local host operations. They require the current evaluation's monitor, evaluation, conversation, and turn IDs. A follow-up must target a conversation authorized in `followUpTargets`. Each accepted follow-up adds a watch for its exact turn.

Set `CONDUCTOR_SENTINEL_SUPERVISION_ACCESS=1` to govern these reads. Operator grants use `supervision.list`, `supervision.inspect`, `supervision.read_activity`, `supervision.read_evidence`, `supervision.read_action`, and `supervision.read_evaluation`. The Suite bridge also uses `supervision.read_conversation_updates`. The evaluator's grants are `supervision.evaluation_read_evidence`, `supervision.evaluation_read_action`, and `supervision.evaluation_inspect_child`. Conductor binds an evaluator's read to the current evaluation and rechecks that authority after admission. Operator inspection and evaluation responses omit the private evaluation prompt and its authority token.

For new Sentinel-authorized monitor creations and controls, grant the original client `verifyDecisionPrincipal` as well as `evaluate` on the service. Recovery checks the exact operation, workspace scope, route and client against the original decision. Another operator can request a separate authorized action. They cannot recover an existing receipt under another identity. Records created before this change have no stored client binding.

With access protection enabled, Sentinel checks the exact returned list, summary, operator snapshot, activity page, evaluation or Suite conversation update. The request carries a `snapshot_digest` and the query coordinates. Changes to progress, recent activity or page membership during authorization invalidate the read even if the control generation stays the same. A repeated monitor creation and a replayed control that releases a current monitor view require `supervision.inspect` with `replay_command`. A receipt that contains only the accepted revision and generation remains separate.

For an operator evidence approval, use `read_evidence:<monitor-id>` as the operation key and repeat the exact evidence ID and offset. A bounded MCP page and the CLI's whole record have separate approval intents. Supervisor and operator reads use different policies even when they address the same evidence.

Suite Server opens the same service through its authenticated Command bridge when `SUITE_CONDUCTOR_CLI` points to the built Conversation CLI and the sibling Supervision build is present. Suite keeps its own chat and project associations and provides the captured conversation and Carrier owner routes over inherited private IPC. A captured supervisor tool sends the token for its evaluation while Suite supplies the active provider turn. The service checks both before accepting a checkpoint, changing watches, or sending an authorized follow-up.

With Sentinel configured, the Suite saved workflow library checks
`workflow.template.save`, `workflow.template.list`, and
`workflow.template.read`. Save approval covers the workflow digest, target,
and expected base revision. Use the original key and inputs after approval.
The registry checks the base revision in the save transaction and retains
the accepted decision ID. Replaying a successful write uses the exact
revision's read policy.

List authorization covers the filter, cursor, and page size. Read authorization
covers the requested selection and the resolved revision and digest. This
also applies to historical library reads, which supply `context.legacy`.
Suite grants check `workflow.template.grant` for each selected revision
before saving a monitor. The grant policy receives the saved reference,
project, Runner route, and mandate identity. Workflow approval and grant
requests carry references and digests. The workflow instructions stay in
the registry.

A project operator can set `allowRevision: true` on one Suite saved
workflow grant. The evaluation tool `revise_command_workflow` checks
`supervision.workflow_revision` for that exact base and
`workflow.template.save` for independent review. The tool returns a
reference and decision ID. A retry must keep the same evaluation,
`retryKey`, title, workflow and expected revision. A new revision
requires a separate launch grant. Child supervisors inherit only the
selected launch permission. [Configure supervised revisions](https://github.com/Aixand/sentinel/blob/main/docs/integrations/workflows.md#review-a-supervisors-saved-workflow-revision)

Use `command-workflow-retire` to retire an exact Suite revision. The
request includes the workflow ID, revision, digest, reason, and a stable key.
`workflow.template.retire` can require independent review. Repeat the same
request after approval. Retirement preserves the saved definition and any
existing Runner receipts. New grants and submissions for that revision
are denied. A native Runner job awaiting its first budget decision is
blocked before execution if the revision retires.

Suite saved workflow launches and retirement require Runner's
`saved_workflow_definition_admission` capability. Initialize the Suite
library, then start Runner with `RUNNER_SAVED_WORKFLOWS_HOME` set to the
same absolute directory as `SUITE_CONDUCTOR_DEFINITIONS_HOME`. Set
`RUNNER_SAVED_WORKFLOWS_SCOPE` to the Suite saved reference's scope
(`suite-workspace:` followed by the SHA-256 of the resolved
`AIXAND_AUTH_DATABASE` path). This scope is independent of
`RUNNER_SENTINEL_SCOPE`. Runner pins the registry and scope to its job
home and checks the retirement state in the transaction that admits
the submission.

Suite saved workflow launches check `supervision.workflow_launch` and
`workflow.submit` when Sentinel is configured. The submission policy
receives `context.saved_workflow_reference` and the current supervisor
identity. The review lists the exact saved revision in
`parameters.saved_workflow_reference`. A review response includes
`policy.approvalId` and a `retryKey`. After review, retry with the same
workflow revision, inputs, and `retryKey` during the assigned evaluation.
The submission gate also runs when a separate `job.run` budget is enabled.

Configure `CONDUCTOR_SENTINEL_WORKFLOW_HEARTBEAT_SECONDS` on Suite Server to
enforce the run budget and reconcile its lifecycle across bridge restarts,
including when the monitor is paused. Optional
`CONDUCTOR_SENTINEL_WORKFLOW_USAGE_ESTIMATE` reserves the configured estimate.
When native Runner owns the budget, set Suite's `CONDUCTOR_WORKFLOW_SCOPE`
to match `RUNNER_SENTINEL_SCOPE` and use the same Sentinel authority and
estimate. Runner can accept a queued job before its own budget check.
Conductor-owned admission must obtain capacity before submitting the job.

Starting a supervisor or sending an evaluation prompt passes both supervision and conversation policy checks. Conductor rechecks the mandate after conversation admission and before claiming or dispatching a new owner operation. The `conversation.start` policy receives `context.source` set to `supervision` for both standalone and Suite supervisors. A Suite supervisor using a separate managed Codex worker can also require `context.quota_evidence_source` to equal `managed_conversation_launch` and a minimum included allowance. Previously dispatched operations still use their retained owner receipts.

On the standalone Manager route, a new managed Codex supervisor shares the verified payer's `budget provider-starts` window with other governed launches. When capacity is full, the evaluation waits under its original startup key. A later tick rechecks `supervision.launch`, `conversation.start`, and the current evaluation before dispatch. If a mandate is revoked after reservation and Suite confirms the startup never left its owner, Sentinel releases the reservation. If the owner had already started a conversation, Conductor can record that exact start even after revocation. Only the current evaluation may send its first turn. [Payer window setup](https://github.com/Aixand/sentinel/blob/main/docs/guides/provider-limits.md#limit-conversation-starts-by-verified-native-codex-route)

With Sentinel enforcement and `CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS` set, the Suite supervision worker uses its retained ticks to release guarded `after_turn` messages for local managed Codex chats. `conversation.queue_dispatch` sees the exact supervisor authority, queue revision, and paying-account allowance. The private Suite route checks the chat binding and passes the worker's verified quota through to dispatch. The tick retains the next queue check across restart, even when all monitors have paused. Inspect the original supervisor action to see the current queue release state. A revoked item stays held and records `authority_revoked`.

An optional `assignment` records the project or group for a set of explicit watches. To delegate supervision, the root mandate must configure a supervisor launch and a `nesting` policy with `maxDepth` and `maxChildren`. `spawn-child` inherits the launch, assignment, and selected targets from that mandate. A child's evaluations also count toward its ancestor budgets. Parent pause or changed directions revoke descendant evaluations under the previous authority. Child completion, cancellation, and escalation produce retained parent evidence.

Set `allowSteering` and authorize the conversation in `followUpTargets` to enable `steer`. It records the exact active turn and a durable action key before calling Conversation Manager.

Conductor checks the active evaluation again after conversation policy responds
and before dispatching a fresh follow-up, steer, or queue request. A paused
supervisor can still reconcile an action that the owner already accepted.

When Sentinel governs `supervision.workflow_intervention`, Conductor supplies
`context.workflow_intervention_number`. It counts distinct workflow controls
recorded by the same monitor for the exact job and submission key, starting at
one. The count spans evaluations, includes requests the policy denied, and stays
fixed for retries of the same action. A rule can set an upper bound for `hold`,
`release`, or `resume` and apply a separate rule to `cancel`.

Use `context.target_intervention_number` for a shared limit across monitors
in the same supervision state and scope. Each retained action gets a stable,
one-based position when recorded. The count includes denied requests. Workflow
controls share a count for the exact job and submission key. Follow-ups, queued
messages, and steering share a count for the conversation. Suite delegation
cancellation and reassignment share a count across the original assignment and
its replacements. Conductor resolves the lineage from the original delegation
owner and still authorizes the exact assignment and attempt. Work Manager
reassignments share a count for the workspace and work item across replacement
assignments. To block every action above the limit, publish the same limit for
each operation that can act on the target. Sentinel also receives the target
turn, attempt, or expected work version when the owner request supplies one.

To share the count across separate supervision databases, enable
`CONDUCTOR_SENTINEL_SHARED_INTERVENTIONS=1` on each participating host, including
Suite Server when it runs supervision. Configure those hosts to use the same
Sentinel project. Sentinel assigns a stable one-based position in its policy
transaction. The count covers the exact workflow job, conversation, delegation
lineage, or Work Manager workspace and work item. It includes denied
attempts, and retries of the same action reuse its position after restart or
approval. Shared accounting starts when the hosts enable it. Earlier local
action counts stay in their original supervision databases. For projects that
already used Sentinel's shared accounting, new delegation actions count earlier
shared attempts on every retained replacement. Set the flag on each supervision
host after upgrading Sentinel, Conductor, and the Suite bridge.

For a project-wide escalation rule use [Sentinel's repeated intervention example](https://github.com/Aixand/sentinel/blob/main/docs/guides/http.md#review-repeated-supervisor-interventions). Sentinel supplies `context.project_intervention_number` only during shared accounting. A host with local counting alone fails this check. The example requires independent review at position two and stops further attempts. Retry an intervention with the original action key and the same evaluation. A change to the target, active turn or assignment attempt requires a new decision.

With `CONDUCTOR_SENTINEL_MODE=observe`, Sentinel previews the shared
position without allocating it. A concurrent action can change the result
when the same request is evaluated for enforcement.

A definitive Sentinel denial before dispatch settles the supervisor action as
`denied`. Action inspection includes the policy decision, and an exact retry
returns the retained denial. The supervisor can finish its checkpoint using the
evidence it already has. Approval requests and temporary policy failures can be
retried with the original action key while its evaluation can act. Once an
action may have reached its execution owner, Conductor keeps reconciling the
original owner receipt even if a later policy check denies a retry.

Suite and standalone workflow interventions capture the revision of the exact Runner job and
submission before policy evaluation. Sentinel receives that revision and the
identity and sequence of the previous accepted keyed control, when available.
Conductor retains the captured evidence with the action and reuses it after a
lost reply or restart. Runner compares the revision in its control transaction.
If the job, attempt, plan, or control state changes, Runner records a failed
receipt for the stale request. A later control can use the latest evidence with
a new action key. This check works across separate supervision stores that use
the same Runner. It requires a Runner that advertises `job_control_target`.
For a scheduled Suite intervention, Conductor checks the submission key and
job ID on Suite's private Runner route, then uses Workflow Control to record
the schedule that changed the job. This requires Runner's `job_control_lineage`
capability. A later monitor inherits only controls applied by its observed
sequence, including after a restart.

Standalone Workflow Control and scheduled Suite interventions also check
`workflow.intervention_hold`,
`workflow.intervention_release`, `workflow.intervention_cancel`, and
`workflow.intervention_resume`. Conductor rechecks the current evaluation
after this check and before sending the control to Runner.

Standalone supervisors can reassign Work Manager assignments. Configure
`CONDUCTOR_WORK_MANAGER_PYTHON`, `CONDUCTOR_WORK_MANAGER_DATABASE`,
`CONDUCTOR_WORK_MANAGER_WORKSPACE`, and `CONDUCTOR_WORK_MANAGER_ACTOR` in the
supervision host. Use `pnpm supervision work-assignment-grant` or the
`capture_supervision_work_assignment` operator MCP tool with the workspace, work
item, assignment ID, and eligible replacement actor IDs. Add the returned
`grant` to the monitor's `workAssignments` and give the evaluator the current
assignment version and the returned `workVersion`. With supervision read enforcement enabled, the grant lookup
uses `supervision.capture_work_assignment`.

The evaluation MCP exposes `reassign_monitored_work`, and the supervision CLI
accepts `work-reassignment`. `supervision.work_reassignment` can require review
of the exact Work Manager route, Work item and assignment versions, current actor, and
replacement actor. Supply `expectedWorkVersion` to bind the caller's captured
version. The local host captures and retains it before policy evaluation when
the caller omits it. Work Manager compares both versions in its write transaction.
Retry with the same request key after a lost reply to recover the same assignment.
The Work Manager interpreter must provide versioned keyed reassignment and
`get_reassignment_receipt`. Keep `CONDUCTOR_STATE_DIR` shared by the local
Supervision, Work, and automation hosts. A Work execution using the exact
replacement assignment inherits the reassignment's schedule ancestry. A failed
request or a reassignment to the current actor leaves that ancestry intact.

For an embedded Suite supervisor, configure `SUITE_WORK_MANAGER_DATABASE`,
`SUITE_WORK_MANAGER_WORKSPACE`, and `SUITE_WORK_MANAGER_ACTOR` in the Suite
bridge. The bridge captures the exact assignment on the owner route retained
in the monitor's mandate. Conductor pins the Work item version before
`supervision.work_reassignment` evaluates. The bridge passes that version and
the assignment version to Work Manager for validation in the write transaction.
After an uncertain reply, the same request recovers the keyed receipt. Use a
fresh request with the current versions after a version conflict.

When Suite and standalone Work share `CONDUCTOR_STATE_DIR`, the same Work
Manager database, workspace and actor, Work can recover a replacement's
schedule ancestry from the owner's receipt before Suite retries a lost
reply. Only the matching replacement inherits that reassignment's history.

### Require independently accepted Work evidence

Run `pnpm supervision work-verification-target` or call
`capture_supervision_work_verification` with `workspaceId`, `workItemId`,
`definitionRevision`, and `reviewerId`. Set `workVerification` in the mandate
to the returned `verification` and include the returned `watch` in `watches`.
With supervision read enforcement enabled, target capture evaluates
`supervision.capture_work_verification`. Mandate creation exposes the exact
target in Sentinel's `context.work_verification`.

The Suite `create_monitor` tool accepts the same four fields in `workVerification`.
The private bridge binds the Work Manager route and adds the watch. Install a
Work Manager with `get_independent_work_acceptance` for either host.

Completion must cite a current verified acceptance by the named reviewer for
the specified definition and result. The reviewer must differ from the result
reporter. Conductor checks the receipt again when the evaluation completes or
recovers a previously unconfirmed action. A withdrawn or unavailable acceptance
sends the monitor to `needs_input`. Resume it to consider updated evidence. A
mandate that also names `workflowVerification` must satisfy both requirements.

`escalate_monitor` delivers to a linked parent by default. Suite can enable human delivery when creating the monitor with `allowHumanEscalation`. The host captures the workspace's Carrier mailbox identity at creation and uses the same delivery key when reconciling a lost response.

### Standalone Carrier acknowledgment and fallback

Set `CONDUCTOR_SUPERVISION_CARRIER_FILE` to an absolute private configuration file containing `url`, `sender`, `token`, and a `recipients` array of exact Carrier addresses. Use a Carrier that advertises `exact_fallback`. Run `pnpm supervision escalation-targets` to obtain the authorized target objects. In the mandate, set `humanEscalation` to the primary target and `humanEscalationFallback` to an object with a distinct `target` and `acknowledgmentSeconds` from 1 to 86,400.

Submit the escalation from the authorized evaluation using `pnpm supervision escalate-human` or `escalate_supervision_to_human`. Publish Sentinel `supervision.human_escalation` for primary sends and a separate `supervision.human_escalation_fallback` policy for the recipient and exact original message. When fallback requires approval, the `action` view includes the review ID. Supervision recovers that approval from its journal and revalidates the exact fallback against the current policy before sending. If Carrier also enforces Sentinel, configure `carrier.message.send` and `carrier.message.fallback` for the corresponding mailbox and destinations.

The worker derives the deadline from Carrier's stored time and retains its exact acknowledgment or fallback receipt across restarts. Carrier checks the primary acknowledgment and stores the fallback in one transaction. The fallback carries the monitor reference and a request for review with no copy of the primary evidence. Conductor permits one fallback to the configured recipient. The installed Suite human route reports delivery completion, so acknowledgment and fallback are available on the standalone Carrier route described here.

Accepted primary and fallback deliveries have separate `human_delivery` entries in Conductor Operations. A configured primary acknowledgment updates its delivery entry. The entry links to the exact Carrier receipt and retains the schedule ancestry of the original evaluation, even if the monitor is paused or restarted. A `conductor-operation` trigger can use that entry without reading the message body. A schedule already in the delivery's ancestry skips the event with `event_feedback_loop`.

Set `CONDUCTOR_SUPERVISION_CARRIER_CREDENTIAL_REF` to a named reference to require separate authorization before the standalone host sends its Carrier credential. Store the bearer token in the private Carrier configuration file. Publish an enforcing `supervision.carrier_credential_use` policy for the workspace scope, reference, exact Carrier origin and mailbox, and allowed actions. Delivery status and send actions also identify the exact recipient and operation. Sentinel receives these identifiers and an intent digest. Conductor checks the evaluation or fallback authority again after credential authorization and before sending the bearer token and message content to Carrier.
