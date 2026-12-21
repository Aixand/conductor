# Automation and scheduling

A schedule connects a timer or event to an authorized target. Each occurrence records a dispatch attempt and its outcome.

Set `CONDUCTOR_STATE_DIR` to a private absolute directory and `CONDUCTOR_AUTOMATION_SCOPE` to the scope for this scheduler. Start `pnpm --silent automation serve` to poll triggers and dispatch occurrences. Run `pnpm --silent automation tick` for a single pass. Configure the [conversation host](conversations.md) or [Runner](workflows.md) for the chosen target. Scheduled workflow runs require the definition registry and IR CLI. Supervision consumes admitted wakes when its regular worker runs.

## Create an hourly schedule

Configure an approved conversation environment before creating this schedule. Replace both `<environment_id>` placeholders with its ID. A running worker can launch an agent and incur provider charges.

Pass JSON on stdin to `create`, `revise`, `inspect`, `list`, `enable`, `disable`, and `cancel`. For example, schedule a managed conversation to start every hour in an approved environment.

```sh
printf '%s\n' '{"key":"hourly-agent","timing":{"intervalSeconds":3600},"target":{"kind":"conversation","reference":"<environment_id>","input":{"provider":"codex","environmentId":"<environment_id>","cwd":"."}}}' \
  | pnpm --silent automation create
```

Keep the returned schedule ID and revision. Use `inspect` with `{"id":"<schedule_id>"}` for occurrence history and downstream receipts. Use `{"id":"<schedule_id>","expectedRevision":1}` with `disable` to stop new admissions from that revision. Cancel previously admitted operations through their recorded owner. Set `CONDUCTOR_AUTOMATION_TARGET_LIMITS` to a JSON object such as `{"workflow":4,"conversation":2}` to share a concurrency cap across schedules in the same scope and owner route. Use the same limits on every worker for that scope.

## Review changes to a schedule

Use Sentinel's [schedule revision policy](https://github.com/Aixand/sentinel/blob/main/src/sentinel/examples/automation-revise.json) to let a project editor narrow an event rule and require an independent reviewer for changes that could broaden it. Configure the project and editor in the policy. Conductor compares the proposed schedule with its stored revision after binding routes. These facts appear in both policy context and approval parameters.

- `target_changed` includes changes to the target kind, route, reference or normalized input. `target_digest` covers that complete binding. For a published workflow, `workflow_digest` identifies the exact definition. A revision includes the previous digests. Dispatch policy receives both current digests.
- `trigger_may_expand` covers a new or replaced timer, a change to an existing active window, a new event source, or a change that drops any previous condition. Keeping the same source and adding conditions can only narrow the match set. Reordering conditions keeps the match set intact. A changed condition value requires review even when the number of conditions stays the same.
- `concurrency_increased` compares the proposed limit with the saved one. `safeguards_changed` covers explicit edits to suspension settings or admission timeouts. It also covers any revision of a schedule with a failure threshold or incident suspension, since a new revision starts a new failure count and changes which incidents qualify.

The source and filter digests identify changes without copying private input values into approvals. Verify the details against the original schedule and the proposed edit. A pending approval from an earlier host may require fresh review after upgrading.

## Handle missed deadlines

Set `activeWindow` on `create` or `revise` to restrict fresh dispatch to daily local hours. For example, `{"timeZone":"Asia/Manila","start":"09:00","end":"17:00"}` includes 09:00 and excludes 17:00. A start later than the end spans midnight. Both copies of a repeated hour are eligible if they fall within the window. An hour omitted by daylight saving has no eligible instants. An occurrence reaching dispatch outside its window is skipped with `schedule_window_closed`. Accepted work keeps its receipt. Set `activeWindow` to `null` on `revise` to clear the window. Sentinel policies can read the configured values under `context.active_window`.

Set `timing.missed` to choose how a timer handles overdue deadlines after a restart or delayed poll.

- `{"mode":"coalesce"}` combines overdue deadlines into one occurrence. Existing schedules and schedules that omit `missed` use this behavior.
- `{"mode":"skip","graceSeconds":30}` keeps the latest due deadline only when the scheduler observes it within the grace period. The default grace period is 30 seconds.
- `{"mode":"replay","limit":3}` keeps the newest overdue deadlines up to the configured limit, counting timer occurrences that are pending, dispatching, or uncertain toward that limit. The scheduler admits each retained occurrence separately.

Skipped deadlines are summarized in occurrence history with their count and due-time range. Retained occurrences use their original keys on retry. Sentinel evaluates each dispatch under current policy and includes `context.missed_occurrences` for an explicitly configured mode. When revising a timer, include `missed` in the replacement timing to retain its policy.

## Limit concurrent work and admission time

Set `admissionTimeoutSeconds` on a schedule to bound the wait for first owner acceptance. Each timer or event occurrence keeps its deadline from the time Conductor records it. For example, `120` allows up to two minutes to obtain quota, budget, review, and owner acceptance. A deadline closes unsubmitted work with `admission_expired` after Conductor reconciles the owner. Accepted receipts remain recoverable. Sentinel caps automation dispatch and workflow submission reviews, Conductor-owned workflow queue tickets, budget approvals, and unstarted reservations at that deadline, including while Conductor is offline. Runner-owned budget queues follow their own policy after Runner accepts a job. `revise` accepts `null` to clear the timeout for new occurrences.

Set a shared project limit with `sentinel budget automation-capacity set PROJECT --maximum COUNT --reason REASON`. Conductor reserves one slot per authorized occurrence across scheduler scopes and target routes. A full project leaves new occurrences pending with `automation_capacity_waiting` alongside the per-schedule and per-route limits. Owner settlement or confirmed closure releases the slot, and the scheduler retries an interrupted release after restart. [Sentinel automation capacity](https://github.com/Aixand/sentinel/blob/main/docs/operations/monitoring.md#limit-concurrent-automation-across-a-project)

## Suspend on failure or incident

Set `failureThreshold` on a schedule to suspend it after that many consecutive confirmed owner failures on its current revision. Confirmed success resets the streak. Pre-dispatch policy denials and uncertain replies leave it unchanged. Settlement is counted in the order the scheduler confirms outcomes. Suspension increments the revision, skips pending occurrences, and keeps accepted or uncertain work eligible for owner receipt reconciliation. `inspect` returns the suspension reason and the triggering occurrence. Use `enable` with the current revision to resume and reset the streak. Set `failureThreshold` to `null` on `revise` to remove the limit. A suspended schedule still requires re-enablement.

Set `suspendOnIncident` to `heartbeat_missing`, `run_deadline_exceeded`, or `run_usage_exceeded` for a workflow schedule with Sentinel run budgets or a Work schedule that dispatches budgeted Runner workflows. Conductor checks the exact accepted job and its retained Sentinel run. Publish an `automation.suspend` policy for the verified incident. An independent review binds the schedule revision to the incident and survives restart. Conductor checks the evidence again immediately before suspending the schedule. For verified cost overruns, the run budget receipt supplies `authorized_cost`, `observed_cost`, and `cost_currency`. A policy can guard cost conditions by `incident_kind` so heartbeat and deadline rules receive their own evidence.

For a Work wake, policy also receives `work_attempt_id`, `work_item_id`, `runner_job_id`, and `execution_route`. When a verified incident suspends a partially accepted budget-guarded wake, Conductor closes staged handoffs after their owners confirm those executions were unsubmitted. It continues to reconcile accepted Work executions, and it retries interrupted cleanup after restart. `revise` accepts `null` to remove incident suspension. `automation.enable` controls re-enablement.

If the owner confirms that an incident cleared or its evidence changed, Conductor closes the previous suspension review. It also closes reviews for settled occurrences and schedule revisions that are no longer current. An unavailable owner leaves a pending review intact. The scheduler retries a lost closure response after restart. A new observation of an incident that already cleared requires a fresh review.

## Pause at a budget threshold

Set `suspendOnBudget` on a schedule to pause new dispatch when measured project usage reaches a percentage of a Sentinel budget. For example, `{"metric":"cost","period":"month","percent":85}` uses finalized monthly spending. The metric can be `runtime`, `tokens`, or `cost`. Choose a UTC `day`, `week`, `month`, or a registered `billing` period for cost. The scheduler binds the threshold to its Sentinel authority at creation and checks it during `automation.dispatch`. A missing budget keeps the occurrence pending.

Use `{"metric":"cost","period":"rolling","window_seconds":900,"percent":20}` to pause a schedule when finalized project charges accepted in the last 15 minutes reach 20 percent of the daily cost budget. Re-enablement still goes through `automation.enable` after the burst clears.

For scheduled workflows, Conductor rechecks the Sentinel decision just before submitting to native Runner, after workflow preparation and run budget negotiation. If usage reaches the threshold during preparation, the scheduler pauses the schedule and asks Runner to seal the unused submission key before releasing the staged reservation. Cleanup resumes after a restart. When Runner already accepted the key, Conductor reconciles the existing job receipt.

For scheduled conversations, the final check runs after any required provider start reservation and before the conversation owner starts the thread. Conductor reconciles the exact owner receipt before releasing an unused provider slot. A lost seal reply leaves cleanup available after restart.

Scheduled supervision wakes recheck the budget after wake policy authorization and before committing the monitor wake. A blocked occurrence leaves the monitor without a new wake or evaluation.

Scheduled Work wakes recheck the budget before retaining their selection and again at each execution owner's handoff. The dispatcher records when a selection needs a fresh scheduler decision, so background polling after restart can recover accepted executions while unsubmitted work waits for the scheduler. If usage crosses the threshold midway through a selection, accepted executions keep their receipts and Conductor reconciles the remaining reservations with their owners.

The CLI and orchestration MCP accept `suspendOnBudget` on create and revise. The schedule's `lastSuspension` retains the verified measurement, budget window, occurrence, and Sentinel decision. Accepted owner work remains eligible for reconciliation. Re-enable through `automation.enable` after current usage is below the threshold or the window has rolled over to one with headroom. An authorized revision with `suspendOnBudget: null` removes the guard.

## Receive authenticated webhooks

For authenticated webhook triggers, configure `CONDUCTOR_WEBHOOK_CHANNELS_FILE` for both the scheduler and the optional `pnpm --silent automation serve-webhooks` listener. To let a schedule wake an approved Work Manager policy, register the policy with `pnpm work schedule-dispatch` and `onAutomation: true`, then use its policy key as the `work` target reference.

Replace a webhook channel's key to rotate it, or remove its entry to revoke it. Both processes read the current file as they handle work. The scheduler checks the original delivery credential again before dispatch and records `event_source_revoked` for skipped occurrences. A duplicate event signed with a replacement key keeps the original receipt and credential. Send a new event ID for new work. Older deliveries that predate credential binding require a new event as well. Work already accepted by its owner keeps its original receipt. If Conductor still holds an unsubmitted workflow in the Sentinel budget queue, the scheduler withdraws that ticket.

Webhook-scheduled conversations keep their scheduled provider admission rules. If a verified provider start already holds a payer slot when the webhook is revoked, the conversation owner confirms the original startup or durably refuses that exact start key before Conductor settles the slot. The occurrence stays pending reconciliation while Sentinel is unavailable.

Supervision checks the trigger again inside the transaction that records a monitor wake. Work dispatch checks it after reading actionable items and before saving the selection. Its ordinary Work Manager polling loop leaves unaccepted webhook wakes with their original automation occurrence. An accepted wake or selection keeps its receipt after the webhook is revoked.

## Subscribe to operation and workflow events

With `CONDUCTOR_SENTINEL_OPERATION_ACCESS=1`, the `conductor-operation` trigger requires an `operations.events` grant for each lifecycle page it reads. Before handing an occurrence to its owner, the scheduler rechecks the grant for the exact captured event as well as the separate `automation.dispatch` policy. A revoked read grant skips the unaccepted occurrence with `event_source_revoked`. The scheduler can still reconcile receipts the owner already accepted.

The `workflow-settlement` trigger reopens the pinned job and checks that it still matches the captured settlement before dispatch. With `RUNNER_SENTINEL_WORKFLOW_ACCESS=1`, Runner evaluates `runner.workflow.lookup` when the scheduler captures the event and when it checks that settlement again. Revoking the lookup grant skips the unaccepted occurrence. Use a workflow state condition such as `completed` with protected Runner reads, which withhold the result payload from lookup responses.

Workflow settlement and operation triggers carry the recorded schedule ancestry of workflows, Work dispatches, and automation occurrences. A schedule skips an event with `event_feedback_loop` when its own ID already appears in the ancestry or the chain has reached 16 schedules. Conductor assigns `conductor.automation` workflow metadata from its scheduler authority.

## Watch conversation and delegation events

With `CONDUCTOR_SENTINEL_CONVERSATION_ACCESS=1`, the `conversation-receipt` trigger requires `conversation.inspect_operation` when it captures the receipt and checks it again before dispatch. The check binds the source to the original conversation route and owner operation, including receipts whose recorded status has since advanced. Revoking the read grant skips the unaccepted occurrence with `event_source_revoked`.

With `CONDUCTOR_SENTINEL_DELEGATION_ACCESS=1`, the `delegation-report` trigger requires `delegation.read_report` when reading its source. The scheduler checks that the report still belongs to the pinned route and assignment attempt and has the captured Carrier message ID before dispatch. Revoking the read grant skips the unaccepted occurrence with `event_source_revoked`.

Conductor rechecks these event source grants after the target prepares a workflow submission, provider start, monitor wake, or Work selection. Budget-guarded Work also rechecks the source before each new execution handoff. If the source cannot be verified, Conductor retries the same occurrence. A confirmed revocation closes unused admission reviews and reservations as their owners confirm they were unused. Accepted receipts remain available for reconciliation.

Scheduled conversation starts and Work Manager delegations record their automation ancestry before the owner handoff. Their receipt and report triggers carry that ancestry through restart. Conductor can restore a missing origin when an older conversation startup receipt still matches the original scheduled request.

## Dispatch a supervised action

A scheduled supervision wake records its ancestry on the pending observation. The next evaluation combines the ancestry of its observations with any ancestry from the monitor's creation. Supervised conversation operations, local Runner launches, and the corresponding monitor lifecycle events carry that ancestry. An operator pause, resume, or revision resets the evaluation-specific ancestry.

Scheduled evaluations that control an existing standalone workflow require a Runner that advertises `job_control_lineage`. Runner records whether the exact control changed the job. Conductor carries the schedule ancestry of applied controls into job observations, workflow settlements, and operation events. It can recover that ancestry from the original owner receipt after a lost reply. A no-op leaves the job's recorded ancestry intact.

Guarded delivery of a supervised follow-up keeps the schedule ancestry of the exact enqueue. A monitor watching that queue item can carry the same ancestry into its next evaluation. An older dispatch receipt can recover the ancestry when its retained intent identifies the original enqueue.

With a local Manager descriptor, a mandate can grant `assign`, `cancel`, or `reassign` through `delegationActions`. The standalone evaluation MCP exposes `manage_supervision_delegation`, and the supervision CLI accepts `delegation-action`. New helpers use the supervisor's retained conversation launch. Cancellation and replacement require the exact watched attempt and parent. A replacement carries the ancestry of the evaluation and its predecessor into its accepted Carrier report.

Guarded delegation uses a separate owner operation key for Sentinel review. A cancelled delegation carries the cancellation's schedule ancestry into monitor observations and lifecycle events when the owner confirms that exact cancellation caused the terminal state.

When both Supervision and the standalone delegation owner require review, Conductor retains each approval with its original Sentinel authority and request. After restart it revalidates both approvals before the owner handoff. A review from a changed policy or changed evidence requires a new decision.
