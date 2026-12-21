# Workflow monitoring and incident response

## Report fresh workflow heartbeats

Upgrade Conductor and Runner before enabling [Sentinel clock protection](https://github.com/Aixand/sentinel/blob/main/docs/operations/clock.md#guard-sentinel-against-clock-changes). Both owners capture the job observation time before querying Sentinel. When the run requests timed heartbeats, the owner sends Unix milliseconds and checks that the receipt echoes the same time. Existing servers continue to receive the original event shape. Keep clocks synchronized and allow for the time needed to read the run and report the observation.

An unsafe Sentinel clock can block a start with HTTP 503. Verify the server's clock before retrying the same submission. For quota checks, refresh the trusted observation if Sentinel returns `quota_observation_expired`. Check the owner's clock if it returns `quota_observation_future`.

## Deliver project monitoring alerts

Set `CONDUCTOR_SENTINEL_MONITORING_CARRIER_URL`, `CONDUCTOR_SENTINEL_MONITORING_CARRIER_CREDENTIALS` and `CONDUCTOR_SENTINEL_MONITORING_CARRIER_RECIPIENT` in the workflow host's environment. Use a Carrier HTTPS or loopback origin, a sending mailbox credential file and the designated operator's mailbox. Enable Sentinel enforcement for the project's worker. From the built Conductor repository, derive its route with the same settings.

```sh
MONITORING_ROUTE=$(node --input-type=module -e '
  import { carrierNoticeRoute } from "./packages/orchestration/workflows/dist/carrier-incident-notices.js";
  console.log(carrierNoticeRoute(process.env, "CONDUCTOR_SENTINEL_MONITORING_CARRIER"));
')
```

[Configure thresholds in Sentinel](https://github.com/Aixand/sentinel/blob/main/docs/operations/monitoring.md#monitor-a-project-and-alert-its-operator) with that route, recipient, scope and actor. A registered service needs `checkMonitoringAlerts`, authorization to evaluate `monitoring.notify` and `reportMonitoringDelivery`. Budget notices keep their own route and authorization.

The host polls every five seconds while background reconciliation is enabled. An embedded host can instead call `control.reconcileMonitoringAlerts(after, limit)` and retain the returned `nextAfter` cursor. Sentinel rechecks the condition before authorization. Carrier receives an exact, keyed message. After an interrupted send the host checks for its receipt first. A resolved alert remains eligible for receipt lookup for 24 hours on the same configured route. It cannot trigger a new send.

## Send project budget threshold notices

Set `CONDUCTOR_SENTINEL_BUDGET_CARRIER_URL`, `CONDUCTOR_SENTINEL_BUDGET_CARRIER_CREDENTIALS`, and `CONDUCTOR_SENTINEL_BUDGET_CARRIER_RECIPIENT` in the workflow host alongside its Sentinel enforcement credentials. The credential file holds the sending mailbox and token. The exact recipient receives historical crossing observations for its project. The workflow host checks for notices independently of Runner availability.

Use the following command in that environment to derive the route for Sentinel's `budget threshold set` command. It prints the route fingerprint.

```sh
NOTICE_ROUTE=$(node --input-type=module -e '
  import { carrierNoticeRoute } from "./packages/orchestration/workflows/dist/carrier-incident-notices.js";
  console.log(carrierNoticeRoute(process.env, "CONDUCTOR_SENTINEL_BUDGET_CARRIER"));
')
```

Configure Sentinel with the same actor, scope, route, and recipient. For rolling spend alerts, `budget.threshold_notify` rules can match `context.period = "rolling"` and the exact `context.window_seconds`. The host authorizes the exact operation and uses the notice ID as the basis of Carrier's message key. Sentinel stores pending reviews and the confirmed receipt. After a lost reply or a host restart, Conductor checks Carrier for the retained message before attempting another send. [Sentinel threshold settings](https://github.com/Aixand/sentinel/blob/main/docs/operations/monitoring.md#notify-a-project-operator-at-budget-thresholds)

## Request a reviewed budget adjustment

Configure the normal `CONDUCTOR_SENTINEL_*` enforcement credentials for the requesting actor, then run the budget commands with JSON on stdin. Use the exact revision returned by `budget-current`. This example adjusts the daily token limit. Budget amounts use decimal strings so large limits retain their precision.

```sh
pnpm operations budget-current <<'JSON'
{"target":{"kind":"daily","metric":"tokens"}}
JSON
pnpm operations budget-propose <<'JSON'
{"change_key":"planning-tokens-01","target":{"kind":"daily","metric":"tokens"},"expected_revision":42,"replacement":{"limit":"120000","mode":"enforce"},"effective_at":"2026-12-15T09:00:00Z","reason":"Apply the reviewed daily token allocation"}
JSON
```

An independent operator reviews the returned approval in Sentinel. Schedule the reviewed request with `pnpm operations budget-schedule` and `{"id":"CHANGE_ID","approval_id":"APPROVAL_ID"}`. The `budget-inspect` command takes `{"id":"CHANGE_ID"}` and returns the retained state, including a stale or blocked outcome when applicable. Use the original `change_key` and inputs after a lost reply. The orchestration MCP exposes the same operations when `CONDUCTOR_MCP_GROUPS` includes `budget-changes`. [Sentinel review setup and limits](https://github.com/Aixand/sentinel/blob/main/docs/operations/budget-reviews.md#require-review-for-budget-changes)

For a rolling limit, pass `{"target":{"kind":"start_rate","scope":"actor","target":"planner","window_seconds":"60"}}` to `budget-current`. Inspect both the exact settings and `default_limit`. Propose `{"limit":"2"}` as the replacement for two starts per minute, or use a null replacement to remove the override. Reuse the target and revision in the proposal. The MCP exposes the same settings and requires the same independent review.

The [capacity examples](https://github.com/Aixand/sentinel/blob/main/docs/operations/budget-reviews.md#review-queue-capacity-and-rolling-starts) also cover rolling provider and workload windows, per-group starts, delegation capacity and both queues. A job queue limit of zero stops new tickets while pending work retains its original deadline. Retry with the original submission key after capacity becomes available.

The operation journal binds one Carrier key and destination to each incident. Reopening the same journal and Carrier route recovers a confirmed message receipt, including when an operator acknowledged the incident after Carrier committed the message. The mailbox receives the incident, run, job, deadline and review time, plus the last heartbeat sequence. An acknowledgment or recovered heartbeat ends further send attempts for that incident.

## Send backup approval notices

Set `CONDUCTOR_SENTINEL_APPROVAL_ESCALATION_CARRIER_URL`, `CONDUCTOR_SENTINEL_APPROVAL_ESCALATION_CARRIER_CREDENTIALS`, and `CONDUCTOR_SENTINEL_APPROVAL_ESCALATION_CARRIER_RECIPIENT` on the workflow host with its Sentinel enforcement credentials. Use an exact Carrier mailbox address and a sender credential file. The host checks for due notices every five seconds independently of Runner.

After building Conductor, derive the route in the workflow host environment from the repository root.

```sh
ESCALATION_ROUTE=$(node --input-type=module -e '
  import { carrierNoticeRoute } from "./packages/orchestration/workflows/dist/carrier-incident-notices.js";
  console.log(carrierNoticeRoute(process.env, "CONDUCTOR_SENTINEL_APPROVAL_ESCALATION_CARRIER"));
')
```

Use that route, the workflow host's scope and actor, and your designated project operator in Sentinel's escalation configuration. Conductor checks the original approval immediately before each fresh send. It uses a stable Carrier message key and verifies the exact receipt after an interrupted send. The notice identifies the project, approval, and deadline. The backup reviews the original request through Sentinel. [Sentinel escalation configuration](https://github.com/Aixand/sentinel/blob/main/docs/guides/python.md#notify-a-backup-reviewer)

Carrier policy applies to the replacement mailbox when you rotate the backup route. The current host picks up eligible notices that are still waiting for a dispatch check. A worker using the same Carrier route can recover an interrupted send after the worker changes. If the mailbox changes after a dispatch check, receipt recovery uses the original Carrier route.

The orchestration MCP authoring group also evaluates publication, retirement, and registry reads when Sentinel is configured. Configure `workflow.definition.publish`, `workflow.definition.retire`, `workflow.definition.list`, and `workflow.definition.read` for that host. [Definition registry policy](../../packages/workflow/definitions/README.md#sentinel-policy-for-publication-and-reads)

## Compensate a failed workflow effect

An operator can request a compensating workflow for a terminal failed project graph chat or native SDK chat. Use the workflow MCP tool `inspect_failed_workflow_chat_effect` with the original submission key, Runner attempt ID, and invocation ID. Pass `operation: "runner.chat.start"` for a native SDK chat. Runner supplies the exact task ID and report digest for acknowledged failures it observed in that attempt. With Sentinel enforcement, grant `workflow.read_failed_chat_effect` for the scoped receipt and configure `workflow.compensate` to require independent review. Runner workflow-read enforcement uses `runner.workflow.failed_chat_effect` for its own receipt release.

`compensate_workflow_chat_effect` binds the receipt, reason, inputs, and an exact published definition in the same scope to a reviewed request. For a native SDK chat set `source.operation` to `"runner.chat.start"`. It submits a separate job through ordinary workflow policy and budget admission on the original Runner route. Repeat the same request key and inputs after an uncertain reply to recover that job by its owner receipt. Inspect the returned workflow reference for the compensation outcome.

For both compensation tools, adapt the [Sentinel example](https://github.com/Aixand/sentinel/blob/main/src/sentinel/examples/workflow-compensate.json) to your project, scope, route and repair definition. The matching `REQUIRE_APPROVAL` rule must set `independent_reviewer` to true. An allow rule alone returns `independent_review_required`. Conductor copies the repair inputs before checking the source receipt and uses that same snapshot at dispatch. Changing the request requires a separate key and review.

To inspect a Carrier refusal, call `inspect_refused_workflow_publication` with the submission key and Runner attempt ID. Pass the graph publication step’s invocation ID, `failure-delivery` for a graph failure notice, or `delivery` for either publication from a native Suite chat workflow. Grant `workflow.read_failed_delivery_effect` for that receipt. Runner workflow-read enforcement uses `runner.workflow.failed_delivery_effect`. Supply the returned publication ID, digest, and Carrier decision ID to `compensate_refused_workflow_publication` along with a pinned definition, reason, and request key. Configure `workflow.compensate` for independent review with `context.failed_effect.operation` set to `carrier.human.deliver`. Add a `guard` to any chat-only rule that reads `context.failed_effect.owner_task_id` or `context.failed_effect.report_digest`, so it applies only to chat evidence. Reuse the same request after a lost reply to recover the compensating job.

The Suite native chat effect host checks the recorded task reports before sending a result or failure notice to its Carrier main inbox. Runner’s `runner.chat.publish` policy can distinguish a failure notice with `context.delivery_is_failure`. Carrier applies its own `carrier.message.send` policy. The generic SDK effect host records the workflow outcome locally.

For graph and native chat workflows, `events` shows any `carrier.message.ack` approval required for an accepted stage report. Runner waits for that acknowledgment before releasing dependent work. If Carrier denies it, Runner retains the report and sets the workflow to `uncertain` with the exact decision reference. Once acknowledgment is authorized, the normal workflow resume control reconciles the original report and applies the current recovery policy.
