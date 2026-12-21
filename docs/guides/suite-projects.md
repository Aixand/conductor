# Aixand Suite project route

Set `SUITE_CONDUCTOR_CLI` on Suite Server to the absolute path of the built `packages/orchestration/conversation/dist/cli.js`. Set `SUITE_CONDUCTOR_NODE` if the server needs an explicit Node.js binary. Set `CONDUCTOR_MANAGER_DESCRIPTOR` and `CONDUCTOR_STATE_DIR` as in the [conversation setup](conversations.md). Suite resolves the working directory from its registered project.

The authenticated Agents WebSocket accepts paired project requests. Set `SUITE_CONDUCTOR_REMOTE_TARGETS` to a JSON object keyed by registered project UUID. Each value contains `deviceId`, `deviceInstanceId`, `profile`, `environmentId`, and `cwd` for an already paired companion. Use the same project and `remote: true` for every command, including operation recovery. For example, discover the configured target with this request.

```json
{"id":"<request UUID>","op":"conductor-conversation","args":{"projectId":"<registered project UUID>","remote":true,"command":{"name":"targets","provider":"codex"}}}
```

## Choose the launch profile

By default the companion opens Codex with the configured profile and read-only permissions. The gateway accepts `targets`, `start`, `send`, `operation`, `inspect`, `events`, `result`, `capabilities`, `interrupt`, and `answer`. With enforcing Sentinel and `CONDUCTOR_SENTINEL_CONVERSATION_ACCESS=1`, use [separate grants](https://github.com/Aixand/sentinel/blob/main/docs/integrations/chat-controls.md#review-background-reads-on-a-paired-project) for `background`, `background-agent`, and `background-process`. Each read checks the original project session on the registered companion. Supported project sessions also accept [queue and queue-dispatch](#queue-a-paired-project-message). The local Python bridge also supports direct project commands with server-resolved launch resources.

For managed instructions or installed skills, include [`projectResources`](https://github.com/Aixand/sentinel/blob/main/docs/integrations/suite-access.md#review-paired-project-instructions-and-skills) on the paired project `start` command. Codex accepts a prompt, installed skills or both. [OpenCode](#paired-opencode-projects) accepts a prompt with the registered model and denies native permission requests. Use Sentinel enforcement, a separate worker and the registered environment ID. The companion resolves the exact revisions in its own stores before approval and checks them again at launch. Reuse the same project, operation ID and selection after approval. The returned `resourceSnapshotRef` must match the original review, including on recovery. A paired project cannot use the local `resources` field.

Set `SUITE_CONDUCTOR_PIN_PROJECT_CODEX_ACCESS=1` on Suite Server with enforcing Sentinel to require [native read-only confirmation](https://github.com/Aixand/sentinel/blob/main/docs/integrations/suite-access.md#pin-paired-suite-projects) for new paired project starts. Use the same command and operation ID after approval. Conductor checks the recorded grant on recovery even if the setting changes. The launch remains unconfirmed until the original companion returns the matching access preset, environment, profile, directory and native reference. Existing conversations keep their original settings.

With enforcing Sentinel, set `CONDUCTOR_SENTINEL_MCP_TOOL_INVENTORY=1` on Suite Server and update the companion and Conversation Manager together. For Codex 0.166.0 project sends, Conductor records `source=suite_connect_project`, the paired device and instance, environment, hashed working directory, and live catalog digest and counts. Suite uses its private stdio relay to read the saved session and dispatch one reviewed send. The companion checks the catalog again at handoff. A newly enrolled session continues to reject plain sends if the flag is later disabled.

## Limit provider starts

Set `CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS` to 1–3600 for quota checks independently of inventory. With enforcement enabled, the paired project route requires evidence for both launch and send. The companion reads the registered profile's cached allowance in its own directory before launch. Refresh stale observations on that device. The retained worker verifies the active account and model again at handoff. A newly enrolled session rejects plain sends and evidence with a longer lifetime than the original limit. If both settings are enabled, the same send must satisfy both checks.

With a Sentinel `budget provider-starts` window, paired project launches count against the same project and verified Codex payer as managed standalone launches and paired Chats. The companion checks the registered profile, environment, directory, and payer before dispatch. The quota proof defaults to a 120-second lifetime when turn quota checks are off. If you receive `provider_start_waiting`, retry the same command and operation ID after capacity becomes available. Use `operation` to recover a lost reply on the original paired device. A lost reply keeps the payer slot reserved until the companion confirms the outcome. If the worker rejected stale quota or exhausted allowance before thread creation, its matching receipt releases the slot. A failure after thread creation cannot release it as unused.

## Meter project turns

For per-turn spending, enable Sentinel enforcement and configure a daily or period token limit for the paying project. Issue a separate meter credential for that project. The following Suite Server example reserves 40 tokens per explicit send. Choose an estimate appropriate to your workload.

```sh
export CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE=40
export CONDUCTOR_SENTINEL_TURN_METER_ACTOR=project-meter
export CONDUCTOR_SENTINEL_TURN_METER_TOKEN="$PROJECT_METER_TOKEN"
```

To require accounting even if a host starts without these settings, run `sentinel budget admission turn-meter PROJECT required` on the Sentinel database after upgrading it with `sentinel init`. The [project requirement](https://github.com/Aixand/sentinel/blob/main/docs/guides/conversation-metering.md#reserve-project-tokens-for-a-managed-conversation-turn) applies to every governed send, steer and queue release in that project. A quota-only route cannot send or release messages while the requirement is enabled. Ensure every participating host can reserve turns first.

Each immediate paired Codex send or after-turn release reserves the configured estimate against the same project headroom as other metered work. The companion binds the send to the retained native Codex thread. The bridge checks pending receipts in batches after sends, queue releases and at startup. Reads and interrupts can proceed while the meter catches up. If a send returns `budget_usage_exhausted`, retry with the original operation ID when capacity becomes available. An ambiguous receipt or a missing native usage delta keeps its reservation. Once enrolled, the companion rejects unmetered sends on that session.

For automatic continuations on a metered paired Codex project, leave Suite Server running with access to the original companion, project route and payer credentials. The bridge scans settled sends and after-turn releases separately from outstanding reservations. Connect verifies the original profile, workspace, session, send receipt and native token delta. For a queued send, Conductor also compares the retained queue ID, revision, delivery operation and admission decision with Sentinel’s original reservation. Upgrade Conductor and the companion’s Connect service together. If queue evidence is missing or inconsistent, the continuation waits for a later scan. Each continuation is accounted for after execution and can put the project over budget before the next admission.

For a projected cost hold, also set `CONDUCTOR_SENTINEL_TURN_COST_ESTIMATE` and `CONDUCTOR_SENTINEL_TURN_COST_CURRENCY` with a matching Sentinel cost budget. The designated meter must report the finalized charge separately. Quota and catalog checks remain independent.

To [enroll a paired project conversation](../reference/chat-metering.md#require-a-payer-enrollment), set `CONDUCTOR_SENTINEL_TURN_PAYER_REQUIRED=1` on Suite Server and configure `AIXAND_CONNECT_SENTINEL_PROJECT_PAYER_CONFIG` on the companion. Grant the project owner ID and enroll the idle thread using the private CLI with `--project PROJECT_UUID --conversation CONVERSATION_ID`. The operator can list pending forecasts for that exact conversation and payer revision with `estimates`. For an automatic queue release, `operation` reports the waiting state. Use the private `estimates` command to fetch the forecast. Returning to a former payer requires a new forecast from the next queue scan. On upgrade to conversation journal version 25, that scan also refreshes older queue forecasts without changing the dispatch key. The companion checks the payer revision and reservation again before the native send. A [reviewed transfer](../reference/chat-metering.md#transfer-an-enrolled-payer) changes the payer for future sends on one conversation. The original grant, device, workspace and sibling conversations stay in place. The private bridge verifies the destination meter and new revision. If confirmation is lost, replay the same apply command before sending again.

When a mutation returns `policy_approval_required`, obtain independent review of `recovery.sentinel.approvalId`. Retry with a new WebSocket request UUID, the original command and operation ID, and the approved ID in `args.approvalId`. A changed prompt or catalog needs fresh review. With `CONDUCTOR_SENTINEL_CONVERSATION_ACCESS=1`, use the same approval field when retrying a reviewed read. Keep the original query, including the turn ID or event cursor. If the reply is uncertain, inspect `{"name":"operation","operationId":"<original ID>"}` before submitting further work.

## Paired OpenCode projects

Add `"provider":"opencode"` and an explicit reviewed `"model":"openrouter/openai/gpt-4o"` to the registered remote target. Configure enforcing Sentinel and `CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS` (1–3600) on Suite Server. Set `AIXAND_CONNECT_MANAGED_OPENCODE=1` and allow the project root on the companion. The server selects the device, profile and directory. Use the registered environment and exact model in the start command.

```json
{"name":"start","operationId":"project-1","provider":"opencode","environmentId":"<registered environment>","model":"openrouter/openai/gpt-4o"}
```

The companion uses a single prepared session for the key check and startup. Native permission requests are denied. [Key cap policies](https://github.com/Aixand/sentinel/blob/main/docs/integrations/opencode.md#limit-paired-opencode-project-starts-and-sends) can gate launches and immediate sends. The provider start window is shared with other managed routes on the same project and key. Retry `provider_start_waiting` with the same operation ID. Recover an uncertain launch with `operation` on the original device. A proven refusal before session creation releases the reservation.

The OpenCode project route runs independently of Chat flags and excludes Codex turn metering and payer enrollment. Run OpenCode in an isolated workspace if you need filesystem isolation.

## Steer an active paired Codex turn

Enable [project turn spending](#meter-project-turns) before starting the session. Upgrade the Connect companion and Suite Server. Check for `project_steering_version: 1` and `operations.steer.supported: true` in `capabilities`. The registered project must still own the active metered turn.

Send this command through the same paired project gateway. Supply the turn ID from the accepted send or queue release and a fresh operation ID for this guidance.

```json
{"name":"steer","operationId":"guide-1","conversationId":"<conversation UUID>","turnId":"<active turn ID>","text":"Include the failing assertion in the report."}
```

[Sentinel can require review](https://github.com/Aixand/sentinel/blob/main/docs/guides/messages.md#review-steering-on-a-paired-project). After approval, retry the unchanged command with `args.approvalId` and a new request UUID. Each delivery requires a supplemental reservation against the original funding. If the project requires attested estimates, use the payer's `estimates` command to obtain the separate `conversation.steer` subject and attest it before retrying. If the reply is lost, use `{"name":"operation","operationId":"guide-1"}`. A completed receipt confirms that the worker handed the input to Codex. The model may finish before using that input.

## Close an idle standalone Codex session

On a dedicated or shared managed worker, check that `operations.close_session` reports `supported: true` and `thread_unload_version: 1`. Grant `conversation.close` under the standalone policy. The paired project example matches only requests from Connect.

Call `close_conversation` with the conversation ID and a new operation ID. Once approved, an `accepted` receipt means Codex has acknowledged unsubscription. Use `wait_for_execution_operation` or `inspect_execution_operation` with the original operation ID, including after a Conductor restart. If the wait times out, inspect again. Only `completed` confirms the thread unloaded. The same idle checks described below apply.

In shared mode, the [gateway](https://github.com/Aixand/manager-suite/blob/main/conversation-manager/docs/codex-server-sharing.md#ownership-and-isolation) verifies exclusive ownership before dispatch. A turn on another known thread can continue. Unconfirmed closure blocks process-wide maintenance. After closure, repeat the [impact preview](../reference/shared-processes.md#reload-mcp-on-a-managed-shared-codex-process) from a surviving session and collect new approvals for the current members. Closing a fork leaves its parent eligible for maintenance.

## Close an idle paired Codex session

Use a fixed project profile with a dedicated managed Codex app-server (0.166.0 or later). Check for `project_close_version: 2` and for `supported: true` and `thread_unload_version: 1` under `operations.close_session`. The paired project route uses separate workers. Shared mode is available on the standalone route above.

Grant `conversation.close` separately and use the [Sentinel review example](https://github.com/Aixand/sentinel/blob/main/examples/paired-project-close.json). Send this command through the paired project gateway. After approval, submit the same command with `args.approvalId` on a fresh request.

```json
{"name":"close","operationId":"close-1","conversationId":"<conversation UUID>"}
```

Finish outstanding turns, requests, queued deliveries, settings changes and background commands first. Pause or complete active goals, disable remote control and resolve any unbound loaded threads. A busy refusal requires a new operation after that work settles.

An `accepted` receipt means the worker has unsubscribed. The worker blocks new work on this session while waiting for the matching unload notification and checking the loaded thread list. With `conversation.inspect_operation`, poll `{"name":"operation","operationId":"close-1"}` until `completed`. Use the same lookup after a lost reply. If evidence is missing or contradictory, treat closure as unconfirmed. Other sessions remain available. Final results and usage records survive closure, and billing settles independently.

## Close an idle paired OpenCode session

Use the paired project gateway when `capabilities` reports both `project_close_version: 1` and `operations.close_session.supported: true`. This requires a current Connect companion and Conversation Manager worker. Grant `conversation.close` separately. The [Sentinel example](https://github.com/Aixand/sentinel/blob/main/examples/paired-project-close.json) requires independent review.

```json
{"name":"close","operationId":"close-1","conversationId":"<conversation UUID>"}
```

After approval, resubmit the same command with `args.approvalId` on a fresh gateway request. A busy session must finish its outstanding work before a new close request. Interrupting an active turn requires its own permission. After a lost response, inspect `{"name":"operation","operationId":"close-1"}`. Only a matching worker receipt with `closed: true` confirms completion.

Closing releases this session's live binding. Other sessions can still use the worker. Final results remain available under their own read policy. Closing a session does not refund previous usage or reset the provider start window.

## Interrupt a paired project turn

Upgrade Suite Server and the Connect companion together. On a paired Codex or managed OpenRouter project, check that `capabilities` reports `project_interrupt_version: 1` and `operations.cancel.supported: true`. Send this command in `args.command` through the project gateway. Use the turn ID from the active send and a fresh operation ID.

```json
{"name":"interrupt","operationId":"stop-1","conversationId":"<conversation UUID>","turnId":"<active turn ID>"}
```

Grant `conversation.interrupt` separately from send access. If [Sentinel requires approval](https://github.com/Aixand/sentinel/blob/main/docs/guides/messages.md#review-an-interrupt-on-a-paired-project), resubmit the unchanged command with `args.approvalId` and a new request UUID after approval. A stale turn cannot interrupt its successor.

After an `accepted` response or a lost reply, inspect the original operation on the same paired project.

```json
{"name":"operation","operationId":"stop-1"}
```

An accepted request can still lose a race with normal completion. The interrupt becomes `completed` only when the worker confirms cancellation of that turn. If the turn ended normally, the interrupt fails. Inspection never sends another interrupt. The Codex meter settles usage separately from the cancellation request.

## Queue a paired project message

For Codex, enable [enforcing Sentinel and provider quota checks](#aixand-suite-project-route) before starting the conversation. Add per-turn spending before launch when you need token or cost reservations. Upgrade Sentinel, Conductor, Suite Server, the Connect companion and Conversation Manager together. Check that `capabilities` reports `project_queue_version: 1` and supports `after_turn`. OpenCode uses the key cap settings above.

To queue a follow-up while a turn is running, send the first command below through the same project gateway. By default, send the second command after the turn finishes, using a distinct operation ID. Use the enqueue operation ID as `queueOperationId`.

```json
{"name":"queue","operationId":"followup-1","conversationId":"<conversation UUID>","turnId":"<active turn ID>","mode":"after_turn","text":"Summarize the changes."}
```

```json
{"name":"queue-dispatch","operationId":"release-1","conversationId":"<conversation UUID>","queueOperationId":"followup-1"}
```

Grant `conversation.queue` and `conversation.queue_dispatch` separately. Conductor checks the retained message revision and current quota or key cap at release. The companion checks the observed model again before accepting a new turn. The [queued model rule](https://github.com/Aixand/sentinel/blob/main/docs/guides/messages.md#require-a-specific-model-for-queued-turns) can require a particular selection. If tool inventory checks are enabled, keep them enabled through release. Recover either lost reply with `operation` and the original operation ID.

For automatic delivery, set `SUITE_CONDUCTOR_PROJECT_AUTO_RELEASE=1` on Suite Server, restart it and include `"autoRelease":true` in the first command. Omit the second command. The worker only picks up messages enrolled at enqueue on that paired project route. Older and manual messages stay manual. Both policy evaluations include `context.project_auto_release` for the automatic path. Inspect `queueRelease` on the original enqueue operation for progress. When its state is `review`, resolve `approvalId` in Sentinel. The worker checks the decision and the current revision on its next pass.

Every after-turn release requires fresh quota evidence and any required tool inventory. If the active turn is still running, wait for it to finish and retry the same release. A Codex project using quota checks alone does not reserve tokens or cost. A metered Codex project reserves the estimate at release. Removing its meter or changing the payer configuration cannot convert it into a queue that uses quota checks alone. An enrolled payer must still authorize the exact queue item, revision and policy decision. Settlement requires the native thread, turn and delivery receipt to agree. A missing or changed receipt keeps the reservation open.

For [queued guidance](https://github.com/Aixand/sentinel/blob/main/docs/guides/messages.md#review-paired-project-guidance-after-tools-finish), enable per-turn spending and quota checks on a Codex project before launch. Check for `project_guidance_version: 1` in `capabilities`. Send this command while a tool is active.

```json
{"name":"queue","operationId":"guide-1","conversationId":"<conversation UUID>","turnId":"<active turn ID>","mode":"next_tool_completion","text":"Check the test result before continuing."}
```

Use `queue-dispatch` with `queueOperationId` set to `guide-1` and a new operation ID. If the result is `queue_waiting_tools`, wait for the captured tools to finish. Retry the release on the same active turn. A companion checks the tool digest and original metered attempt before steering. A finished turn cannot receive the guidance. Automatic release applies only to `after_turn`.

## Review a pending reply

Configure the [Sentinel response policy](https://github.com/Aixand/sentinel/blob/main/docs/integrations/chat-controls.md#review-pending-conversation-replies) for the responding actor. With Sentinel enforcing, Conductor asks the retained Manager or Connect owner to validate the pending request and the proposed reply. Set `CONDUCTOR_SENTINEL_RESPONSE_MAX_AGE_SECONDS=300` to bound review and delivery to five minutes from the original worker request. An enforcing route requires an updated worker. A configured deadline requires enforcement.

Use the exact pending request ID and the response schema returned by the owner. For example, to decline a Codex command permission request that offers `decline`, supply the following input.

```sh
printf '%s\n' '{"operationId":"decline-1","conversationId":"<conversation>","requestId":"<pending request>","response":{"native_result":{"decision":"decline"}}}' | pnpm --silent conversation answer
```

For an approved CLI retry, supply `CONDUCTOR_SENTINEL_APPROVAL_OPERATION=decline-1` and `CONDUCTOR_SENTINEL_APPROVAL_ID` with the review ID. Repeat the original input. Suite Chat retains its review across bridge restarts. The paired project API accepts the approval ID alongside the original command. A completed retry returns the retained receipt. Reopen the Chat to check the current request if the owner reports a conflict or expiry.

For Codex command requests, the [background process policy](https://github.com/Aixand/sentinel/blob/main/docs/integrations/chat-controls.md#check-background-processes-before-approving-a-codex-command) checks the worker’s current terminal count. Conversation Manager verifies the same roster at delivery. The example allows a one-time command grant only when there are no running background terminals. Declining a request needs no terminal lookup.

## Cancel an unanswered turn

Set `CONDUCTOR_SENTINEL_CANCEL_UNANSWERED_SECONDS=300` with Sentinel enforcement to request a five-minute worker timer for each new question or permission on a managed Codex, Claude SDK, Copilot SDK or Antigravity SDK turn. OpenCode 2.2.5 supports permissions and questions tied to running tools on managed sends and built-in `/review`, `/init` and `/compact` turns. Protected `/review` and `/init` require an idle private session, an empty inbox and an unmodified built-in command. Managed Antigravity ACP supports permissions. Copilot model confirmations use the [settings decision](../reference/queue.md#review-copilot-model-confirmations) and have their own timer. The [request wait policy](https://github.com/Aixand/sentinel/blob/main/docs/integrations/chat-controls.md#cancel-an-unanswered-managed-codex-turn) can deny missing or excessive waits. The turn decision and timeout travel together. An earlier response deadline still limits delivery.

The same setting covers the first prompt on a managed Codex or OpenCode assignment, including a group member, a replacement or a captured Suite conversation task. Use the [delegation policy](https://github.com/Aixand/sentinel/blob/main/src/sentinel/examples/delegation-request-wait.json) for `delegation.assign` and a separately named copy for `delegation.reassign`. A funded worker must present its own decision and the approved duration at launch and prompt delivery. Expiry interrupts that turn and preserves its usage. Close the assignment before requesting a replacement. Terminal assignments have no conversation timer.

This requires a worker that advertises `request_wait` for sends or finite commands. After-turn messages require a bounded queue, quota guard or inventory check so the dispatch decision can reach the worker. Tool-completion guidance modifies an existing turn. It cannot arm a new timer. Inspect the original turn result and cancellation receipt after expiry, including when the client has disconnected.

## Review managed launch resources

With Sentinel enforcement enabled, a conversation start that selects `resources.instructions` or a nonempty `resources.skills` requires the owner's `inspect_conversation_launch_resources` capability. Use a matching Suite broker. Conductor compares its resolved prompt and ordered skill selection with the request and sends `context.managed_resources` to Sentinel. The broker repeats capture before dispatch and rejects a changed snapshot. An unavailable inspector stops launch.

Select managed instructions by absolute store path, publisher, package and prompt. An optional revision pins the package. Each standalone skill descriptor contains the name, export directory, complete manifest and digest. A managed Codex worker checks native discovery and file contents again before use. Suite Chat uses its retained selection and checks installed Skill Manager revisions. Prompt text, input values, manifest contents and local paths stay with the owners.
