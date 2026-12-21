# Select a provider and recover a session

Structured `conversation.start` can use owner-verified included quota for managed Codex workers on the standalone Manager, Suite Chat, and Suite supervision routes. Refresh the selected Agent Manager budget. When a caller omits the model, the owner can use a retained environment model, resolve the effective Codex configuration for the workspace, or verify a unique default from the native model catalog. Policy receives the resolved `context.model`. For provider-read defaults, `context.quota_model_source` is `workspace_config` or `provider_default`. Guard comparisons on that field with `exists` when a policy also accepts explicit models.

Require `context.quota_evidence_source` to equal `managed_conversation_launch` when policy needs the owner to recheck the evidence. Account-only cache facts from older routes use `cached_observation`. Agent Manager checks the pinned observation and model before spawning the worker. Conversation Manager checks the live default, workspace route, paying account, and allowance before creating the native conversation with the approved model. Changing the observation or the live route can produce `quota_evidence_changed`. An existing receipt stays available after a quota change.

## Try another environment

For direct local starts on a separate managed Codex worker, set `CONDUCTOR_CONVERSATION_START_FALLBACKS` to a JSON array containing the primary environment and model followed by one to four alternatives. Set `CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS` and use an enforcing Sentinel credential. A start with the exact primary environment and explicit model opts into that list.

```sh
export CONDUCTOR_CONVERSATION_START_FALLBACKS='[
  {"environmentId":"primary-environment","model":"primary-model"},
  {"environmentId":"backup-environment","model":"backup-model"}
]'
```

Conductor advances in order only when the Manager reports exact, fresh exhaustion of included allowance before dispatch. Sentinel evaluates `conversation.start` for the resolved target, model, workspace, route, and quota. Rules can guard `context.startup_fallback`, `context.startup_primary_environment_id`, `context.startup_fallback_position`, and `context.startup_cost_basis` (`included_allowance`). A policy denial, pending review, or unavailable quota evidence stops selection. After dispatch, the original operation key recovers the selected environment, model and owner receipt, including after an unconfirmed reply.

For managed OpenCode starts, specify `provider` on every entry in the same setting. Entries without a provider keep the Codex behavior above. Conductor rejects a change in provider or cost basis unless you explicitly enable review for that entry.

```sh
export CONDUCTOR_CONVERSATION_START_FALLBACKS='[
  {"provider":"opencode","environmentId":"primary-environment","model":"openrouter/openai/gpt-4o"},
  {"provider":"opencode","environmentId":"backup-environment","model":"openrouter/openai/gpt-4o-mini"}
]'
```

For a paid list, enable the [purchased credit reader](https://github.com/Aixand/sentinel/blob/main/docs/integrations/opencode.md#require-purchased-credits-for-opencode-launches) and use the [reviewed backup policy](https://github.com/Aixand/sentinel/blob/main/examples/openrouter-start-fallback.json). For a free list, select explicit `:free` models or `openrouter/openrouter/free` and require the daily request counter. These lists expose `openrouter_purchased_credits` and `openrouter_free_requests` respectively as `context.startup_cost_basis`. Both require a measured finite key cap.

When a provider start window applies, Sentinel checks the project budget again as it reserves the backup. A `provider_start_waiting` response identifies whether the project budget or the rolling start limit blocked the launch. Restore the required headroom and retry the same operation ID. A completed operation returns its original session.

## Switch providers

To switch between included Codex allowance, paid OpenRouter credits and free OpenRouter requests, name both providers. Set `reviewTransition` to `true` on each alternate whose cost basis differs from the primary. Omit that field on the primary and any alternate with the same basis.

```sh
export CONDUCTOR_CONVERSATION_START_FALLBACKS='[
  {"provider":"codex","environmentId":"primary","model":"requested"},
  {"provider":"opencode","environmentId":"backup","model":"openrouter/vendor/backup","reviewTransition":true}
]'
```

Replace the example identifiers and model names in both the list and the [Sentinel policy](https://github.com/Aixand/sentinel/blob/main/examples/startup-transition.json). Refresh the Codex budget and configure `CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE` with a workspace grant for each permitted destination. A transition requires a matching independent review rule even if the project already allows starts. Review and retry the same operation. The review shows the original and resolved routes, both cost bases and the destination's measured quota.

Provider switches are available for direct local Manager starts. A request with pinned permissions, a background agent limit, managed resources, resource delegation or turn spend accounting cannot switch providers. A switch to Codex uses a separate read-only worker with zero background agents. A switch to OpenCode uses the destination profile's settings. No session history is transferred.

For registered clients, grant `checkConversationFallback` alongside `evaluate` and `verifyDecisionPrincipal` for the approved owner and `conversation.start`. After rechecking skipped targets, Conductor checks the selected backup with Sentinel even when no provider start window is configured. A change in project headroom or a revoked grant stops the handoff. If the owner cannot confirm cancellation of a reserved start, recover the original operation before attempting another launch.

A verified zero in either required window advances selection. A positive amount below a policy floor still goes to Sentinel for that target. Unknown, stale, disabled or unlimited readings stop selection. Before dispatch, Conductor checks every skipped account again. Each must still report the same exhausted allowance within the original freshness and reset deadlines. After the final data-access check, the selected backup and all skipped accounts must still be within their original observation windows. If an account recovers or the evidence changes, Conductor stops the backup. A reserved slot is released only when the owner confirms it never started. A launch waiting for a provider slot cannot change environments or models under the same operation key. If it reports `startup_target_changed`, reconcile the original operation before starting another.

## Select a shared or captured worker

On supported POSIX hosts, specify `codexServerMode: "shared"` in the structured start request or configure shared mode on the Manager host. The verified launch and live turn observations expose `context.codex_server_mode` as `shared`. The owner checks the launch proof before joining the pool and again at provider spawn when starting a new pool. Each conversation verifies the live allowance before creating its native thread. An active shared pool from an older build must exit before it can accept quota-guarded requests.

With `SUITE_CONDUCTOR_CHAT_ROUTE=1`, regular local Suite Chat creation sends `context.source` as `suite_chat` together with the captured project and access mode. Use a rule guard on the source when a rule requires the Suite-specific fields. The creation status carries the Sentinel decision or pending approval ID. After independent review, retry the same creation key under the same Sentinel project and actor. Suite recovers a review for the exact launch and quota evidence after restart. Changed evidence goes through a fresh policy decision. Supervisor-created chats use the existing `supervision` startup admission.

For [paired Chat resources](https://github.com/Aixand/sentinel/blob/main/docs/integrations/suite-access.md#review-paired-chat-instructions-and-skills), enable `SUITE_CONDUCTOR_PAIRED_CHAT_ROUTE=1` with Sentinel enforcement and runtime inventory checks. Submit `projectResources` on `chat-create`. Codex accepts installed skills and managed prompts. OpenCode accepts a single prompt with its fixed profile, model, denied tools and live OpenRouter quota. Conductor binds `suite_chat_paired` approvals to the prepared device selection. A send or queued delivery checks the original Chat launch by its creation key, including after a lost reply.

With `SUITE_CONDUCTOR_CAPTURED_TOOLS=1`, a newly captured Suite tool context admits `start_conversation` under `context.source` set to `suite_chat_tool`. Policy receives the parent conversation, captured access mode, selected project, and exact launch directory. The bridge retains a registered project's launch directory under the original tool operation ID. A caller can inspect a pending approval by that ID and repeat the same tool call after independent review. Suite checks the captured authority again before handing the approved startup to Conversation Manager.

On the same captured route, `delegate_conversation_task` evaluates `delegation.assign` before opening the Carrier report channel or launching the worker. Rules can use the same launch quota facts, captured parent and access, and the requested concurrency and peer group. The decision binds the task prompt and launch to the original operation key. When it includes verified startup quota, both the child startup and the first task turn recheck that same proof. The bridge also checks captured authority before launching and before handing off the prompt. A denial at the first turn leaves the task's child and failure available for inspection.

With enforcing Sentinel, unpinned managed Chats use a [captured worker preset](https://github.com/Aixand/sentinel/blob/main/docs/integrations/worker-access.md#review-captured-codex-worker-access) for both tools. The owner supplies the selected worker access from the captured contract. Conductor requires Sentinel to confirm the same `suite_worker_mode` and sends that preset back to the owner. A Codex parent also supplies its original access ceiling. A captured worker decision cannot grant permission to another child. A fork or resume follows the journal back to the original direct worker. Sentinel requires its exact authority, preset, workspace and background agent limit. The owner confirms the native settings again on the result.

A same-workspace worker that inherits managed MCP servers also needs [independent review of the selection](https://github.com/Aixand/sentinel/blob/main/docs/integrations/worker-access.md#review-inherited-mcp-servers). Conductor sends only the three digests and two counts in `context.suite_worker_mcp`. It requires the approved `suite_worker_mcp_digest` before dispatch. Suite checks the final configuration, including a delegated task’s own reporter, and Conversation Manager verifies the saved settings before further work. Upgrade all four components together.

With `CONDUCTOR_SENTINEL_MCP_TOOL_INVENTORY=1`, a captured Codex task also needs [live tool authorization](https://github.com/Aixand/sentinel/blob/main/docs/integrations/worker-access.md#check-a-captured-task-before-its-first-prompt). The assignment must confirm `suite_task_tool_review`. The private owner submits the live inventory for `delegation.worker_tools` under that assignment decision. The returned `suite_task_inventory_digest` must match the session catalog. An independent review has a 35-second window. The launch counts even when the prompt is withheld. No second launch is reserved.

For either tool, a local managed OpenCode Chat can select a Codex worker with `toolWorkerEnvironmentId`. Set `toolWorkerPermissionMode` to choose its access. With an enforcing Sentinel route and a configured provider start window, the child shares the Codex payer limit with other launches on that account. Suite verifies the original OpenCode execution and the captured Codex profile again at handoff. Retry a waiting operation with the same tool key and worker. A different worker needs a new Chat capture. [Worker allowance examples](https://github.com/Aixand/sentinel/blob/main/docs/guides/provider-limits.md#limit-conversation-starts-by-verified-native-codex-route)

## Launch a terminal task

Captured `start_terminal_execution` uses `conversation.native_start`, and `delegate_terminal_task` uses `delegation.assign` with `context.execution_mode` set to `terminal`. Both use the captured full-access profile and workspace. Policy receives the profile, model, argument count, and any verified cached allowance. Rules can require `context.quota_evidence_source` to be `managed_native_launch` along with a usable allowance. For a finite Codex task, use `["exec", "--", "{task_prompt}"]` with any supported launch flags before the delimiter. Conductor binds the instruction and argument template to the original tool key. Suite rechecks its authority at terminal dispatch, and Agent Manager verifies the cache again before opening the terminal.

An active provider window requires a verified payer for Codex `start_terminal_execution` and `delegate_terminal_task` calls from a captured local full-access Chat. Use a finite command such as `["exec", "--model", "your-model", "--", "your prompt"]` and refresh the profile budget in the captured workspace. Conductor requests quota and launch settings even when their optional checks are off. The reviewer can see included headroom and the quota fingerprint. The review omits the account, prompt and paid-credit balance. Retry a waiting command with its original tool key. Suite retains the approval. After a confirmed payer change, refresh the budget and start a new review under a new key.

A delegated task waits for capacity before Suite opens its Carrier channel. The captured owner binds the task instruction and argument template to the prepared launch. It checks the same Chat authority again before starting the terminal. The window counts the worker execution ID once. A Carrier report settles the task separately. Recovery checks the retained attempt, child launch and worker binding. A missing or conflicting receipt keeps the reservation pending.

An OpenCode terminal task and a direct terminal command on the same OpenRouter key consume the same start allowance. For a task, select the model explicitly and pass `["run", "--", "{task_prompt}"]`. Match `context.quota_spending_cap_source` equal to `openrouter_current_key` in `delegation.assign` when requiring a reviewed spending cap. The native launch proof binds the model and options before the delimiter. Suite places the generated instruction and Carrier report coordinates in the single prompt argument, and Agent Manager checks the live connection, paying key and cap before launch.

## Recover the original session

With quota evidence configured, standalone `resume` and opted-in local Suite Chat reopening use `conversation.resume`. They expose `context.resume_mode` as `attach`, `replacement`, or `unknown`. An attachment can use a rule for `resume_mode: attach` and `quota_state: not_required`. A rule for replacement can require `context.quota_evidence_source` to be `managed_conversation_resume` and check the saved model and available allowance. If the mode, cache, or paying route changes after admission, obtain a fresh decision under a new operation key. An accepted resume keeps its original receipt.

A configured Sentinel payer window also checks managed Codex replacements
during standalone `resume`, captured `resume_conversation` calls and both
explicit and automatic Chat recovery on local and paired routes.
The owner verifies the saved model and the replacement environment’s payer
before dispatch, with a default quota age of 120 seconds. A live attachment
uses no start. A stopped owner needs a separate start for each replacement,
even though the conversation ID stays the same. Retry `provider_start_waiting`
with the same operation ID and review. After a lost reply, inspect that
operation or reopen the Chat to reconcile the owner’s receipt. A paired
replacement needs matching Connect and Suite builds. The companion verifies
its own workspace and binds the approved proof to the saved session.

Standalone managed OpenCode 2.2.5 replacements and local or paired Suite
Chats created through Conductor share the verified OpenRouter key’s start
window for explicit resume and automatic recovery on reopening. Use an
explicit saved OpenRouter model. On a paired Chat, the companion checks
its own environment and requires the proof from the reviewed operation.
For a spending floor, guard the key check with `context.resume_mode` equal
to `replacement`. Require `context.quota_evidence_source` equal to
`managed_conversation_resume` and `context.quota_spending_cap_source` equal
to `openrouter_current_key`. Compare `context.quota_spending_cap.remaining.usd`
with your minimum. A live attachment has no spending-cap fields. A stopped
session returning to a shared server still needs its own replacement grant.
An unsuccessful review leaves the other sessions on that server running.

For standalone `resume` or the `resume_conversation` MCP tool, set `resumeMode` to `"attach"` alongside `conversationId` and `operationId` to require the same live owner. Conductor requests an exact attachment proof even when quota checks are disabled. Sentinel can require an independent review for the attachment. If a replacement is needed, submit a separate resume request with a new operation ID.
