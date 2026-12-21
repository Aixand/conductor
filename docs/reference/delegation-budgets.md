# Fund native delegation groups

On a persistent standalone Delegation host, configure the regular Sentinel enforcement credential, `CONDUCTOR_SENTINEL_DELEGATION_METER_ACTOR`, and `CONDUCTOR_SENTINEL_DELEGATION_METER_TOKEN`. The meter must belong to the paying project. Use the native orchestration owner with its tasks group enabled. [Sentinel group allowance configuration](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation-budget.md#allocate-tokens-to-a-delegation-group)

Pass `spendingLimit` to `assign-group` or `delegate_conversation_group` to set a shared cap for managed Codex members, [OpenCode members using captured OpenRouter requests](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation-budget.md#fund-opencode-assignments-through-openrouter), or a mix of both. For example, `{"tokens": 6000, "cost": {"currency": "USD", "amount": "0.10"}}` binds both caps. Sentinel can require independent approval through `delegation.assign_group`. Retrying with the same operation key recovers the original request. Use its returned `policyDecisionId` as the `group_decision_id` in a reviewed `delegation_group` budget target. Replacements and later funded turns use the current allowance for that group. [Request a reviewed budget adjustment](incidents.md#request-a-reviewed-budget-adjustment)

For OpenCode, set `SUITE_DELEGATION_OPENROUTER_ACCOUNT_ID` and `SUITE_DELEGATION_OPENROUTER_TOKEN_FILE` on the private Suite owner, install Sentinel in that owner's Python environment, and specify an explicit `openrouter/` model on each OpenCode member. The owner accepts only report-only workers. It checks funding before each model request, including tool continuations. To send a later prompt, configure the [turn meter for the original group](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation-budget.md#fund-opencode-assignments-through-openrouter). Use the assignment's `childConversationId` with `send` from the original scope. A guarded direct or peer message can also start a separately funded turn. Keep the private owner running between turns. Only use the Codex-specific group restrictions below for Codex-only groups.

To [check purchased OpenRouter credits](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation-budget.md#check-purchased-credits-for-a-funded-opencode-worker), set `SUITE_DELEGATION_OPENROUTER_CREDITS=1` on the private Suite owner and set `CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS` on both hosts. The assignment, direct send and guarded queue decisions expose purchased funds separately from the key cap. To apply the same floor during a turn, publish the [per-request credit policy](https://github.com/Aixand/sentinel/blob/main/src/sentinel/examples/delegation-completion-credits.json) in the paying project. The private owner checks `delegation.openrouter.complete` before forwarding each model request, including tool continuations. A changed observation at handoff requires a new operation ID. If a worker refuses a turn before acceptance, the meter compares the owner's refusal digest with Manager's saved operation before releasing the hold.

To run a [funded native command](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation-budget.md#fund-opencode-assignments-through-openrouter) on an idle OpenCode 2.2.5 worker, enable `CONVERSATION_MANAGER_OPENCODE_MCP_INVENTORY=1` before starting it. Run `pnpm conversation command` in the original scope with the member's `childConversationId` as `conversationId`, a fresh `operationId` and `commandName` set to `review`, `init` or `compact`. Only the built-in command on the original session qualifies. The command uses `conversation.send` and retains the report-only tool limit.

## Steer a funded assignment

For [managed Codex assignment steering](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation-budget.md#allocate-tokens-to-a-delegation-group), configure the conversation meter with the same actor as the group meter. Conductor confirms the worker's accepted start even when the project has no start rate limit. Use the member's `childConversationId` and active `turnId` for `pnpm conversation steer`. The private owner verifies the original send receipt before delivery. The meter settles the native turn once, including reported usage from guidance. Check provider billing separately for any interrupted stream that returned no usage.

For a funded Codex worker with a running tool, grant `conversation.queue` and `conversation.queue_dispatch`. [Upgrade Sentinel and configure the queue](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation-budget.md#allocate-tokens-to-a-delegation-group). Use `pnpm conversation queue` with the worker's active `turnId`, `conversationId`, `text`, a fresh `operationId` and mode `next_tool_completion`. Supply that operation ID as `queueOperationId` with a separate dispatch ID to `pnpm conversation queue-dispatch`. Retry `queue_waiting_tools` when the captured tools complete. The same turn must still be active. Replaying the dispatch with the original settings returns its receipt.

To [queue a direct message](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation-budget.md#fund-opencode-assignments-through-openrouter), use `pnpm conversation queue` with mode `after_turn` and the active turn ID. Use `pnpm conversation queue-dispatch` with the original queue operation ID once the turn settles. The worker must still be awaiting a report. Keep the original scope and meter configuration. Release checks current policy, quota and budget. Peer messages still require their original delegation source.

To guide an active OpenCode assignment prompt or funded follow-up, grant `conversation.steer` and pass the worker’s `conversationId`, its active `turnId`, a fresh `operationId` and the guidance `text` to `pnpm conversation steer`. For the first prompt, use the member’s `childConversationId` and `turnId` from the group receipt. Upgrade Sentinel and the private Suite owner together. The original journal and live listener must identify the same accepted turn. The group and project must have room for a supplemental estimate. The provider allowance stays with the original turn and the meter settles the total once. Report-only workers cannot receive queued tool-completion guidance.

If OpenRouter refuses a funded request before accepting a generation, a failed assignment can expose `turnFailure.code` and the original `turnFailure.retryAfterMs` through inspection. Other members on the same private owner, key route and model stay queued during a verified wait. For `delegation_provider_retry_waiting`, [retry the same group](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation-budget.md#retry-a-funded-worker-after-an-openrouter-refusal) when the indicated interval has passed.

After settlement, [workflow listeners and funded workers](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation-budget.md#share-a-retry-deadline-across-workflows-and-funded-workers) using the same Sentinel project, verified route and model also honor the wait across separate journals. The completion check can stop an already accepted native turn before it calls the provider. Inspect the original turn for its outcome. An earlier successful generation still counts toward the budget.

With quota freshness checks enabled on both hosts, a new direct send or a guarded peer delivery can return `delegation_provider_retry_waiting` before reserving tokens. Direct sends through the conversation CLI or MCP include `retryAfterSeconds`. For guarded peer messages use [the delegation CLI](../guides/delegation-groups.md#release-a-delegated-follow-up) or `dispatch_conversation_queue` on the MCP host that can verify the delegation. Retry the same unsubmitted request after that wait. Automatic delivery checks the earlier of the provider deadline and the queue expiry, including after a restart. If the worker already accepted a turn, reuse its operation key to recover the receipt and submit any later turn under a new key.

When Sentinel sets `--require-no-background-agents` on a group's allowance, specify `"maxBackgroundAgents": 0` on each Codex assignment. Replacements can inherit zero. Group usage shows `requireNoBackgroundAgents: true` even after the project default changes. The private Suite owner verifies the setting before dispatch and checks the saved Codex session before sending a funded prompt. A refusal before the first send releases the hold. A completed root turn can still exceed its estimate and block subsequent assignments. See [group allowance settings](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation-budget.md#allocate-tokens-to-a-delegation-group).

## Inspect and extend a group allowance

A queued member with `delegation_group_tokens_reviewable` needs a reviewed increase before it can start. Use the group's `policyDecisionId` to request a token limit that covers the settled usage and next turn estimate within the project's ceiling. Once the increase takes effect, retry `assign-group` with the original operation ID and unchanged request, including the original `spendingLimit`. Conductor reuses the completed members' receipts and checks the waiting member against the new allowance. A pending or future-dated approval cannot fund the member early.

To inspect the original group's current balances, supply its `groupId` to `inspect_delegation_group_usage` on the conversation MCP or run the following command on the original owner route.

```sh
printf '%s\n' '{"groupId":"review-draft"}' | pnpm delegation group-usage
```

Use the original Sentinel client, project, actor and workspace. No meter token is needed for this read. With `CONDUCTOR_SENTINEL_DELEGATION_ACCESS=1`, grant `delegation.read_group_usage` for the exact group. The response includes the group decision, observation time and exact decimal strings for charges, reservations, limits, remaining allowances and overages. Cost is null without a configured currency. The cost limit, remaining amount and overage are null when only the project caps cost. Dispatch still requires a current budget decision.

When `tokenReview` is present, its `minimumLimit` is the new group limit to request for one more assignment. For example, 28 charged tokens plus a `turnEstimate` of 40 give a `minimumLimit` of 68. It is null when token holds are outstanding, when the existing allowance is sufficient or when the increase is unavailable. The read never changes the allowance. A waiting replacement returns the same `delegation_group_tokens_reviewable` code. After approval takes effect, retry the original replacement operation with its original assignment and attempt IDs.

For a queued member or replacement with `delegation_group_cost_reviewable`, read `costReview`. Its `minimumLimit` is the latest finalized group spend plus one original `turnEstimate`, in the indicated `currency`. The value is null while cost reservations remain, when no increase is needed or when the project cannot review that amount. Update Conductor before Sentinel when enabling these usage fields.

Use the group’s `policyDecisionId` in the [budget review commands](incidents.md#request-a-reviewed-budget-adjustment). For example, pass `{"target":{"kind":"delegation_group","group_decision_id":"DECISION_ID","metric":"cost"}}` to `budget-current`. Use the returned revision and the same target for `budget-propose`, with a replacement such as `{"limit":"0.070001","currency":"USD"}`. Once approved and effective, retry the original group or replacement request. Conductor checks the latest charges again. A corrected bill can change the amount required even after approval.

Configure `SUITE_CONDUCTOR_SENTINEL_PAYER_CONFIG` on the private owner with the paying workspace and the project's dispatcher credential. Use `sentinel budget turn-payer grant-owner` to grant the broker's stable owner ID to that dispatcher. Set `require_funded_delegations` to `true` in the private payer file to require a funded reservation for every Codex assignment in its mapped workspaces. Setting `SUITE_DELEGATION_OPENROUTER_ACCOUNT_ID` on that owner extends this requirement to managed OpenCode conversation assignments. [Private payer configuration](chat-metering.md#require-a-payer-enrollment)

## Fund a replacement

Replacing a funded worker always requires the original group's funding, even if the private payer permits new unfunded assignments. Upgrade Sentinel and the Suite owner together. The owner binds each check to the previous worker's settled reservation and assignment turn. A rejected request keeps its original result on replay.

The host reserves tokens against the group allowance and project budget. The owner verifies the exact task payload and reservation before preparing its Carrier report channel, before launching the worker, and just before sending the first native prompt. A trusted terminal receipt settles observed tokens once. Confirmed non-submission releases the hold, and uncertain outcomes retain it for later reconciliation. Retries of older reservations can recover existing owner receipts. If an older reservation without a payload digest reaches the owner for the first time, the owner refuses it so the meter can release the hold.

At each funded handoff, the owner checks current project token and cost headroom and the original group's remaining allowance. A project budget change can refuse a delivery even when its reservation was affordable at admission. Automatic queue release keeps the original item pending for a new dispatch attempt after a confirmed refusal.

When the project also limits starts on the verified provider route, a recorded task that the owner refused before native startup releases its place in that window. A confirmed native startup still counts for the full window if the first prompt is refused. Conductor recovers both outcomes from the original owner receipt after restart.

## Estimate and settle turn costs

Configure an initial-turn cost estimate in Sentinel with `sentinel budget delegation-spend set` and its `--turn-cost` and `--currency` options. The initial delivery shares the project's cost limit with other workloads. A token receipt leaves the projected cost reserved until the designated meter submits the exact native turn's finalized bill. [Sentinel delegation budget contract](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation-budget.md#allocate-tokens-to-a-delegation-group)

For a group with `--group-cost`, configure `CONDUCTOR_SENTINEL_TURN_COST_ESTIMATE` and `CONDUCTOR_SENTINEL_TURN_COST_CURRENCY` on the Conversation host before releasing funded follow-ups. Each projected delivery must fit the original group cap and the project budget. If a billing correction leaves too little headroom after reservation, the owner refuses the send and the reconciler releases its unused hold. An automatically released queue item can retry when the group has capacity.

When the group captures a Sentinel `--estimate-source`, an assignment awaiting an independent forecast stays queued. Its assign-group receipt gives the exact subject and projected amounts in `members[].error.estimateSubject`. For a replacement awaiting evidence, the reassign CLI and MCP return `estimateSubject` in the error. After the trusted project estimator attests that subject, retry the original operation. If its accepted evidence expires during owner handoff, a confirmed refusal settles the first prompt as unsubmitted. [Sentinel forecast contract](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation-budget.md#allocate-tokens-to-a-delegation-group)

For peer messages that start later turns in funded assignments, configure the Conversation host with the same project's client and meter. Set its turn estimate at or above the group's captured turn estimate. Publish `delegation.peer_message` and `conversation.queue_dispatch` policies and configure a bounded queue or provider quota guard. The queue dispatch policy can match `context.delegation_funded` for funded peer messages. Dispatch checks the original recipient assignment and both budgets before forwarding the retained message to its native thread.

Funded follow-ups inherit the group's captured `--estimate-source` and use the Conversation host's projected amounts. The queue's release receipt exposes the exact `estimateSubject` while waiting for evidence. If the owner refuses dispatch because the original forecast expired, automatic release can retry the same queue item with a new attempt and forecast. [Sentinel forecast contract](https://github.com/Aixand/sentinel/blob/main/docs/guides/admission.md#attest-a-managed-conversation-turn-estimate)

The existing assignment supplies the payer for later turns. The broker checks each active reservation with Sentinel before forwarding the delivery. An older direct reservation that lacks the payload digest can recover an existing owner receipt. On its first handoff, the owner refuses it so the meter can release the hold.

## Restrict autonomous goals

For an individual managed Codex assignment, set `"disableGoals": true` with
Sentinel enforcement enabled. The [project rule](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation.md#disable-autonomous-goals-on-delegated-codex-workers)
can require this on assignment and reassignment. Children and replacements
inherit the setting. Conductor refuses to launch if Sentinel returns an allow
without `disable_goals: true`, or if the dedicated process ignores the setting.

When a Sentinel group uses `--require-no-goals`, set `"disableGoals": true`
on the Codex member in the assignment JSON. A replacement inherits its
predecessor’s restriction. The private owner starts a separate managed process
and checks the restriction before sending the first prompt. Native goal
activation and resume are unavailable on that worker. Group usage reports
`requireNoGoals: true`. You can combine this with `"maxBackgroundAgents": 0`.

Keep the delegation host running to collect turns started by Codex itself on
funded workers. It checks each assignment for verified usage and resumes at
Sentinel's next recorded index after a restart. The meter needs
`settleDelegationSpend` for both `delegation_attempt` and `delegated_turn`
when token sources are restricted. These turns can exceed the available
budget before Conductor sees the charge. Later dispatches use the updated balance.
