# Model confirmations and queued delivery

## Review Copilot model confirmations

Set `CONDUCTOR_SENTINEL_CANCEL_UNANSWERED_SECONDS` on an enforcing local Suite Chat host to bound Copilot model confirmations. The worker must advertise `request_wait` on `set_config`. The [example policy](https://github.com/Aixand/sentinel/blob/main/src/sentinel/examples/copilot-confirmation-wait.json) checks the limit under `conversation.configure`. Expiry ends the wait and triggers an account and model check. An operator can inspect `recovery.request_expiry` on the original settings operation. No turn interrupt is needed.

On the opted-in local Copilot Chat route, a model switch can pause for confirmation. The switch preflight uses `conversation.configure`. Accepting **Compact history and switch** uses `conversation.send` with `context.response_effect = model_compaction` and the target model. Keeping the current model uses `conversation.answer` with `context.response_effect = decline_model_compaction`. Other Copilot answers on this route use `conversation.answer` with `context.response_effect = answer`. Policy sees the exact request and, for model-switch confirmations, both models and the setting operation ID. The answer itself stays with the owner. After an independent review, retry with the original request, answer, and key. Included quota for Copilot compaction currently appears as `unsupported` when quota checks are configured.

## Review steering and guidance

For opted-in local and paired Suite Chat, `conversation.steer` authorizes the exact active turn and `conversation.queue` authorizes retaining a message. With quota freshness configured and Sentinel enforcing, Conductor authorizes each new after-turn delivery through `conversation.queue_dispatch`. The owner verifies the saved queue revision and current allowance before starting the turn. Suite resumes pending reconciliation at startup and shows the current approval ID on the queued message. Editing a message before dispatch changes the reviewed revision. Previously queued messages keep the admission mode recorded at enqueue.

Paired controls require an updated Connect companion and use the saved companion session, canonical directory on the device, and pairing instance. Policy receives `context.source` as `suite_chat_paired` and the device and instance identifiers. The companion checks the turn and queue revision locally and retains receipts under the original operation key.

When Sentinel enforces policy, `next_tool_completion` guidance stays queued until the tools captured at enqueue finish and `conversation.queue_dispatch` admits steering the original turn. Policy receives the queue revision, the message digest, the turn ID, and a digest of the captured tools. With quota freshness configured, the worker also rechecks live allowance before steering. Guidance whose target turn ends during review stays in the queue and stops polling for approval. Supervised guidance also requires current steering authority from its originating mandate.

Use the [guidance model policy](https://github.com/Aixand/sentinel/blob/main/src/sentinel/examples/conversation-guidance-model.json) to require an exact selection at release. Conductor forwards the observed model even when quota checks are disabled. The worker must advertise `operations.steer.expected_model` to accept that evidence. After a confirmed refusal before handoff, obtain a new decision for the retained revision and allow the meter to release the rejected attempt’s hold before retrying. Inspect an uncertain handoff under its original operation ID.

With `CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS` configured, direct sends on supported managed Codex workers also supply `context.quota_state`, `context.quota_ordinary_usage_allowed`, and included allowance windows from the live paying ChatGPT connection. Require an available state and any minimum allowance your project needs. An explicit denial of included usage yields exhausted quota even when the provider reports a positive percentage. The managed Codex worker checks the live payer and allowance after preparing history, skills and any required tool inventory. A changed account, model, or budget snapshot can produce `quota_evidence_changed` before acceptance. A confirmed refusal releases the unused turn reservation. A queued message retains its revision for a new decision. Obtain a new decision under a new operation key after that failure. An accepted send replays its original receipt. This route covers included usage on direct sends in the default service tier. Paid overflow and other provider adapters require separate evidence contracts.

Inspect the accepted turn's result to see a confirmed Codex `provider_rate_limited` or `provider_quota_exhausted` failure. Conversation Manager provides any exact native token counts it observed for that turn. A guarded rejection invalidates earlier allowance evidence for the same account across workers sharing a Conversation Manager store. Check turn quota again before retrying. Refresh the Agent Manager budget before requesting a new launch decision for that payer. A subsequent admission can expose `context.quota_retry_at` as Unix seconds when the fresh paying-account observation includes a future reset for every exhausted allowance window. Guard comparisons on `quota_retry_at` with `exists`. Use a new operation key when submitting a new turn and reconcile a lost reply with the original key.

A metered Codex refusal can still incur charges. For a failed turn with confirmed counters, the meter sends `provider_rejection` alongside the measured tokens. Check the settlement audit for `provider_rate_limited` or `provider_quota_exhausted`. An automatic continuation keeps its own turn and predecessor IDs. Its failure leaves the originating send's status unchanged. If no token delta can be verified, inspect the worker's completion event.

Local and paired steering receipts must identify the requested turn, the owner input ID and `delivery: "steer"`. A completed receipt confirms handoff. It cannot show whether the model used the guidance. For an uncertain result, inspect the original operation. If an older journal lacks the target turn, confirm the outcome at the original owner before sending further guidance.

## Change the payer

With Sentinel enforcing, Conductor asks the owner for the active model before direct steering. The [direct steering restriction](https://github.com/Aixand/sentinel/blob/main/src/sentinel/examples/conversation-steering-model.json) denies missing or different selections. When a model is known, the original worker must support checking it at delivery. An approval binds the observed model, turn ID and guidance digest. Update Connect companions and workers together before enabling this route.

With Sentinel enforcing and `CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS` set, direct steering requires a fresh quota observation for the active session. The policy receives the turn ID and a SHA-256 digest of the guidance alongside the quota facts. The managed worker checks the observed account and model before writing. For a funded OpenRouter assignment, the original capture listener verifies the route and allowance. A worker without evidence cannot accept guarded steering. Interrupts remain available under their own policy.

If a payer change needs independent review, retry the same operation with the approval ID. A retry after uncertain delivery revalidates that review against the current policy and the original request. A definite quota refusal releases the supplemental hold and preserves the running turn. Obtain a fresh decision under a new operation ID before trying different guidance or a different payer.

For a managed Codex or reviewed OpenRouter payer handover, publish an independent `REQUIRE_APPROVAL` rule on `conversation.send`, `conversation.queue_dispatch` and `conversation.steer` when `context.quota_payer_state` is `changed`. A qualified finite command uses the send policy. Sentinel requires an independent review and checks the new payer's quota and the project's available budget. Conductor requires the approval ID and the `provider_handover_reviewed` confirmation. On a paid OpenRouter switch, an invalid purchased balance blocks the turn even if the key cap is positive. A key-only reader may omit the balance or return Agent Manager’s empty placeholder. See the [example policy and upgrade guidance](https://github.com/Aixand/sentinel/blob/main/docs/integrations/opencode.md#review-a-change-of-paying-account-during-a-turn). Pair it with the applicable allowance or key cap, model, and workspace rules for your project. Codex can establish the payer at launch or at a guarded turn handoff. Managed OpenCode establishes the paying key at a confirmed guarded prompt or qualified command handoff. A restored session in the original owner store retains its previous payer record. A session without such a record reports `unestablished`. The quota proof binds the previous and current payer privately, and the worker rechecks both before dispatch. If the payer changes after review, request fresh admission under a new operation key. Handle absent payer state separately when supporting older owners.

## Reconcile held messages

When quota enforcement is enabled, Conductor retains admitted `after_turn`
messages under the originating Sentinel project and actor. Publish a
`conversation.queue_dispatch` policy to govern release. The running conversation
MCP checks ready items automatically. A CLI host can run
`pnpm conversation queue-reconcile` with `{}` on stdin for a one-shot check.

Use `inspect_execution_operation` with the original enqueue key to see the
latest automatic release state, dispatch key, and any pending approval. An
independent operator can review the approval in Sentinel. The journal keeps
the pending review and original dispatch key across restart. A rejected review
keeps the message held. If a reviewed revision or its quota evidence changes,
the reconciler obtains a new decision for the current facts.

## Release a message explicitly

To request an explicit release, invoke `pnpm conversation queue-dispatch` or the
`dispatch_conversation_queue` MCP tool from the same Conductor scope. Supply the
original enqueue key and a separate dispatch key.

```json
{"conversationId":"conversation-id","queueOperationId":"original-enqueue","operationId":"dispatch-attempt"}
```

Sentinel evaluates the current message revision and paying-account quota. A
denial keeps the message queued. If the worker rejects changed evidence before
acceptance, retry with a new dispatch key and fresh admission. Replaying an
accepted dispatch key recovers the original receipt. Use the dispatch key for
any Sentinel approval. Enqueue receipts created without this gate follow their
original delivery contract. Tool-completion guidance remains attached to its
active turn.

On the standalone Manager route, quota enforcement also holds Conductor's
delegated peer messages and parent report notices for this release policy.
The conversation MCP rechecks the original assignment attempts or the exact
accepted report and parent. It associates the release decision with the retained
message and current allowance. The local orchestration owner matches the source
against the original enqueue and serializes the handoff with task cancellation
and report updates. A revoked peer attempt leaves the message held and reports
the reason through the original delegation receipt.
The embedded Suite Chat bridge uses the same guard for parent report notices. Its existing notification sweep retains manually requested and automatic notices across restart. On each release attempt, Conductor verifies the accepted Carrier report, current assignment attempt, exact parent chat, and current quota. Suite's private owner route only accepts a dispatch for that parent from the notification sweep. `parent-notification` reports the durable release state. A replaced attempt leaves the original notice held with `authority_revoked`.
