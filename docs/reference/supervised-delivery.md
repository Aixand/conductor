# Release a supervised follow-up

With [standalone quota checks](quota.md) enabled, the conversation MCP and
`pnpm supervision serve` check supervised messages automatically.
`pnpm supervision tick` checks due supervised messages once after processing
monitor updates. Both supervision commands leave ordinary messages, peer messages
and parent reports to their own hosts. They release a message only while the originating mandate retains
authority. `conversation.queue_dispatch` receives `context.followup_kind`
equal to `supervision`, the monitor and evaluation IDs, revision and generation,
and the supervisor and target turn IDs. A successful checkpoint can leave an
authorized message eligible after the evaluation ends. Pause, cancellation,
revision, deadline, and changes in ancestor authority revoke pending releases.
Conductor rechecks authority immediately before submission. A revoked
message stays held and the automatic release reports `authority_revoked`.

## Account for a metered follow-up

For metered local Suite Chats the monitor owns the guarded enqueue.
Use a bounded `after_turn` queue for Claude and Copilot SDK targets.
Steering and `next_tool_completion` require a supported Codex target.
Its release carries the exact queue revision and supervision decision into
the receiving Chat. That Chat checks its own policy and reserves the turn
against the original meter before worker dispatch. Keep the project's meter,
payer and estimates available across restarts. The ordinary Chat queue sweep
cannot release this item.

On a project requiring a turn meter, allow the supervisor's
`conversation.send`, `conversation.steer` and `conversation.queue_dispatch` checks with
`context.source` set to `supervision` and grant the receiving route
separately under `suite_chat`. The supervisor submits a projected charge
for review. Only the receiving Chat reserves the turn. Budget for the
evaluation and target turn together when they overlap.

## Authorize delivery to an idle or active Chat

For immediate follow-ups to an idle Chat, grant `supervision.follow_up`.
The [direct follow-up review policy](https://github.com/Aixand/sentinel/blob/main/docs/operations/monitoring.md#review-a-direct-supervisor-follow-up)
checks the supervisor's `conversation.send` separately from evaluation
prompts and receiving Chat sends. Compare the target, evaluation, mandate
version and message digest before approval. Retry `follow_up_monitor` with
the returned `retryKey` and unchanged input. Conductor retains the decision
for this action and checks the current estimate again before dispatch.

For direct steering, grant `supervision.steer` on the active evaluation.
The supervisor identifies the receiving Chat's original turn receipt and
worker attempt. Retain that Chat's Conductor journal across restarts.
An independent `conversation.steer` review can cover the monitor, evaluation,
mandate revision and generation, both turns and the SHA-256 message digest.
Retry the same action after approval while the target turn is still active.
Queued guidance uses the queue dispatch review instead.

## Release a queued follow-up manually

For manual release on standalone Manager, use the original supervision action
ID from `queue-follow-up` as `queueOperationId`. Supply the target conversation
and a separate dispatch key in the same workspace and authority.

```sh
printf '%s\n' '{"conversationId":"<target>","queueOperationId":"supervision:<action digest>","operationId":"release-review-1"}' \
  | pnpm --silent supervision queue-dispatch
```

If Sentinel requests [independent review](https://github.com/Aixand/sentinel/blob/main/docs/operations/monitoring.md#review-a-supervised-queue-release),
retry the same JSON after approval with `CONDUCTOR_SENTINEL_APPROVAL_OPERATION`
set to the dispatch key and `CONDUCTOR_SENTINEL_APPROVAL_ID` set to the returned
approval ID. Automatic checks retain their own review and key. Replaying an
accepted key recovers its receipt without sending a second turn.
