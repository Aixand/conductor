# Coordinate parallel assignments

To bound an entire delegation tree, configure [Sentinel delegation limits](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation.md#limit-delegation-depth-and-descendants) before the first assignment. The first worker is at depth one. With a maximum depth of two or greater, an enforcing standalone host can use an active worker’s `childConversationId` as the `parentConversationId` of a new `assign` or `assign-group`. The direct and total allowances apply across groups and individual assignments.

Conductor looks up the exact parent in the same journal, workspace scope and owner route. It checks the current task, turn, cancellation and replacement state before and after authorization. Sentinel must confirm the nested depth using the recorded parent decision and owner operation. A parent that has finished its turn and is awaiting a report cannot start new children. Parent report notifications remain limited to the original workspace or Suite Chat parent. Omit `notifyParent` for a nested assignment.

For a standalone parent, the [Sentinel parent target policy](https://github.com/Aixand/sentinel/blob/main/src/sentinel/examples/delegation-parent-target.json) can restrict where a child starts. On `delegation.assign` and `delegation.reassign`, `context.parent_target` reports `verified`, `same_provider`, `same_environment` and `within_directory`. Conductor compares the resolved launch directory with the immediate parent’s recorded directory. The policy receives a hash of the child directory as `working_directory`. A missing parent launch leaves the checks false. Apply the rule to both operations to constrain replacements.

Use `assign-group` with an `operationId`, an optional `parentConversationId` shared by all members, an `assignments` array, and a `concurrency` limit. Each member takes the same target and objective fields as `assign`. A group supports up to 32 assignments and 1 to 8 simultaneous admissions. Already launched conversations can continue working while Conductor admits other children.

For a separate cap on active work, configure `sentinel budget delegation-capacity set` before admitting the group. The Sentinel project and group limits cover active assigned turns, reservations with an uncertain outcome, and replacements. A replacement consumes another attempt from its original group's total allowance. The original journal and Sentinel authority are required when replaying a guarded group. If the owner confirms that an admission receipt is missing, replay uses the same owner operation key. When capacity is occupied, unstarted members remain queued. Submit the original group request after waiting for or reconciling the active assignments. Groups admitted before capacity enforcement lack its reservation history and must finish or be reconciled before a fresh governed group takes over. [Sentinel delegation capacity configuration](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation.md#limit-active-delegation-group-attempts)

Use the group operation ID as `groupId` for `wait-group` and `collect-group`. An individual `wait` takes the `assignmentId`. Waits return the latest observed status at their deadline and leave child work running. Collection returns reports in assignment order with their attempt and Carrier receipt identifiers. Pass `offset` and `limit` to page through the collection. The result includes a `nextOffset` while more members remain.

Submit the original `assign-group` request to recover receipts and advance queued admissions. Unconfirmed admissions reserve their slots. Confirmed failures free their slots, and other members can start when capacity is available. Use the current Orchestration MCP host for parallel startup.

## Parent report notifications

Use `parentConversationId` and `notifyParent: true` on `assign` or `assign-group` to opt into a notification when a Carrier report is accepted. Run `pnpm delegation watch-parent-notifications` with the same scope and journal to deliver those notifications after the assigning client disconnects. The watcher uses the updated Orchestration MCP host and Conversation Manager. To stop it cleanly, send SIGINT or SIGTERM on Unix. A Node host can also spawn the watcher with an IPC channel and call `child.disconnect()` on Linux, macOS or Windows. The watcher then closes its local service and exits.

```sh
printf '%s\n' '{"assignmentId":"<assignmentId>"}' \
  | pnpm --silent delegation notify-parent
printf '%s\n' '{"assignmentId":"<assignmentId>"}' \
  | pnpm --silent delegation parent-notification
```

`notify-parent` also supports an existing assignment with an accepted report and a recorded parent. A repeat uses the same notification identity. The notification carries the assignment and attempt IDs plus its Carrier message ID. Read the report body with `result`. When the parent is busy, Conversation Manager holds the notification for the next available turn and respects a paused queue. In the notification receipt, `accepted` means the queue retained the notification. `completed` identifies the exact parent turn that received it.

Conversation Manager keeps the 20 most recent delivered or removed items in each queue. If those records roll over before Conductor observes delivery, the notification can stay `accepted`. Conductor retains the exact parent turn once it records `completed`.

## Returning reports to regular Suite Chat

For a local Codex chat created through the Conductor cutover, use `chat-delegation` on the authenticated Suite Agents gateway. Set `CARRIER_URL` and `CARRIER_DATABASE` in the Suite Server environment and build both Conductor CLIs. Suite resolves the parent from the supplied Chat ID. The child uses that chat's Codex environment, workspace, and access settings, with read-only access when the chat has no recorded setting.

Send this request through the existing gateway, with a fresh request ID and a stable assignment operation ID.

```json
{
  "id": "<request UUID>",
  "op": "chat-delegation",
  "args": {
    "chatId": "<Suite Chat ID>",
    "command": {
      "name": "assign",
      "operationId": "assign-status-summary",
      "objective": "Summarize the current project status.",
      "notifyParent": true
    }
  }
}
```

Use `notifyParent: true` at assignment time to let Suite run Conductor's notification watcher. Opted-in assignments keep their saved parent route across Suite restarts, even when the chat is closed in the browser. Suite retires its watch for a chat once Conductor has settled all of that chat's opted-in notifications.

Use `operation` with the original operation ID to recover assignment admission. Use `inspect` or `result` with the returned `assignmentId` to check report acceptance. You can also call `notify-parent` once the report is accepted. Manual calls and automatic delivery share the same receipt. Use `parent-notification` to recover the queue receipt or read the exact destination turn. If the parent was waiting on an approval or answer when the notification was queued, resume the chat queue after resolving the request.

## Messages between assignments in a delegation group

A scoped standalone client can send a message on behalf of one confirmed assignment attempt to another in the same group. Use the group, assignment, and attempt IDs from `assign-group` and keep the operation ID stable across retries. Conversation Manager queues the message for the recipient's next available turn and applies the conversation's existing pause and approval behavior.

```sh
printf '%s\n' '{"groupId":"<groupId>","operationId":"review-draft","senderAssignmentId":"<sender assignment>","senderAttemptId":"<sender attempt>","recipientAssignmentId":"<recipient assignment>","recipientAttemptId":"<recipient attempt>","text":"The draft is ready for review."}' \
  | pnpm --silent delegation send-peer-message
printf '%s\n' '{"groupId":"<groupId>","operationId":"review-draft"}' \
  | pnpm --silent delegation peer-message
```

Use `peer-message` to recover the queue receipt and get `recipientTurnId` once delivery is observed. A reply uses a new operation ID, the original ID in `replyToOperationId`, and the original assignment attempts in reverse order. Wait for the original delivery receipt to show `completed` before replying. The matching MCP tools are `send_delegation_peer_message` and `inspect_delegation_peer_message`. Carrier continues to own accepted task reports.

With Sentinel enforcement, `delegation.peer_message` can limit UTF-8 message bytes and rolling admissions per sender attempt, recipient attempt and group. Retry a rate refusal with the same operation ID and unchanged text after the window clears. A successful replay recovers the original queue receipt. [Configure peer limits](https://github.com/Aixand/sentinel/blob/main/docs/guides/messages.md#limit-messages-between-delegated-peers)

## Release a delegated follow-up

On a standalone Manager host, use `pnpm delegation queue-dispatch` to release a guarded peer message or parent report notice. Use the original workspace, state directory, Manager route, Sentinel identity and quota settings. Funded messages also require a turn meter. Configure the [turn meter](../reference/chat-metering.md#reserve-tokens-for-managed-codex-sends) before sending a peer message or generating a parent notice to bind delivery to its meter and estimates. The delegation assignment meter alone cannot provide that binding. For a peer message, use the recipient's conversation ID and the accepted message's `operationId`. For a parent notice, use `parentConversationId` and `notificationId`. Choose a new `operationId` for the release.

```sh
printf '%s\n' '{"conversationId":"recipient-conversation","queueOperationId":"review-guidance","operationId":"release-review-guidance"}' \
  | pnpm --silent delegation queue-dispatch
```

The command checks the same assignment or accepted Carrier report, message revision, quota and current policy as the `dispatch_conversation_queue` MCP tool. It accepts only delegated follow-ups. Use `pnpm conversation queue-dispatch` for an ordinary conversation queue. If a provider wait prevents admission, retry the same release after `retryAfterSeconds`. An accepted release can be replayed to recover its receipt.

For [independent review](https://github.com/Aixand/sentinel/blob/main/docs/guides/messages.md#review-delivery-of-delegated-messages), compare the queued revision and task attempts or Carrier receipt with the owner. After approval, repeat the command with the original JSON. Set `CONDUCTOR_SENTINEL_APPROVAL_OPERATION` to the release operation ID and `CONDUCTOR_SENTINEL_APPROVAL_ID` to the approved ID. Conductor checks the current task authority and budget again.

## Agent-authenticated Carrier inboxes

Set `peerMessaging: true` on a new standalone `assign-group` request. The existing task MCP server gives each child access to a Carrier inbox under its own assignment attempt. Use the same group request when recovering admission.

| Child MCP tool | Use |
| --- | --- |
| `list_task_peers` | Read the task and attempt IDs of confirmed peers in the group. |
| `send_task_peer_message` | Supply the recipient's `recipient_task_id` and `recipient_attempt_id`, the message `text`, and a stable `operation_id`. Use the received Carrier message ID in `reply_to` to send a correlated reply. |
| `read_task_peer_messages` | Pull authenticated pending messages. Follow `next_after` through the scan, including pages where all entries were filtered. Begin each new scan at zero. |
| `acknowledge_task_peer_message` | Acknowledge an inbox entry by `carrier_message_id` after processing it. |

For a shared peer allowance, run Carrier with the same Sentinel project as Conductor and point `CARRIER_SENTINEL_PEER_REGISTRY` at the owner's absolute `execution-associations.sqlite3` path. Publish policies for `delegation.peer_message` and `carrier.message.send`. A recipient slot used on either route counts against both. Enable Carrier mailbox read protection to review inbox reads independently. For replies and acknowledgments, supply `read_approval_id` when the original message needs review, and `approval_id` for the action itself. See the [Carrier HTTP contract](https://github.com/Aixand/carrier/blob/main/docs/reference/http.md).

The sender comes from the child’s private Carrier credentials. The task MCP server checks group membership and exact attempts on send and read. Carrier retains messages while the recipient is offline. Agents pull this inbox when they run, and the scoped client route above can queue a message as a conversation turn.
