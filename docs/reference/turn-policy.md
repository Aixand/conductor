# Tool readiness and turn admission

Set `CONDUCTOR_SENTINEL_MCP_READINESS=1` on a standalone CLI or MCP host to include live managed OpenCode MCP readiness in `conversation.send` and `conversation.queue_dispatch` decisions. Finite native commands use `conversation.send`. Rules can match `context.mcp_readiness` (`ready`, `not_required`, `blocked`, `unavailable`, or `unsupported`) and the `mcp_required_servers` and `mcp_connected_servers` counts. Suite checks `context.mcp_snapshot_digest` against the exact saved worker and selection at dispatch. Conversation Manager also rechecks required server connectivity before handing off native work.

Set `CONDUCTOR_SENTINEL_MCP_TOOL_INVENTORY=1` with enforcing Sentinel on a standalone host to guard the live catalog for managed Codex 0.166.0 sends, finite commands, and after-turn queue delivery. Policy receives `context.mcp_inventory_digest`, `mcp_inventory_servers`, and `mcp_inventory_tools`. The digest binds the native thread, worker, saved MCP selection, and observed definitions. The owner checks it again at native handoff. An unavailable or changed catalog holds the affected work. Review a changed catalog under a fresh operation key before retrying a failed send or release. This check covers turn admission. Tool calls inside an admitted turn use the provider's own runtime controls.

The owner also supplies `context.mcp_capabilities` with connected, required and missing server counts, an exposure digest over server and tool names, and a separate digest over the configuration and live definitions. Use [Sentinel's catalog policy generator](https://github.com/Aixand/sentinel/blob/main/docs/integrations/worker-access.md#restrict-the-live-mcp-catalog-for-managed-codex) to require exact tool names and review definition changes. A missing required server stops guarded dispatch even when the session digest matches.

For managed OpenCode 2.2.5 also set `CONVERSATION_MANAGER_OPENCODE_MCP_INVENTORY=1` on the process launching Conversation Manager before worker startup. The worker observes the actual captured stdio servers, including changes to the schema of a tool whose name stays the same. OpenCode calls on those connections require all active turns on the worker to have the same current catalog approval. Existing workers need a reviewed restart or replacement. See [OpenCode deployment and limits](https://github.com/Aixand/sentinel/blob/main/docs/integrations/worker-access.md#restrict-the-live-mcp-catalog-for-managed-opencode).

To include runtime evidence in the guarded inventory, set `CONVERSATION_MANAGER_RUNTIME_CAPABILITIES=1` on the worker launcher and replace existing workers. Require `context.runtime_capabilities` on both `conversation.send` and `conversation.queue_dispatch` in Sentinel. The worker checks the reviewed digest again at handoff. Codex reports confirmed permissions, verified managed skills and accepted thread instructions. OpenCode verifies its session rules and reads the managed instruction entry back. Require `instruction_delivery=entry_readback` when direct text verification is essential. Sentinel's `policy pin-runtime` command builds deny rules from one reviewed evidence object.

For standalone, local and paired Suite Chat and paired project launches with managed resources, Conductor retains a hash of the approved snapshot, provider, render and ordered skill digests under the original Sentinel authority. On a guarded turn it compares the live selection with the launch and any standalone fork receipts. Use `policy pin-runtime --require-launch` to reject missing launch evidence or `--launch-snapshot` to require a specific snapshot.

With inventory checks enabled, a managed Codex fork also requires a Sentinel decision on the parent's live inventory. Standalone forks of a managed selection require runtime evidence and the original approved launch. Suite verifies the retained snapshot and the worker checks the digest before creating a child. Captured Suite tools can request a fork of an owned Codex child through their original route. For captured starts with an inherited selection, Conductor uses the worker’s launch receipt for guarded sends and forks. It follows the recorded fork chain and binds a delegated task to its actual conversation ID for guarded sends. Suite checks the retained selection again at dispatch. See [fork policy setup](https://github.com/Aixand/sentinel/blob/main/docs/integrations/worker-access.md#review-a-managed-codex-fork-before-it-copies-history).

## Check Suite tools before dispatch

The same Conductor setting on Suite Server covers local managed Codex and OpenCode Chats enrolled with
`SUITE_CONDUCTOR_CHAT_ROUTE=1` and paired managed Codex and OpenCode Chats enrolled with
`SUITE_CONDUCTOR_PAIRED_CHAT_ROUTE=1`. Update Connect and Conversation Manager
on the companion before enabling review. The companion verifies the saved
session and directory and returns only digests, counts and bounded runtime labels. An older companion
that cannot attest the inventory blocks the turn. Send and finite command reviews use
the exact retained conversation. After-turn messages retain their required
inventory check and use Conductor's queue review, including projects without
queue limits or a quota check. A catalog change during release keeps the message
queued for a fresh review. When a message requires both quota and inventory,
Conductor waits for the quota freshness setting to be restored before
requesting a release review after a configuration change.

Suite Server also applies this check to an explicit `send_conversation_message`
from a scoped Suite tool contract saved with `SUITE_CONDUCTOR_CAPTURED_TOOLS=1`.
Use `context.source = suite_chat_tool`, the exact
`context.parent_conversation_id`, and `context.suite_tool_capture_digest` when
writing rules for the owned Codex child. Retrying an approved captured send
keeps its original route and review.

Captured `queue_conversation_message` requests with `mode: after_turn` keep
the same capture and child on their release decisions. Inspect the original
queue operation for its release review and outcome.

## Replace or fork a managed session

When supervision needs to replace a stopped managed Codex controller, it admits `conversation.resume` before preparing the next `conversation.send`. Resume policy sees `context.source` set to `supervision` along with the exact monitor ID, evaluation ID, revision, and generation. A denial or pending review holds the evaluation. Conductor rechecks the mandate before handing off the resume, retains its receipt for retries, and checks the restored worker's turn evidence before admitting the prompt. A project payer window can hold the evaluation while a replacement waits for capacity. Suite supervision keeps its Chat ID and uses a separate operation UUID for the new worker. A pinned supervisor retains its launch preset and original workspace. Conductor saves the replacement review separately from the launch review, revalidates it after a payer wait and clears the pending warning when the evaluation turn is accepted. A later tick reconciles a lost resume reply before sending the evaluation.

Standalone `fork` and captured Suite `fork_conversation` evaluate
`conversation.fork` against the source conversation in its current workspace.
Rules can require `context.quota_evidence_source` to be
`managed_conversation_fork`, apply an allowance floor, and check
`context.fork_through_turn_id`, `context.fork_access`, or
`context.fork_resource_snapshot_ref`. The owner verifies the same history
boundary and live quota before creating the child. Changes require fresh
admission. The accepted operation keeps its child ID on replay, and the child
starts its next turn through normal send admission.

With a Sentinel payer window enabled, each managed Codex fork reserves one
start on the parent worker's live paying route. The parent can fill that
window itself. Retry `provider_start_waiting` with the original operation ID
and approval. If a reply is lost, recover the same operation to find the
child or confirm a refusal. Missing route evidence blocks dispatch.

## Authorize paired Chat turns

With `SUITE_CONDUCTOR_PAIRED_CHAT_ROUTE=1`, a new managed Suite Chat on a paired Connect companion uses `context.source` set to `suite_chat_paired`. Policy sees `context.device_id`, `context.device_instance_id`, the pinned environment, the canonical workspace on the companion, and the requested access and selected model. An updated Connect companion and Manager SDKs can verify the model and included quota on the companion before starting the separate worker. The creation key retains the approval or owner receipt across restarts. After independent review, retry that same key with the original request.

Reopening a stopped chat on the same paired route evaluates `conversation.resume`. Rules can use the device facts, `context.resume_mode`, and the `managed_conversation_resume` evidence described in [session recovery](start-fallback.md). Reopening after review reuses the original operation and saved session. The companion verifies the pairing, workspace, session, and any approved quota proof before recovery. Suite adopts the restored session only after recovering the owner's receipt.

For an allowed enqueue, Conductor reads the [queue grant](https://github.com/Aixand/sentinel/blob/main/docs/guides/messages.md#limit-pending-conversation-messages) for that decision before contacting the worker. A missing decision or a failed lookup stops delivery. Only an explicit null grant from Sentinel confirms that there is no project limit. Other configured delivery checks still apply. A direct enqueue that failed with `policy_unavailable` keeps its failed receipt. Use a new operation ID after restoring the service.

For `conversation.send`, `context.model` is the model verified by the conversation worker or `null` if the route cannot verify it. Allow only the exact model identifiers the project approves when this evidence is required. During enforcement, Conductor passes the approved model to the owner, which can return `model_changed` before accepting a turn.

## Verify the model at delivery

For local Suite Chat after-turn messages, configure a bounded queue and grant both `conversation.queue` and `conversation.queue_dispatch`. The [per-provider queue policy](https://github.com/Aixand/sentinel/blob/main/src/sentinel/examples/suite-chat-queue-models.json) checks the current Antigravity, Claude or Copilot selection at dispatch. If the worker reports `model_changed` before accepting a turn, restore the approved model before expiry. Conductor retries the retained message with a new dispatch decision. A pending permission or question can pause the queue and requires an explicit resume after the reply.

Direct messages on opted-in local and paired Suite Chat routes also use `conversation.send`. Policy receives `context.source` as `suite_chat` or `suite_chat_paired`, plus the saved workspace and access. The paired route also supplies the saved device and companion instance. Retry the original message after independent review. Suite retains its key and approval, and the worker rechecks the approved model and any live quota proof before accepting the turn. Paired chat requires updated Suite and Connect companion builds for guarded sends.

Native slash commands on these routes use the saved worker's classification for the exact command and arguments. Commands that start a turn or activate Codex goal continuation use `conversation.send`. Commands that change a setting use `conversation.configure`. Other commands use `conversation.command`. Policy receives `context.command_name` and `context.command_effect` (`turn`, `continuation`, `setting`, or `control`). Arguments stay in the owner request and are bound to the decision by the request digest. After review, retry the same command, arguments, and key. The worker rechecks the classification and, for inference, the approved model and any live quota proof. Later turns that Codex starts on its own under an active goal require a separate owner contract.

Settings changes submitted from the Chat settings picker use `conversation.configure` on opted-in local and paired routes. Policy receives `context.setting_name`, `context.setting_value`, and the worker's `context.previous_setting_value`. This supports rules on both the requested setting and the transition. The original key keeps the pending approval across restarts. A change before review is redeemed requires a fresh decision. A change after admission returns `setting_changed` and requires a new operation key. Updated Suite, Conversation Manager, and Connect companion builds are required for paired settings changes.

When a managed Codex session retains a permission pin, captured worker grant or background agent limit, Conductor includes the original `context.turn_launch_decision_id` on replies and settings changes. Sentinel rechecks it even after approval. The [settings policy](https://github.com/Aixand/sentinel/blob/main/src/sentinel/examples/codex-settings-review.json) requires a retained launch and independent review for model, reasoning effort, service tier and mode changes. A completed receipt can still be recovered after revocation. Use the separate interrupt operation to stop a running turn.
