# Shared processes and MCP servers

## Reload MCP on a managed shared Codex process

The private standalone Suite owner must use `SUITE_CONDUCTOR_SENTINEL_SHARED_PROCESS_CONFIG` to load a private JSON file with the Sentinel `url`, a same-project operator `token`, and `workspaces` mapping canonical workspace paths to allowed Conductor scope digests. To obtain a digest for the current Conductor configuration, run the following command in the configured host environment.

```sh
node --input-type=module -e '
  import { createHash } from "node:crypto";
  import { realpathSync } from "node:fs";
  const workspace = realpathSync(process.env.CONDUCTOR_WORKSPACE);
  const scope = JSON.stringify([process.env.CONDUCTOR_AUTHORITY ?? "standalone", workspace]);
  console.log(createHash("sha256").update(JSON.stringify(scope)).digest("hex"));
'
```

Configure Sentinel policy for `conversation.shared_process_reload` on the affected conversations. With the normal enforcement client configured, call `pnpm conversation shared-process-impact` or the `inspect_shared_process_impact` MCP tool with a retained `conversationId`. The result records the complete idle roster and its `impact_digest`. By default, the affected conversations must belong to this Conductor scope. A private pool enrollment can opt in to review across scopes.

Call `pnpm conversation reload-shared-process` or the `reload_shared_conversation_process` MCP tool with that `conversationId`, a stable `operationId`, and the digest as `expectedImpactDigest`. If Sentinel requests review, include each review as `{conversationId, approvalId}` in `approvals` and retry the same intent. The owner rechecks the entire roster and the current decisions before handing off the reload. Repeat the exact request to recover a retained receipt after a lost response. A changed roster requires fresh inspection and authorization.

The native lifecycle is qualified on Linux, macOS, and Windows with Codex `0.166.0`. Windows requires compatible Suite, Conversation Manager, and local-runtime builds. The owner verifies the selected provider process on its private Windows socket and checks that the provider supports managed daemon shutdown before admitting conversations. Reviewed stop completes after the exact provider exits and its Windows Job has no remaining processes.

### Gracefully stop a managed shared Codex process

Configure `conversation.shared_process_stop` in Sentinel. The same impact preview exposes `stop_impact_digest` when the running owner supports a verified stop. Pass that digest as `expectedImpactDigest` to `pnpm conversation stop-shared-process` or the `stop_shared_conversation_process` MCP tool. The owner requires separate stop decisions for every affected conversation, verifies that the native process is idle, seals that exact process against new work, and requests one graceful shutdown.

If the initial result is uncertain, repeat the same stop intent to read the durable receipt. Completion means the owner confirmed native cleanup and exit. Saved conversations can be restored through the existing explicit resume operation.

### Restart a managed shared Codex process

Configure `conversation.shared_process_restart` in Sentinel. Use the impact preview's `restart_impact_digest` as `expectedImpactDigest` for `pnpm conversation restart-shared-process` or the `restart_shared_conversation_process` MCP tool. The request needs restart authorization for each affected conversation. Set the optional `restart_quota_max_age_seconds` in the private shared process configuration to enforce retained provider quota on each replacement.

The broker captures each saved configuration, waits for confirmed graceful shutdown, and restores the same native threads into one new pool. It confirms the new epoch and complete roster before publishing the replacement bindings. Repeat the exact restart request to continue an unresolved restore. Each new restore dispatch checks the original approvals against current Sentinel policy.

## Reconnect a named MCP server on OpenCode

Configure `conversation.mcp_reconnect` in Sentinel and enroll the workspace in the private Suite owner configuration described above. Policy can match `context.mcp_server_name`. The owner requires a managed OpenCode 2.2.5 worker with idle native sessions. Every loaded conversation on a shared worker must belong to the current Conductor scope and the same Suite project, or be explicitly enrolled in a shared pool.

Run `pnpm conversation mcp-reconnect-impact` or call `inspect_named_mcp_reconnect` with `conversationId` and the captured `serverName`. Then run `pnpm conversation mcp-reconnect` or call `reconnect_named_mcp_server` with those fields, a stable `operationId`, and the returned `impact_digest` as `expectedImpactDigest`. For a single conversation, retry with its `approvalId` after any independent review. When the preview includes `affected_conversation_ids`, keep each independent review in `approvals` as `{conversationId, approvalId}` as the command requests them. The Suite owner verifies the complete set of current decisions and the native worker rechecks the roster, selections, and runtime before reconnecting.

Repeat the same operation to read its receipt after an interrupted response. A completed receipt confirms the native reconnect request using the existing registration. Read live inventory for the resulting connectivity. A changed runtime or selection requires fresh inspection and a new operation.

### Review an OpenCode reconnect across Conductor scopes

Use the `cross_scope_pools` configuration below to enroll every loaded conversation and its original scope and Sentinel project. The reconnect preview includes `affected_conversation_scopes` for the enrolled conversations. All scopes use the same Suite owner and Sentinel origin.

1. Inspect the named server in the initiating scope. Keep the returned `impact_digest` and choose an `operationId`.
2. In every other participating scope, run `pnpm conversation authorize-mcp-reconnect` or call `authorize_named_mcp_reconnect` for each of its affected conversations. Supply its `conversationId`, the initiating `initiatorConversationId`, the original `operationId`, `serverName`, and `expectedImpactDigest`. Retry with `approvalId` after independent review when requested.
3. In the initiating scope, pass every returned `{conversationId, decisionId}` in `decisions`. Use `approvals` for its own affected conversations. Suite rechecks each configured Sentinel partition and the native owner verifies the same loaded roster before reconnecting.

Removing enrollment revokes authority for new reconnects on that roster. The initiating scope can still recover an existing receipt using the exact operation key and digest.

## Review a shared pool across Conductor scopes

Each scope keeps its own Conductor journal and Sentinel client credential. Use the same private Suite owner and Sentinel origin for the participating scopes. Add `cross_scope_pools` to the private owner JSON. Each array entry names the canonical native working directory as `cwd`, maps every retained conversation ID to its Conductor scope digest in `members`, and maps each digest to its Sentinel `project_id` and operator `token` in `scopes`. The owner verifies the exact current roster and its retained scope assignments before offering the maintenance preview. A roster change requires a fresh enrollment and review.

1. In the initiating scope, inspect a locally retained conversation. Choose a stable `operationId` and save the impact digest for the intended action.
2. In each other affected scope, invoke `pnpm conversation authorize-shared-process` or `authorize_shared_conversation_process` for every local member. Pass its `conversationId`, the original `initiatorConversationId`, `operationId`, `expectedImpactDigest`, and `action`. If Sentinel requests independent review, retry with the approved `approvalId`. The command returns `{conversationId, decisionId}`.
3. In the initiating scope, pass those returned pairs in `decisions` to the original reload, stop, or restart command. Use `approvals` for independent reviews of the initiating scope's own conversations. The Suite owner rechecks each decision against its original project and scope before taking action.

Removing an enrollment withdraws maintenance authority for its affected members until they are enrolled again with their retained scope and project. The initiating scope can still replay a completed receipt with the exact original operation key and digest.
