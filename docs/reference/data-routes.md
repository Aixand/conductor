# Conversation data routes and history

To restrict conversation delivery, set `CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE` on the enforcing host to an operator-controlled absolute path. Each workspace needs one entry for its Sentinel project and working directory. Use the SHA-256 of the UTF-8 JSON string for the resolved directory. Give each destination one matching owner route, provider and environment. Include a device ID and instance for paired delivery or a profile and runtime for native Manager CLI delivery.

```json
{
  "workspaces": [{
    "projectId": "sample-project",
    "workingDirectory": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    "classification": "internal",
    "destinations": [{
      "ownerRoute": "manager-native-cli",
      "provider": "codex",
      "environmentId": "work-environment",
      "native": {"profile": "work", "runtime": "direct"}
    }]
  }]
}
```

Replace the sample values with the exact launch facts. For the Manager CLI, use `direct`, `undercurrent` or `codex-live` as applicable and configure `AGENT_MANAGER_CONDUCTOR_CLI`. A missing or ambiguous entry prevents delivery. The allowlist complements the Sentinel decision for each operation. Changing the file invalidates a prepared native launch. Live attachment requires a matching destination and a resume decision. Stop remains subject to its own authorization.

For delegated conversations, each worker needs a grant for the chosen destination from its own directory and any parent and predecessor directories. Use the same classification in every matching entry. Group members are checked when their slot opens. A captured Suite Chat tool must provide the original Chat launch for a worker, direct terminal or delegated terminal task. Grant the selected destination from the Chat directory as well as the target directory. Peer messages and parent reports require both the sender and receiver directories to grant the receiving destination. Conductor rechecks the route at queue release, even without a quota probe. Restore the original Sentinel authority to process queued work after a restart. A classified operation cannot proceed without launch evidence for all contributing workspaces.

For supervised sends, steering and queue operations, grant the receiving destination from both the supervisor’s directory and the target’s directory under the same classification. Conductor resolves the supervisor’s original launch from the evaluation, including across recorded forks. Missing launch evidence blocks the handoff. [Queue release](supervised-delivery.md) checks both grants again before dispatch.

## Classify native history

To classify native history access and transfers, set `CONDUCTOR_SENTINEL_NATIVE_HISTORY_CLASSIFICATION_FILE` on the trusted Manager host to an absolute JSON file owned by the workspace operator. The file identifies the same canonical workspace as `CONDUCTOR_WORKSPACE`. List each source by provider and environment. Grant each class to a specific provider, runtime, environment and profile. Omitting `provider` selects OpenCode. Omitting `runtime` selects direct execution. Existing OpenCode grants therefore stay limited to their original route.

```json
{
  "workspace": "/absolute/path/to/workspace",
  "sources": [
    {"provider": "opencode", "environmentId": "source-id", "classification": "internal"},
    {"provider": "claude", "environmentId": "original", "classification": "internal"}
  ],
  "destinations": [
    {"provider": "opencode", "runtime": "direct", "environmentId": "destination-id", "profile": "review", "classifications": ["internal"]},
    {"provider": "claude", "runtime": "undercurrent", "environmentId": "target", "profile": "review", "classifications": ["internal"]}
  ]
}
```

An unlisted source, mismatched provider or runtime, different workspace, or missing destination grant blocks access before a new view or import. Sentinel receives `context.data_classification`, `context.data_classification_source`, and `context.data_classification_digest` and can apply stricter rules to the labeled transfer. The decision and any review bind the classification to the exact source, destination, and checkpoint. Conductor rereads the file before returning authorization. Agent Manager checks the same file digest before access and at queued handoff. After any file edit, prepare queued continuations again. The private file digest stays with the owner. Sentinel receives the classification digest for the selected route. See [reviewing classified history](https://github.com/Aixand/sentinel/blob/main/docs/integrations/conversations.md#review-classified-native-history).

Linux cross-environment continuations that reuse original history evaluate `conversation.history_access`. Rules can use the source environment, destination environment and profile, saved workspace, native session ID, history identity digest, and `context.history_mode` (`codex-linux-history`, `claude-transcript-path`, or `copilot-session-link`). The owner checks the retained history files before publishing the view or route and again before dispatch, including queued Undercurrent launches. These decisions cover access to original history alongside the applicable launch policy.

## Authorize Suite reads

The local Suite **Background activity** panel uses `suite-conversation-read` with `source=suite_chat` under `CONDUCTOR_SENTINEL_CONVERSATION_ACCESS=1`. Configure enforcing Sentinel credentials, `CONDUCTOR_WORKSPACE` and `SUITE_CONDUCTOR_CLI`. The panel selects only the current Chat and one of `conversation.inspect_background`, `conversation.read_background_agent` or `conversation.read_background_process`. Agent and process reads include the selected ID. Only the release phase is valid for this route. Reviews cannot cross between panel and tool requests. The panel has no dependency on a captured MCP host.

For captured local Chat tools, set `SUITE_CONDUCTOR_CAPTURED_TOOLS=1`, `CONDUCTOR_SENTINEL_CONVERSATION_ACCESS=1`, the enforcing Sentinel credentials and `SUITE_CONDUCTOR_CLI` before creating the Chat. Both retained directories must be inside `CONDUCTOR_WORKSPACE`. The private `suite-conversation-read` command checks the selector and both scopes. Suite requests `conversation.share_read` before accessing another Chat outside its ownership or crossing project or directory boundaries. Provider history on the final ordinary native Codex page needs `conversation.read_native_transcript` before provider access.

Each view has a separate release operation, including `conversation.read_history` and `conversation.read_supervision_history`. Match `source=suite_chat_tool` and `read_phase=release` in the context. Suite supplies a keyed fingerprint and size for the buffered response up to 256 KiB. The CLI checks the enforcing actor, project, captured tool, retained references and exact intent on every retry. Repeat the same tool request after review. A changed response needs a fresh decision.

With `CONDUCTOR_SENTINEL_CONVERSATION_ACCESS=1` and `SUITE_CONDUCTOR_CLI` set to this built conversation CLI on Suite Server, the Session Library evaluates `conversation.read_native_transcript` before reading a saved Codex or OpenCode page. Policy sees the saved workspace, Suite project, provider, environment, history revision digest, page cursor and limit, and `context.view` (`display` or `raw`). Suite resolves scope from the registered project or a trusted `CONDUCTOR_WORKSPACE` configured on the Server. To release a reviewed page, retry it from the transcript reader after independent approval. Suite rechecks the provider files and workspace before returning the result.

The same setting governs the provider-backed history in local managed Codex Chat. Match `context.source` equal to `suite_chat` and `context.view` equal to `provider`. Approval binds to the chat, the retained SDK execution and provider connection, and the Suite workspace and project. Chat reevaluates access during refresh, shows journal activity while approval is pending or denied, and limits its search index to journal activity.
