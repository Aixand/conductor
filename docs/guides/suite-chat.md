# Route Suite Chat through Conductor

## Configure local Chat

Build Conductor and set these values in the local Suite Server environment before starting Suite.

```sh
export SUITE_CONDUCTOR_CLI=/absolute/path/to/conductor/packages/orchestration/conversation/dist/cli.js
export SUITE_CONDUCTOR_CHAT_ROUTE=1
```

The regular Chat UI and its existing API now send new local managed chat launches and mutations through Conductor. Suite continues to resolve profiles, capture permissions and resources, and read from its existing execution owner. This route uses Suite's embedded owner and its existing state home.

## Authorize and meter turns

To budget local managed Codex Chat, enable Sentinel enforcement and use the [project meter settings](suite-projects.md) on Suite Server. The same estimates apply to local Chat, [paired Chat](#paired-chat-spending) and paired project sends and releases. Each send, finite command, steer, and released after-turn message needs enough remaining project capacity. A queued message waits for admission at dispatch. An accepted steer shares the original turn's terminal usage receipt.

For local and paired Chats, Conductor verifies the original queue ID, revision, delivery operation and admission decision again before charging an automatic turn after a queued send. Keep the original worker’s [queue evidence](https://github.com/Aixand/manager-suite/blob/main/conversation-manager/docs/message-queues.md#inspect-and-reconcile) available. Missing or changed evidence delays the additional charge.

The local Chat meter also checks for automatic Codex continuations after the original send settles. Keep Suite Server running and retain the local owner history and earlier payer credentials after a transfer. Each verified successor counts against its original payer, even if a later send uses another project. This is accounting after execution and can exceed a budget.

Retry an interrupted request with its original key. The bridge checks receipts in the background and resumes pending checks after restart, even if nobody reopens the chat. Keep the original owner, journal, project, worker actor, meter actor, and cost currency available. Changing these bindings or removing the meter blocks new metered deliveries. A separate billing report finalizes projected costs. Continuing commands require a separate turn budget. The embedded owner supports [local payer enrollment and attested estimates](#enroll-a-local-suite-chat-payer).

## Preserve the journal during a rollback

Conductor uses a private directory alongside Suite's chat database by default. Set `CONDUCTOR_STATE_DIR` to choose another directory for new chats. Each chat keeps the journal and execution owner selected at creation. Existing chats keep their original route and session identity.

To roll back new chat admission, set `SUITE_CONDUCTOR_CHAT_ROUTE=0` and restart Suite Server. Keep the Conductor CLI and original journal available for chats already admitted through Conductor. The dedicated project API and paired Connect route have their own configuration.

## Package the Server runtime

For a native Linux Server installer, build Conductor and prepare its portable runtime:

```sh
pnpm build
python3 -B scripts/runtime/package-suite.py --output /absolute/path/to/conductor-runtime
```

Pass that directory to Suite's `scripts/package-linux.py --package server --conductor-runtime /absolute/path/to/conductor-runtime`. The installer supplies the CLI and module paths, with journals in the selected Suite workspace. Workspace `config/runtime.env` can still select an existing external runtime or set `SUITE_CONDUCTOR_CHAT_ROUTE=0`. [Suite composition and managed downloads](https://github.com/Aixand/aixand-suite/blob/main/docs/development/releases/composition.md)

## Enroll a local Suite Chat payer

Configure the [strict private owner and project meter](../reference/chat-metering.md#require-a-payer-enrollment) on Suite Server. Set `CONDUCTOR_SENTINEL_TURN_PAYER_REQUIRED=1` and, for independent forecasts, `CONDUCTOR_SENTINEL_TURN_ESTIMATE_SOURCE` before enrollment. Use these settings for local managed Codex Chats, owned Codex children, [local Claude SDK Chats](../reference/chat-metering.md#meter-local-claude-chat-prompts) and [local Copilot SDK Chats](../reference/chat-metering.md#meter-local-copilot-chat-prompts). For the device owner, follow [paired Chat spending](#paired-chat-spending). Enrolled local Chat and captured children also support [reviewed transfers](../reference/chat-metering.md#transfer-an-enrolled-payer).

From Suite's built `apps/server` directory, run `node dist/agents/chat-payer-cli.js owner --chat CHAT_ID`. After the administrator grants the owner, run `enroll` with the same Chat ID and the enrollment operator token supplied only to that process. Use `status` to check the revision. Add `--child SDK_EXECUTION_ID` for a captured child.

When a forecast is missing or stale, run `node dist/agents/chat-payer-cli.js estimates --chat CHAT_ID`. Each request identifies the exact send, steer or queued delivery. Supply `--after` with any returned `nextAfter` value to continue. Have the estimator [attest the exact subject](https://github.com/Aixand/sentinel/blob/main/docs/guides/admission.md#attest-a-managed-conversation-turn-estimate) and retry the original request. The release worker retries queued messages. An attestation leaves all approval and budget checks in effect.

For a payer change, configure `SUITE_CONDUCTOR_SENTINEL_TURN_PROJECTS` on the server and operator host. Run `transfer-propose` with the current revision and a stable request key. Obtain independent source review, have the destination operator run `transfer-accept` and complete any required destination review. Resolve outstanding deliveries before the original owner operator runs `transfer-apply`. Conductor verifies the destination meter and checks the resulting revision through the destination client. Suite preserves the original credentials for other Chats and selects the destination for the transferred Chat's new turns and settlement. Retry a lost apply reply with its exact proposal digest, transfer ID and original revision.

Keep the original project, client and meter available for receipt recovery after a transfer. Suite records their identities for each enrolled Chat delivery and each accepted or uncertain paired project operation. A retry with the same key uses those identities and reads current tokens from private configuration. New turns use the destination. A paired project request refused before dispatch during handover can retry after confirmation. For an older operation with no retained payer, inspect the original owner before sending again.

## Captured Chat tool spending

Set `SUITE_CONDUCTOR_CAPTURED_TOOLS=1` alongside the [local Chat settings](#configure-local-chat) before creating a Chat with Suite tools. Use an enforcing Sentinel client and the [project meter](suite-projects.md). Allow the `suite_chat_tool` source in the applicable policies. Direct sends and after-turn releases require a current Codex MCP inventory, including when the standalone inventory flag is off. Policies can check `context.suite_tool_capture_digest` and `context.parent_conversation_id`.

Each owned Codex child keeps a separate journal scope. Children inherit the capture’s base Sentinel authority and project limits. An individually reviewed payer transfer can move future spending for one enrolled child. Direct steering and guidance on tool completion reserve capacity against the exact active turn. An after-turn message reserves capacity when released. A revoked capture can inspect accepted receipts and settle usage. It cannot start another turn.

Retry an interrupted send with the same key. If a send predates meter enrollment, inspect its original receipt before issuing a new metered request. A capture created without a Conductor route needs a new Chat to make metered calls. The captured contract excludes slash commands. Use the original funded route for delegated work.

## Paired Chat spending

Set `SUITE_CONDUCTOR_PAIRED_CHAT_ROUTE=1` on Suite Server and configure the same [project meter](suite-projects.md) and enforcing Sentinel client as for local Chat. Update Connect and Conversation Manager on the paired device before turning on spending checks. Keep the client and meter credentials on Suite Server. The companion needs access to its original profile and workspace.

For enrolled paired Chats, set `CONDUCTOR_SENTINEL_TURN_PAYER_REQUIRED=1` on Suite Server and configure the private dispatcher on the device. Use the same [operator commands](#enroll-a-local-suite-chat-payer) with the paired Chat ID. The companion verifies the original scope, owner, thread, operation and payer revision against the Sentinel reservation. It records a definitive refusal before returning it to Suite. After a budget refusal, restore capacity and use a new request key. A reviewed transfer preserves the device owner and changes the project for future turns.

Keep the original paired device and its saved history available for automatic Codex continuations. The bridge checks these turns separately after the original delivery has settled. Connect confirms the original receipt and matching counter delta without sending messages or configuration to the meter. Late charges stay with the payer of the original turn. As with local Chat, this can expose an overage after execution.

A new metered Chat requires thread verification from its first delivery. The companion rechecks the session and native Codex thread at dispatch. Steering also requires the original active turn and attempt. Guidance queued for tool completion waits for the captured tool and reserves supplemental capacity on that turn. A message queued for the next turn reserves its own estimate when released.

If the connection drops, retry with the same request key. The bridge can settle an accepted delivery from the companion's stored receipt without reading the transcript. After an approved worker replacement on the same thread, the companion can recover usage from the previous SDK session. A different device instance or native thread cannot supply that receipt. Missing evidence keeps the hold pending.
