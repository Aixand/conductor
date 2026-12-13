# Conductor

Conductor coordinates operations across Aixand Suite and its specialized components.

## Workflow IR

Conductor owns the [Workflow IR Rust workspace](workflow/ir/README.md). It defines portable IR 0.1 and 0.2 and ships the existing validator, CLI, schemas, catalogs, and restricted Python compiler. Build it with Rust 1.95 or later.

```sh
cargo build --locked --manifest-path workflow/ir/Cargo.toml -p aixand-ir-cli --features frontend
python3 -B workflow/ir/scripts/package.py package --output /path/to/new-ir-artifact
```

Suite builds its workflow bridge and durable Runner against a local snapshot pinned to the Conductor source artifact. Its editor still uses the existing fixture paths. [IR development and verification](workflow/ir/docs/development.md)

For the optional Python SDK fixtures, prepare the SDK environment in Suite and set `AIXAND_IR_SDK_SITE_PACKAGES` to its absolute `site-packages` path when testing the Conductor workspace. [SDK environment setup](workflow/ir/docs/integrations/sdk.md#sdk-environment-and-first-run)

The [versioned authoring API](workflow/ir/docs/authoring.md) provides catalog discovery, validation, reference lookup, examples, and restricted Python compilation. Suite's workflow bridge uses the pinned authoring crate for its editor commands. Standalone clients can send the same requests through `aixand-ir author`.

Use [`@conductor/workflow-authoring`](packages/workflow/authoring/README.md) to build portable workflows in TypeScript and import or export them through the same Rust validator. The package includes a local CLI adapter, a verifier example, and a TypeDoc build.

Use [`@conductor/workflow-definitions`](packages/workflow/definitions/README.md) to publish, list, and resolve exact workflow revisions. Suite can admit runs by published reference when its local definition registry is configured. Runner captures the resolved definition with the job.

[`@conductor/workflow-composition`](packages/workflow/composition/README.md) expands reusable fragments into ordinary IR and prepares typed plans with exact child-definition references. The prepared-plan format is the authoring handoff for durable subworkflow execution in Phase 4F.

## Workflow Runner

Conductor owns the [Runner workspace](workflow/runner/README.md) alongside Workflow IR. The extracted Rust service and Python client use the existing CLI and IPC contracts. Suite builds its compatibility snapshot from the pinned combined source release. [Runner extraction and qualification](workflow/RUNNER.md)

Run `pnpm --silent workflow:mcp` to expose the same scoped workflow controls as the TypeScript facade over stdio. Set `CONDUCTOR_STATE_DIR` to the absolute operation journal directory, `WORKFLOW_RUNNER_HOME` to the absolute home of the running local Runner, and `CONDUCTOR_WORKFLOW_SCOPE` to the authorized workspace scope. Keep those settings stable when reconnecting. `CONDUCTOR_WORKFLOW_ROUTE` pins an explicit route ID when sharing an existing facade journal. Set `CONDUCTOR_WORKFLOW_DEFINITIONS_HOME` and `CONDUCTOR_IR_CLI` to enable submission by exact definition reference. Use `workflow_capabilities` to discover the selected runtime's capabilities and retain the original submission key for results, cancellation, amendments, event paging, and continuation controls.

`read_workflow_human_waits` lists approval requests for a workflow and its subworkflows. An operator-controlled MCP host can set `CONDUCTOR_WORKFLOW_RESPONDER` to enable `answer_workflow_human_wait` under the configured identity. [Workflow approval rules](packages/workflow/composition/README.md#human-approval-v3)

## Agent and conversation orchestration

The TypeScript [conversation service](packages/orchestration/conversation/src/index.ts) admits operations, enforces workspace scope, and keeps a SQLite journal of operation keys, owner receipts, and execution bindings. It uses the existing private Orchestration MCP host for local agent and conversation operations. Conversation Manager owns sessions and turns, Agent Manager and Undercurrent own native execution, and Connect owns pairing and remote execution access. The current Conductor adapter uses POSIX local IPC.

Build with Node.js 24 LTS and pnpm.

```sh
pnpm install
pnpm build
```

In an environment with Orchestration MCP and its `agents` and `conversations` extras installed, start the host with the groups your client needs. Native execution also requires Undercurrent. Managed prompt and MCP capture use the respective optional managers.

```sh
orchestration-mcp host --suite off --groups shared,conversations,queues,terminals --home /absolute/path/to/manager-host
```

Point Conductor at that host's connection descriptor. Use a separate private Conductor state directory and the workspace you want to authorize for launches.

```sh
export CONDUCTOR_MANAGER_DESCRIPTOR=/absolute/path/to/manager-host/connection.json
export CONDUCTOR_STATE_DIR=/absolute/path/to/conductor-state
export CONDUCTOR_WORKSPACE=/absolute/path/to/workspace

printf '%s\n' '{"provider":"codex"}' | pnpm --silent conversation targets
printf '%s\n' '{"operationId":"start-1","provider":"codex","environmentId":"<discovered environment_id>","cwd":"."}' \
  | pnpm --silent conversation start
printf '%s\n' '{"operationId":"send-1","conversationId":"<conversationId>","text":"Describe this workspace."}' \
  | pnpm --silent conversation send
printf '%s\n' '{"conversationId":"<conversationId>","turnId":"<turnId>"}' \
  | pnpm --silent conversation result
```

Use the returned conversation ID for `inspect` and `events`. Use `afterSequence` for event paging. A send receipt with status `accepted` identifies the turn. Read `result` after observing that turn settle. If launch or send is unconfirmed, call `operation` with the original `operationId` to reconcile through the recorded host. Reuse the same state directory and descriptor after restarting the client.

| Task | CLI commands |
| --- | --- |
| Observe and control a conversation | `attach`, `capabilities`, `resume`, `interrupt`, `steer`, `answer`, `close`, `fork` |
| Queue a message against an active turn and observe its delivery | `queue`, `delivery` |
| Launch and observe a native agent | `native-start`, `native-inspect`, `native-output`, `native-stop` |
| Start up to 32 native or structured launches | `batch` with `concurrency` from 1 through 8 and a `launches` array. Each member takes `mode` of `native` or `conversation` and its regular launch fields. The batch supplies stable member IDs. Submit the original batch to reconcile and continue it. |

Consult `capabilities` before using provider-dependent controls. An `attach` reads a live conversation, and a `resume` requests explicit recovery from that conversation's manager. A batch waits for confirmation of its current wave before dispatching the next one.

For a scoped stdio MCP server, run `pnpm --silent conversation:mcp` with the same environment. The SDK, CLI, and MCP use the same conversation service. Managed prompt and MCP selections take exact library identifiers and optional revisions. They are required by default. Use `required: false` to let launch proceed when an optional selection is unavailable or unsupported at capture time. The receipt retains skipped selections in `resourceWarnings`. Standalone clients can also pass an immutable skill export. Add trusted library or export directories through `CONDUCTOR_RESOURCE_ROOTS`, using the platform's path-list separator. The workspace is authorized by default.

## Aixand Suite project route

Set `SUITE_CONDUCTOR_CLI` on Suite Server to the absolute path of the built `packages/orchestration/conversation/dist/cli.js`. Set `SUITE_CONDUCTOR_NODE` if the server needs an explicit Node.js binary. Set `CONDUCTOR_MANAGER_DESCRIPTOR` and `CONDUCTOR_STATE_DIR` as above. Suite resolves the working directory from its registered project.

Send a `conductor-conversation` request through the authenticated Agents gateway. For example, the `args` for discovery are `{"projectId":"<registered project UUID>","command":{"name":"targets","provider":"codex"}}`. For managed launch resources, configure `PROMPT_MANAGER_HOME` and `MCP_MANAGER_HOME` on Suite Server as needed and pass resource identifiers in `command.resources`. Suite supplies the library paths.

For a paired remote Codex conversation, set `SUITE_CONDUCTOR_REMOTE_TARGETS` to a JSON object keyed by registered project UUID. Each value contains `deviceId`, `deviceInstanceId`, `profile`, `environmentId`, and `cwd` for an already paired companion. Pass `remote: true` in `args` for that conversation's subsequent calls, including operation recovery. Connect verifies the paired instance and remote workspace. This route uses the configured remote profile with read-only launch permissions. It supports launch, send, state, events, results, and owner-supported interrupt and approval responses.

### Local cutover for regular Suite Chat

Build Conductor and set these values in the local Suite Server environment before starting Suite.

```sh
export SUITE_CONDUCTOR_CLI=/absolute/path/to/conductor/packages/orchestration/conversation/dist/cli.js
export SUITE_CONDUCTOR_CHAT_ROUTE=1
```

The regular Chat UI and its existing API now send new local managed chat launches and mutations through Conductor. Suite continues to resolve profiles, capture permissions and resources, and read from its existing execution owner. This route uses Suite's embedded owner and its existing state home.

Conductor uses a private directory alongside Suite's chat database by default. Set `CONDUCTOR_STATE_DIR` to choose another directory for new chats. Each chat keeps the journal and execution owner selected at creation. Existing chats keep their original route and session identity.

To roll back new chat admission, set `SUITE_CONDUCTOR_CHAT_ROUTE=0` and restart Suite Server. Keep the Conductor CLI and original journal available for chats already admitted through Conductor. The dedicated project API and paired Connect route have their own configuration.

For a native Linux Server installer, build Conductor and prepare its portable runtime:

```sh
pnpm build
python3 -B scripts/runtime/package-suite.py --output /absolute/path/to/conductor-runtime
```

Pass that directory to Suite's `scripts/package-linux.py --package server --conductor-runtime /absolute/path/to/conductor-runtime`. The installer supplies the CLI and module paths, with journals in the selected Suite workspace. Workspace `config/runtime.env` can still select an existing external runtime or set `SUITE_CONDUCTOR_CHAT_ROUTE=0`. [Suite composition and managed downloads](../aixand-suite/docs/development/releases/composition.md)

### Independent Conductor release

Conductor has its own version in `package.json` and `installation.toml`. The product targets Linux x86-64 GNU, Apple silicon macOS, and Windows x64. The product carries its private Node runtime and exports the `conductor` command. Suite runs the same installed JavaScript modules with its packaged Node. Store workspace state separately from the product prefix.

Run from the Conductor root with pnpm dependencies installed. Set
`CONDUCTOR_NODE_ROOT` to the distribution pinned by
`scripts/runtime/dependencies.lock.json`. Use a fresh output directory for each
candidate.

```sh
suite="$(realpath ../aixand-suite)"
out="$(mktemp -d)"
python3 -B "$suite/scripts/dev/cli.py" --project "$PWD" package --product conductor --output "$out/artifact"
python3 -B "$suite/scripts/dev/cli.py" --project "$PWD" verify --artifact "$out/artifact" --install --report "$out/verification.json"
python3 -B "$suite/scripts/dev/cli.py" --project "$PWD" export-release --artifact "$out/artifact" --report "$out/verification.json" --output "$out/handoff"
python3 -B "$suite/scripts/release/product-bundle.py" conductor --handoff "$out/handoff" --output "$out/bundle"
(cd "$out/bundle" && sha256sum -- *.tar.gz > SHA256SUMS)
```

Pass the exact verified handoff to Suite's `package-linux.py` with
`--conductor-product`. Suite Shared can reuse the matching product-engine receipt.
Suite Isolated installs a private copy. Chat, workflow and Automation entry points
follow the selected product release, with their existing workspace state paths.

Use `qualify-product-update-engine.mjs --product conductor` in the Suite checkout
to qualify a newer Conductor release against a fixed Suite runtime. Supply the
previous product, the candidate archive and manifest, and the pinned `--ir-cli`.
The native qualification checks that Suite selects the new runtime, recovers the
original workflow receipt, and runs another workflow after the restart.
`--local-native` exercises the process with ephemeral trust in a disposable
workspace. Release admission uses the signed product catalog and qualification for
the exact Suite build. [Product delivery](../aixand-suite/docs/development/releases/products.md)

## Conversation delegation

Enable `tasks` and `conversations` on the existing standalone Orchestration MCP host. Configure that host with its Carrier service and provisionable database using `CARRIER_URL` and `CARRIER_DATABASE`. Use the same descriptor, workspace, and Conductor state directory for the parent and its assignments.

```sh
printf '%s\n' '{"operationId":"delegate-1","provider":"codex","environmentId":"<environment>","cwd":".","parentConversationId":"<owned parent conversation>","objective":"Summarize the pending changes."}' \
  | pnpm --silent delegation assign
printf '%s\n' '{"assignmentId":"<returned assignmentId>"}' \
  | pnpm --silent delegation result
```

The assignment receipt identifies the child conversation, assigned turn, and attempt after startup is confirmed. Use `delegation operation` with the original `operationId` to recover an unconfirmed assignment. Use `inspect` to distinguish execution progress from report acceptance, and `events` with `afterSequence` to page through accepted-report events. The result comes from the accepted Carrier report for that attempt. The same tools are available through the local stdio MCP server.

### Cancel a conversation assignment

Supply the recorded assignment and attempt IDs with a stable cancellation operation ID. Conductor resolves the exact child conversation and assigned turn from its journal.

```sh
printf '%s\n' '{"operationId":"cancel-review","assignmentId":"<assignmentId>","attemptId":"<attemptId>"}' \
  | pnpm --silent delegation cancel
printf '%s\n' '{"operationId":"cancel-review"}' \
  | pnpm --silent delegation cancellation
```

The cancellation receipt reports the operation status separately from `assignmentStatus` and `executionOutcome`. An accepted report wins if the owner committed it before recording cancellation intent. If cancellation wins, the owner rejects later reports for that attempt. The assignment can become `cancelled` after its assigned turn already completed. In that case `executionOutcome` remains `completed`.

After a lost reply, use `cancellation` to recover the receipt. If the request is still uncertain, repeat the original `cancel` request. Regular Suite Chat supports the same `cancel` and `cancellation` commands through `chat-delegation`. Local MCP exposes `cancel_delegated_task` and `inspect_delegation_cancellation`.

### Reassign a settled conversation assignment

Use the previous assignment’s recorded IDs, a new operation ID, and the target and objective for the replacement. Conductor requires a terminal assignment outcome and a terminal result for the exact previous turn. A report accepted while that turn is still running leaves the replacement on hold.

```sh
printf '%s\n' '{"operationId":"reassign-review","assignmentId":"<previous assignment>","attemptId":"<previous attempt>","provider":"codex","environmentId":"<environment>","cwd":".","objective":"Review the revised draft."}' \
  | pnpm --silent delegation reassign
printf '%s\n' '{"assignmentId":"<either assignment>"}' \
  | pnpm --silent delegation lineage
```

Each attempt can have one recorded replacement. The replacement inherits the recorded parent and its notification setting. It gets its own assignment, conversation, and Carrier report channel. Replacements launch as individual assignments, and group receipts keep their original members. Follow the replacement through `lineage` and read each report with its own assignment ID. A failed replacement admission keeps its operation receipt in the lineage.

If admission is unconfirmed, `operation` recovers the original receipt. Repeating the same `reassign` request can finish admission if the original request never reached the owner. Local MCP exposes `reassign_delegated_task` and `get_delegation_lineage`. For Suite Chat, use `reassign` and `lineage` in `chat-delegation`. Suite supplies the workspace and launch target for that chat.

### Adopt an existing assignment

Use the descriptor of the original execution owner. Supply its original delegation operation ID and the exact assignment and attempt IDs. Conductor verifies the retained conversation, assigned turn, working directory, and Carrier channel before binding the assignment to the current workspace journal.

```sh
printf '%s\n' '{"operationId":"adopt-review","sourceOperationId":"<original owner operation>","assignmentId":"<assignmentId>","attemptId":"<attemptId>"}' \
  | pnpm --silent delegation adopt
```

The same owner continues running the assignment and accepting its reports. Use the original assignment ID for `inspect`, `result`, `events`, and other scoped commands. Replay the adoption request with the same operation ID to retrieve its receipt. Standalone adoption records the assignment as parentless.

In the authenticated Suite Chat API, use `adopt` under the original parent chat’s ID. For `sourceOperationId`, use the operation ID the parent supplied to its Suite delegation tool. Suite verifies both the retained task association and the originating call. This works for a legacy local managed Codex chat and preserves its existing Chat route. The adoption keeps its original parent binding. Use `notify-parent` for an explicit report-ready notice after adoption.

### Parallel delegation

Use `assign-group` with an `operationId`, an optional `parentConversationId` shared by all members, an `assignments` array, and a `concurrency` limit. Each member takes the same target and objective fields as `assign`. A group supports up to 32 assignments and 1 to 8 simultaneous admissions. Already launched conversations can continue working while Conductor admits other children.

Use the group operation ID as `groupId` for `wait-group` and `collect-group`. An individual `wait` takes the `assignmentId`. Waits return the latest observed status at their deadline and leave child work running. Collection returns reports in assignment order with their attempt and Carrier receipt identifiers. Pass `offset` and `limit` to page through the collection. The result includes a `nextOffset` while more members remain.

Submit the original `assign-group` request to recover receipts and advance queued admissions. Unconfirmed admissions reserve their slots. Confirmed failures free their slots, and other members can start when capacity is available. Use the current Orchestration MCP host for parallel startup.

### Parent report notifications

Use `parentConversationId` and `notifyParent: true` on `assign` or `assign-group` to opt into a notification when a Carrier report is accepted. Run `pnpm delegation watch-parent-notifications` with the same scope and journal to deliver those notifications after the assigning client disconnects. The watcher uses the updated Orchestration MCP host and Conversation Manager.

```sh
printf '%s\n' '{"assignmentId":"<assignmentId>"}' \
  | pnpm --silent delegation notify-parent
printf '%s\n' '{"assignmentId":"<assignmentId>"}' \
  | pnpm --silent delegation parent-notification
```

`notify-parent` also supports an existing assignment with an accepted report and a recorded parent. A repeat uses the same notification identity. The notification carries the assignment and attempt IDs plus its Carrier message ID. Read the report body with `result`. When the parent is busy, Conversation Manager holds the notification for the next available turn and respects a paused queue. In the notification receipt, `accepted` means the queue retained the notification. `completed` identifies the exact parent turn that received it.

Conversation Manager keeps the 20 most recent delivered or removed items in each queue. If those records roll over before Conductor observes delivery, the notification can stay `accepted`. Conductor retains the exact parent turn once it records `completed`.

### Returning reports to regular Suite Chat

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

### Messages between assignments in a delegation group

A scoped standalone client can send a message on behalf of one confirmed assignment attempt to another in the same group. Use the group, assignment, and attempt IDs from `assign-group` and keep the operation ID stable across retries. Conversation Manager queues the message for the recipient's next available turn and applies the conversation's existing pause and approval behavior.

```sh
printf '%s\n' '{"groupId":"<groupId>","operationId":"review-draft","senderAssignmentId":"<sender assignment>","senderAttemptId":"<sender attempt>","recipientAssignmentId":"<recipient assignment>","recipientAttemptId":"<recipient attempt>","text":"The draft is ready for review."}' \
  | pnpm --silent delegation send-peer-message
printf '%s\n' '{"groupId":"<groupId>","operationId":"review-draft"}' \
  | pnpm --silent delegation peer-message
```

Use `peer-message` to recover the queue receipt and get `recipientTurnId` once delivery is observed. A reply uses a new operation ID, the original ID in `replyToOperationId`, and the original assignment attempts in reverse order. Wait for the original delivery receipt to show `completed` before replying. The matching MCP tools are `send_delegation_peer_message` and `inspect_delegation_peer_message`. Carrier continues to own accepted task reports.

### Agent-authenticated Carrier inboxes

Set `peerMessaging: true` on a new standalone `assign-group` request. The existing task MCP server gives each child access to a Carrier inbox under its own assignment attempt. Use the same group request when recovering admission.

| Child MCP tool | Use |
| --- | --- |
| `list_task_peers` | Read the task and attempt IDs of confirmed peers in the group. |
| `send_task_peer_message` | Supply the recipient's `recipient_task_id` and `recipient_attempt_id`, the message `text`, and a stable `operation_id`. Use the received Carrier message ID in `reply_to` to send a correlated reply. |
| `read_task_peer_messages` | Pull authenticated pending messages. Follow `next_after` through the scan, including pages where all entries were filtered. Begin each new scan at zero. |
| `acknowledge_task_peer_message` | Acknowledge an inbox entry by `carrier_message_id` after processing it. |

The sender comes from the child’s private Carrier credentials. The task MCP server checks group membership and exact attempts on send and read. Carrier retains messages while the recipient is offline. Agents pull this inbox when they run, and the scoped client route above can queue a message as a conversation turn.

## Automation and scheduling

Set `CONDUCTOR_STATE_DIR` to a private absolute directory and `CONDUCTOR_AUTOMATION_SCOPE` to the scope for this scheduler. Start `pnpm --silent automation serve` to poll triggers and dispatch occurrences. Run `pnpm --silent automation tick` for a single pass. Owner configuration follows the conversation and Runner setup above. Scheduled workflow runs require the definition registry and IR CLI. Supervision consumes admitted wakes when its regular worker runs.

Pass JSON on stdin to `create`, `revise`, `inspect`, `list`, `enable`, `disable`, and `cancel`. For example, schedule a managed conversation to start every hour in an approved environment.

```sh
printf '%s\n' '{"key":"hourly-agent","timing":{"intervalSeconds":3600},"target":{"kind":"conversation","reference":"<environment_id>","input":{"provider":"codex","environmentId":"<environment_id>","cwd":"."}}}' \
  | pnpm --silent automation create
```

Keep the returned schedule ID and revision. Use `inspect` with `{"id":"<schedule_id>"}` for occurrence history and downstream receipts. Use `{"id":"<schedule_id>","expectedRevision":1}` with `disable` to stop new admissions from that revision. Cancel previously admitted operations through their recorded owner. Set `CONDUCTOR_AUTOMATION_TARGET_LIMITS` to a JSON object such as `{"workflow":4,"conversation":2}` to share a concurrency cap across schedules in the same scope and owner route. Use the same limits on every worker for that scope.

For authenticated webhook triggers, configure `CONDUCTOR_WEBHOOK_CHANNELS_FILE` for both the scheduler and the optional `pnpm --silent automation serve-webhooks` listener. To let a schedule wake an approved Work Manager policy, register the policy with `pnpm work schedule-dispatch` and `onAutomation: true`, then use its policy key as the `work` target reference.

## Agent-facing orchestration MCPs

Use `pnpm --silent conversation:mcp` for the configured Manager or Connect conversation route. Standalone terminal and delegation tools appear when the local Manager host advertises those capabilities. Use `pnpm --silent workflow:mcp` for the configured Runner route and exact workflow definitions. Both entries provide scoped operation listing and bounded waits.

Run `pnpm --silent orchestration:mcp` with the comma-separated `CONDUCTOR_MCP_GROUPS` granted to that connection. Set the same owner configuration as the corresponding CLI.

| Group | Host settings |
| --- | --- |
| `authoring` | Set `CONDUCTOR_IR_CLI` to the absolute IR executable. Set the workflow definitions home and scope to add revision lookup. Set `CONDUCTOR_MCP_PUBLISH_DEFINITIONS=1` for a trusted publisher connection. |
| `supervision` | Set the state directory, workspace, and local Manager descriptor. This group performs operator monitor controls. |
| `evaluation` | Use this group in a dedicated connection. The trusted host supplies `CONDUCTOR_MCP_EVALUATION_CONTEXT` with the assigned `monitorId`, `conversationId`, `turnId`, and `authority`. The token stays in host configuration. |
| `work` | Set the Work Manager Python, database, workspace, actor, and Work scope along with the execution owner settings. |
| `automation` | Set the state directory, automation scope, and configured source and target routes. Start the scheduler worker to dispatch occurrences. |
| `operations` | Set `CONDUCTOR_STATE_DIR`, `CONDUCTOR_OPERATIONS_SCOPE`, and the authorized owner routes. Set `CONDUCTOR_MCP_OPERATION_CONTROLS=1` to expose cancellation to that connection. |

To inventory a connection's tools and JSON Schema, run `node scripts/mcp-manifest.mjs orchestration` with the same environment. Use `conversation` or `workflow` to inspect the other entry points. Suite's opt-in `SUITE_CONDUCTOR_CAPTURED_TOOLS=1` applies to newly captured tool contexts.

## Unified operation management

Build Conductor and set `CONDUCTOR_STATE_DIR` to a private absolute directory. Set `CONDUCTOR_OPERATIONS_SCOPE` to the trusted workspace or application scope, then configure the owner routes you want that scope to read. The projection defaults to the state directory. Set `CONDUCTOR_OPERATIONS_VIEW_HOME` to store it in a separate private directory.

```sh
printf '%s\n' '{"kind":"workflow","limit":20}' | pnpm --silent operations list
printf '%s\n' '{"id":"<operation-id>","condition":"settled","timeoutMs":5000}' | pnpm --silent operations wait
printf '%s\n' '{"id":"<operation-id>","after":0}' | pnpm --silent operations events
```

Use a returned `op_` ID for common reads. Keep the owner-qualified references when using native tools or looking up related operations. `inspect` refreshes the view, `result` pages the exact owner response, and `controls` shows retained cancellation receipts. An acknowledged cancellation is tracked independently of observed settlement. When an event page reports a retention gap, refresh the operation and continue replay from `gap.resumeAfter`.

Suite can read workflow activity on the authenticated jobs connection. Configure the [local Conductor workflow route](../aixand-suite/workflow/RUNNER_SOURCE.md#local-suite-cutover), set `SUITE_CONDUCTOR_OPERATIONS_MODULE` to the built `packages/orchestration/operation-management/dist/local.js`, and set `SUITE_CONDUCTOR_OPERATIONS_HOME` to a private projection directory. On the authenticated Agents connection, set `SUITE_CONDUCTOR_OPERATIONS_CLI` to the corresponding built `dist/cli.js` to read activity for one local Chat. Both routes require `SUITE_CONDUCTOR_OPERATION_CONTROLS=1` to accept cancellations.

```json
{"id":"workflow-list","op":"activity","args":{"action":"list","input":{"kind":"workflow","limit":20}}}
```

```json
{"id":"<request-uuid>","op":"chat-activity","args":{"chatId":"<chat-uuid>","action":"list","query":{"limit":20}}}
```

To let Automation consume an operation's lifecycle events, configure its host with the same authorized owner settings and set `CONDUCTOR_AUTOMATION_OPERATION_SCOPE` to the projection scope. Use `conductor-operation` as the source kind and the `op_` ID as its reference.

## Verification

```sh
pnpm check
pnpm test
```

To run the offline integration against the existing Suite host and managed Connect fixture, set `CONDUCTOR_SUITE_ROOT` to the Suite checkout and `CONDUCTOR_FIXTURE_PYTHON` to its prepared Python executable before running `pnpm test`. For the authenticated WebSocket integration, set `AIXAND_TEST_CONDUCTOR_ROOT` to this checkout and run the Suite Server Agents end-to-end test.
