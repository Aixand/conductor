# Conversation delegation

Use delegation to assign a task to a worker conversation and retrieve its report. Set up the [conversation host](conversations.md) first. For multiple workers, see [parallel assignments](delegation-groups.md).

A retry of a governed assignment, group, adoption, replacement, cancellation, peer message or parent notification needs the original enforcing Sentinel client. New journal claims retain the client's identity while waiting for approval or capacity. When a decision exists, Conductor checks the live credential against it before recovering the mutation. A direct retry of a group member must also establish the group decision. For registered clients, include `verifyDecisionPrincipal` on the same service as `evaluate` and grant the relevant `delegation.*` operations individually. Independent inspection uses the configured read policy.

Enable `tasks` and `conversations` on the existing standalone Orchestration MCP host. Configure that host with its Carrier service and provisionable database using `CARRIER_URL` and `CARRIER_DATABASE`. Use the same descriptor, workspace, and Conductor state directory for the parent and its assignments.

```sh
printf '%s\n' '{"operationId":"delegate-1","provider":"codex","environmentId":"<environment>","cwd":".","parentConversationId":"<owned parent conversation>","objective":"Summarize the pending changes."}' \
  | pnpm --silent delegation assign
printf '%s\n' '{"assignmentId":"<returned assignmentId>"}' \
  | pnpm --silent delegation result
```

When a Sentinel payer window is full, an individual `assign` or `reassign` returns `pending` with `provider_start_waiting`. Repeat the same command and `operationId` after capacity opens. Include the same approval if one was required. For a replacement, keep the original predecessor IDs. A waiting request has no new worker yet. If dispatch may have reached the owner, inspect the operation first. Conductor keeps the slot reserved until it can prove whether the worker started.

The assignment receipt identifies the child conversation, assigned turn, and attempt after startup is confirmed. Use `delegation operation` with the original `operationId` to recover an unconfirmed assignment. Use `inspect` to distinguish execution progress from report acceptance, and `events` with `afterSequence` to page through accepted-report events. The result comes from the accepted Carrier report for that attempt. The same tools are available through the local stdio MCP server.

When Carrier seals a task report refusal, `inspect` exposes `reportRefusal` with the attempt and Sentinel decision IDs. `events` includes `task.result.refused`. The assignment remains active until the owner confirms its execution has finished. A transport failure can leave the report outcome unknown, so those reads only show a refusal when Carrier confirms it.

When Carrier requires its own acknowledgment review, `inspect` returns `reportAcknowledgmentReview` for the accepted Carrier message. `events` includes `task.result.acknowledgment_review`. Approve or reject that request in Sentinel. The owner retries the exact approval across restart and sets `reportAcknowledged` after Carrier confirms the acknowledgment.

Set `CONDUCTOR_SENTINEL_DELEGATION_ACCESS=1` to govern delegated reads. Grant `delegation.inspect` for status and `delegation.read_events` for report receipt events. Both `result` and an individual `wait` use `delegation.read_report`, because either can return the report body. The policy binds to the exact assignment attempt and, for a wait, its timeout. Use `read_report:<assignment-id>` as the approval operation key. Group status waits use `delegation.wait_group`. Collection uses `delegation.read_group_reports`, with its own approval for the requested page and the retained membership and attempts on that page.

Delegation receipt and lineage grants use `delegation.inspect_operation`, `delegation.inspect_cancellation`, `delegation.read_lineage`, `delegation.inspect_parent_notification`, and `delegation.inspect_peer_message`. The private Suite route uses `delegation.list_children` for its scoped child listing.

## Cancel a conversation assignment

Supply the recorded assignment and attempt IDs with a stable cancellation operation ID. Conductor resolves the exact child conversation and assigned turn from its journal.

```sh
printf '%s\n' '{"operationId":"cancel-review","assignmentId":"<assignmentId>","attemptId":"<attemptId>"}' \
  | pnpm --silent delegation cancel
printf '%s\n' '{"operationId":"cancel-review"}' \
  | pnpm --silent delegation cancellation
```

The cancellation receipt reports the operation status separately from `assignmentStatus` and `executionOutcome`. An accepted report wins if the owner committed it before recording cancellation intent. If cancellation wins, the owner rejects later reports for that attempt. The assignment can become `cancelled` after its assigned turn already completed. In that case `executionOutcome` remains `completed`.

With Sentinel configured, Conductor binds cancellation to the delegation owner's current control revision. Approval covers the exact attempt, assigned turn, and revision. The owner compares the revision in the SQLite transaction that records cancellation intent, alongside Carrier report acceptance. If another action or a report changes the assignment first, the owner returns a failed `state_changed` receipt. Requests already accepted by the owner can resume using their original key and revision. Upgrade the orchestration owner alongside Conductor to use governed cancellation.

After a lost reply, use `cancellation` to recover the receipt. If the request is still uncertain, repeat the original `cancel` request. Regular Suite Chat supports the same `cancel` and `cancellation` commands through `chat-delegation`. Local MCP exposes `cancel_delegated_task` and `inspect_delegation_cancellation`.

## Reassign a settled conversation assignment

Use the previous assignment’s recorded IDs, a new operation ID, and the target and objective for the replacement. Conductor requires a terminal assignment outcome and a terminal result for the exact previous turn. A report accepted while that turn is still running leaves the replacement on hold.

```sh
printf '%s\n' '{"operationId":"reassign-review","assignmentId":"<previous assignment>","attemptId":"<previous attempt>","provider":"codex","environmentId":"<environment>","cwd":".","objective":"Review the revised draft."}' \
  | pnpm --silent delegation reassign
printf '%s\n' '{"assignmentId":"<either assignment>"}' \
  | pnpm --silent delegation lineage
```

Each attempt can have one recorded replacement. The replacement inherits the recorded parent and its notification setting. It gets its own assignment, conversation, and Carrier report channel. Replacements launch as individual assignments, and group receipts keep their original members. Follow the replacement through `lineage` and read each report with its own assignment ID. A failed replacement admission keeps its operation receipt in the lineage.

Conductor pins the predecessor's control revision and includes it in `delegation.reassign` policy evaluation. The execution owner verifies the exact settled turn and claims the predecessor in the same transaction that records the replacement intent. Separate Conductor journals using that owner share the claim. A stale revision or competing operation fails before a replacement worker or Carrier channel is created. Upgrade the owner alongside Conductor to enforce the shared claim on new replacements.

To keep the worker on the original provider, environment and exact directory, publish Sentinel’s [replacement target rule](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation.md#keep-a-replacement-on-the-previous-workers-destination). It covers parentless workers, group members and adopted Suite tasks. The earlier decision must contain target evidence. The parent directory rule alone allows a different directory under that parent.

For [runtime continuity](https://github.com/Aixand/sentinel/blob/main/docs/guides/delegation.md#limit-a-replacement-workers-runtime-permissions), set `model` on the original assignment and each replacement. Local Suite Chat accepts this field on `assign` and `reassign`. During adoption the private owner checks the model against the original task, worker launch, native thread and first prompt. The stricter rule also prevents a replacement from widening the worker’s access, background work, goal settings or permission to share managed resources.

If admission is unconfirmed, `operation` recovers the original receipt. An exact `reassign` retry can finish admission if the request never reached the owner or if the owner retained the reservation without recording a launch. Once a launch is recorded, recovery uses the original task. Completed SDK startup and send receipts can restore its exact conversation and turn without starting another worker. Local MCP exposes `reassign_delegated_task` and `get_delegation_lineage`. For Suite Chat, use `reassign` and `lineage` in `chat-delegation`. Suite supplies the workspace and launch target for that chat.

## Adopt an existing assignment

Use the descriptor of the original execution owner. Supply its original delegation operation ID and the exact assignment and attempt IDs. Conductor verifies the retained conversation, assigned turn, working directory, and Carrier channel before binding the assignment to the current workspace journal.

```sh
printf '%s\n' '{"operationId":"adopt-review","sourceOperationId":"<original owner operation>","assignmentId":"<assignmentId>","attemptId":"<attemptId>"}' \
  | pnpm --silent delegation adopt
```

The same owner continues running the assignment and accepting its reports. Use the original assignment ID for `inspect`, `result`, `events`, and other scoped commands. Replay the adoption request with the same operation ID to retrieve its receipt. Standalone adoption records the assignment as parentless.

In the authenticated Suite Chat API, use `adopt` under the original parent chat’s ID. For `sourceOperationId`, use the operation ID the parent supplied to its Suite delegation tool. Suite verifies both the retained task association and the originating call. This works for a legacy local managed Codex chat and preserves its existing Chat route. The adoption keeps its original parent binding. Use `notify-parent` for an explicit report-ready notice after adoption.

## Limit managed Codex background agents

With enforcing Sentinel and a standalone Manager host, publish the [capacity policy](https://github.com/Aixand/sentinel/blob/main/docs/integrations/chat-controls.md#limit-background-agents-in-a-managed-codex-session) and supply `maxBackgroundAgents` on the CLI or MCP request. For example, to allow at most one Codex agent in a new session, run this from the Conductor checkout.

```sh
printf '%s\n' '{"operationId":"bounded-1","provider":"codex","environmentId":"<environment>","cwd":".","maxBackgroundAgents":1}' | pnpm --silent conversation start
```

Use an integer from 0 through 200. Zero disables native agent spawning. Omit the option to use the inherited limit or provider defaults when policy permits. Child assignments, group members and replacements can lower an inherited ceiling. To change a submitted request, use a new operation ID. A lost launch reply can be recovered by repeating the original request, including the limit.

This requires the updated Conversation Manager with native Codex 0.166.0 or later. The limit applies per session. Use delegation tree limits and group concurrency to constrain separate Manager jobs. For managed Suite Chats, the operator sets `SUITE_CONDUCTOR_CODEX_MAX_BACKGROUND_AGENTS` or `SUITE_CONDUCTOR_PAIRED_CODEX_MAX_BACKGROUND_AGENTS` on Suite Server. Enable the matching [governed Chat route](https://github.com/Aixand/sentinel/blob/main/docs/integrations/chat-controls.md#limit-background-agents-in-a-managed-codex-session). The limit stays with the original Chat through approval, lost replies and worker replacement. Local assignments and captured tools inherit it. To limit new Suite supervisors independently, set `SUITE_CONDUCTOR_SUPERVISOR_CODEX_MAX_BACKGROUND_AGENTS` on Suite Server before creating the monitor. Payer windows and workspace permissions are separate controls. For read-only paired project starts, set `SUITE_CONDUCTOR_PROJECT_CODEX_MAX_BACKGROUND_AGENTS` on Suite Server. The companion must confirm the same limit for both a direct launch and one reserved against a payer window. Use the original operation key for receipt recovery. OpenCode does not accept this option.

## Delegate selected managed resources

With an enforcing standalone Manager host, set `allowResourceDelegation: true` on a native Codex start with an explicit `permissionMode` and managed instructions or skills. See the [Sentinel destination policies](https://github.com/Aixand/sentinel/blob/main/docs/integrations/suite-access.md#delegate-selected-instructions-and-skills). Keep both services on the same workspace, owner route, journal and Sentinel authority.

```ts
const child = await delegations.assign({
  operationId: "review-worker",
  parentConversationId: parent.conversationId,
  provider: "codex",
  environmentId,
  cwd: ".",
  objective: "Review the release checklist",
  permissionMode: "read-only",
  inheritResources: { instructions: true, skills: ["audit"] },
})
```

Omit an entry to leave it out. Skill names must be unique and in the original order. The child uses the saved rendering even if the prompt library changes. A changed skill export blocks handoff. Each member of a group can request its own subset. A task needs its own `allowResourceDelegation: true` to share resources with an active descendant. A replacement cannot expand the previous selection. Use the original environment, exact directory and either the same preset or read-only. For [captured Suite workers](https://github.com/Aixand/sentinel/blob/main/docs/integrations/suite-access.md#share-reviewed-resources-with-captured-chat-workers), enable `SUITE_CONDUCTOR_CODEX_RESOURCE_DELEGATION=1` when creating a pinned local Codex Chat with Suite tools. The captured `start_conversation` and `delegate_conversation_task` tools accept `inherit_resources` in the original workspace. Conductor checks the original selection separately from the full Chat launch, which includes Suite guidance. Each child needs its own destination decision and cannot share the grant further.

## Pin managed Codex permissions

With enforcing Sentinel and a standalone Manager host, pass `permissionMode` on a Codex start, assignment, group member or replacement. The supported presets, in increasing order of access, are `read-only`, `workspace-write`, `workspace-auto` and `full-access`. A parent or previous attempt with a pin limits the worker to the same or a narrower preset. Omit the field to inherit. Use the [workspace review policy](https://github.com/Aixand/sentinel/blob/main/docs/integrations/worker-access.md#require-review-for-codex-workspace-writes) to deny missing pins and require independent approval for writes.

For example, start the controller with `"permissionMode": "workspace-write"`. Give an assignment its `parentConversationId` and `"permissionMode": "read-only"`. A replacement inherits read-only access even when the controller has write access. Changing the requested preset requires a new operation key. A named parent must have a verified pin to grant a preset to its children.

With enforcing Sentinel, a standalone managed Codex assignment that has no explicit or inherited preset runs **read-only**. This includes parentless assignments and group members. Conductor requires a matching `codex_worker_restriction` decision and the owner checks the sandbox before delivering the task. Replacements and nested workers keep the restriction. Omit `permissionMode` on retries. The restriction grants no authority to pin a descendant, resume a worker or change providers. For writable work, start a new assignment with a reviewed preset and use a pinned controller if you specify a parent. Unpinned controller starts keep their existing defaults.

Conversation Manager compares Codex’s reported sandbox and approval policy with the exact requested preset. Check the native sandbox configuration if a launch is uncertain. In particular, an unconfigured Windows home can report read-only access for a requested workspace-write launch.

When forking or resuming a pinned standalone conversation, keep enforcing Sentinel enabled. Conductor uses the original start decision even for a fork of a fork. The Manager host verifies the saved workspace, environment and preset before dispatch and checks the resulting thread before recording success. Use `resumeMode: "attach"` when a replacement worker would be unacceptable. See [fork and resume review](https://github.com/Aixand/sentinel/blob/main/docs/integrations/worker-access.md#review-pinned-codex-forks-and-resumes) for the database upgrade, handling older starts and optional independent review.

A standalone managed Codex fork with a pinned preset or background limit retains its own decision as well as the original launch. Use the [fork decision](https://github.com/Aixand/sentinel/blob/main/docs/integrations/worker-access.md#review-pinned-codex-forks-and-resumes) to withdraw a single branch. The host checks the latest fork receipt for nested forks, restores, guarded turns, queue releases and delegation. A missing or pre-upgrade branch decision requires a new fork from the authorized root.

For [local Suite Chat](https://github.com/Aixand/sentinel/blob/main/docs/integrations/suite-access.md#pin-local-suite-chat-workers), the server can pin the resolved preset when creating a managed Codex Chat. Conductor records the approved start in the Chat journal and checks the parent receipt before dispatching captured tool calls or direct assignments. Adopting a captured task requires its original launch evidence. A replacement inherits that worker’s restrictions. The Windows delegation CLI uses the same private framed standard streams as the Chat startup relay.

For a managed Codex worker launched by a pinned local Chat through the captured `start_conversation` tool, Conductor traces forks back to the original worker. A fork or resume checks both the Chat and worker decisions with Sentinel. Keep the original captured tool route and journal. The [fork and resume rules](https://github.com/Aixand/sentinel/blob/main/docs/integrations/worker-access.md#review-pinned-codex-forks-and-resumes) apply to the worker’s preset. A pending payer window or review can be retried with the same operation ID.

An explicit local Chat resume or an automatic reopen of a stopped worker must match the completed creation receipt in the same Chat scope and owner route. Conductor sends the original decision to Sentinel and verifies the exact conversation ID in the resume receipt. Keep the original journal and enforcing credentials available. The [optional resume policy](https://github.com/Aixand/sentinel/blob/main/docs/integrations/worker-access.md#review-pinned-codex-forks-and-resumes) requires independent review for writable replacements. Retry the original action after review or a payer wait.

For [paired Suite Chat](https://github.com/Aixand/sentinel/blob/main/docs/integrations/suite-access.md#pin-paired-suite-chat-workers), the paired route supplies the prepared device, instance, workspace and access preset. Each companion must support pinning. An approved creation can be retried with the original key after a server restart. If the reply was lost, check the original creation status. A companion receipt with a missing or changed preset cannot confirm that Chat. A paired start grants no local child scopes.

For a pinned paired restore, keep the completed `connect-create:<chat-id>` receipt in the same journal and update Suite Server, Connect, Conversation Manager and Sentinel together. After `sentinel init`, older grants without paired identity evidence require a fresh reviewed launch. Conductor presents the original decision, Chat, device and companion instance for `conversation.resume`. Retry the same action after approval or a payer wait. If the companion loses its reply, reopen the same Chat to reconcile its original operation.

A [pinned Suite supervisor](https://github.com/Aixand/sentinel/blob/main/docs/integrations/suite-access.md#pin-suite-supervisor-access) keeps its original launch authority and evaluation. Conductor retains `supervision.launch` and `conversation.start` approvals separately. After a restart, an approved evaluation can continue under its original operation key once payer capacity is available. A direct assignment requires the completed supervisor receipt and inherits the approved mode. The monitor receives no captured worker grant.

## Restrict managed OpenCode worker tools

When Sentinel enforces standalone delegation, OpenCode 2.2.5 workers receive the task text and can call only the managed Carrier result tool. Include the necessary context in the objective. Native file, shell, web, peer and subagent tools are unavailable on this route. Group members and replacements use the same limit. Switching providers requires a new independent assignment.

Upgrade Sentinel and Conversation Manager before Conductor. Conductor requires a matching `opencode_worker_tools` decision and Conversation Manager checks the native session permissions and task report channel. See the [guard for legacy clients](https://github.com/Aixand/sentinel/blob/main/docs/integrations/opencode.md#limit-delegated-opencode-tools-to-task-reporting).
