# Agent and conversation orchestration

The TypeScript [conversation service](../../packages/orchestration/conversation/src/index.ts) admits operations, enforces workspace scope, and keeps a SQLite journal of operation keys, owner receipts, and execution bindings. It uses the private Orchestration MCP host for local agent and conversation operations. Conversation Manager owns sessions and turns, Agent Manager and Undercurrent own native execution, and Connect owns pairing and remote execution access. POSIX uses a Unix socket. Windows requires a Suite host with the mutually authenticated `aixand.local/2` IPv4 loopback transport and private descriptor files. Restart the host with a compatible Suite and local-runtime build to connect from Windows.

[Build the TypeScript workspace](../getting-started/installation.md#build-the-cli-and-mcp-servers) before connecting to a host.

## Start a local host

In an environment with Orchestration MCP and its `agents` and `conversations` extras installed, start the host with the groups your client needs. Native execution also requires Undercurrent. Managed prompt and MCP capture use the respective optional managers.

```sh
orchestration-mcp host --suite off --groups shared,conversations,queues,terminals --home /absolute/path/to/manager-host
```

## Start a conversation and send a turn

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

## Inspect or control a session

Use the returned conversation ID for `inspect` and `events`. Use `afterSequence` for event paging. A send receipt with status `accepted` identifies the turn. Read `result` after observing that turn settle. If launch or send is unconfirmed, call `operation` with the original `operationId` to reconcile through the recorded host. Reuse the same state directory and descriptor after restarting the client.

| Task | CLI commands |
| --- | --- |
| Observe and control a conversation | `attach`, `capabilities`, `resume`, `interrupt`, `steer`, `answer`, `close`, `fork` |
| Queue a message against an active turn and observe its delivery | `queue`, `delivery` |
| Launch and observe a native agent | `native-start`, `native-inspect`, `native-output`, `native-stop` |
| Start up to 32 native or structured launches | `batch` with `concurrency` from 1 through 8 and a `launches` array. Each member takes `mode` of `native` or `conversation` and its regular launch fields. The batch supplies stable member IDs. Submit the original batch to reconcile and continue it. |

Consult `capabilities` before using provider-dependent controls. An `attach` reads a live conversation, and a `resume` requests explicit recovery from that conversation's manager. A batch waits for confirmation of its current wave before dispatching the next one.

## Review a batch launch

The [Sentinel batch policy](https://github.com/Aixand/sentinel/blob/main/src/sentinel/examples/conversation-batch.json) checks the request size and concurrency before launch. Capacity applies per member. A completed batch can contain failed members. A final policy refusal records `policy_denied` and its `policyDecisionId` in the corresponding member. Inspect each result in input order. Conductor verifies the current batch limit on retry and before the next wave.

The [optional batch review](https://github.com/Aixand/sentinel/blob/main/src/sentinel/examples/conversation-batch-review.json) holds the whole request before the first launch. A member review returns a pending batch with the current wave's results. Inspect each pending member's `approvalId` and `error.code`. A member awaiting its first approval can have a null `ownerOperationId`. Approve or reject each request independently and retry the same ordered batch with the original key and Sentinel identity. Conductor retains each review across restarts and provider waits. Reusing that key with another identity or different input fails. If an outage interrupts a wave, retry after recovery to retrieve earlier receipts.

A member waiting on provider capacity keeps its owner key. If Sentinel later refuses that exact launch, Conductor can [close the wait](https://github.com/Aixand/sentinel/blob/main/docs/integrations/conversations.md#limit-parallel-conversation-launches) and continue with the next member. A reservation that arrived first needs an owner receipt. A retry cannot withdraw it or free the slot based on a missing reply.

For a scoped stdio MCP server, run `pnpm --silent conversation:mcp` with the same environment. The SDK, CLI, and MCP use the same conversation service. Managed prompt and MCP selections take exact library identifiers and optional revisions. They are required by default. Use `required: false` to let launch proceed when an optional selection is unavailable or unsupported at capture time. The receipt retains skipped selections in `resourceWarnings`. Standalone clients can also pass an immutable skill export. Add trusted library or export directories through `CONDUCTOR_RESOURCE_ROOTS`, using the platform's path-list separator. The workspace is authorized by default.
