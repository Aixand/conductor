# Read local workflow and Chat activity

For workflow activity, use the [operations CLI](operations.md) with an absolute `WORKFLOW_RUNNER_HOME` and the original `CONDUCTOR_WORKFLOW_SCOPE`. If the submitting host set `CONDUCTOR_WORKFLOW_STATE_DIR` or `CONDUCTOR_WORKFLOW_ROUTE`, use the same values so the [local workflow source](../../packages/orchestration/operation-management/src/local.ts) can find the journal and Runner route.

On Suite's authenticated Agents connection, use [`chat-activity`](https://github.com/Aixand/aixand-suite/blob/main/apps/server/agent-bridge/application/services/conductor_conversation.py) on the original local Chat owner. Set `SUITE_CONDUCTOR_OPERATIONS_CLI` to the absolute path of the built `packages/orchestration/operation-management/dist/cli.js`. Set `SUITE_CONDUCTOR_OPERATION_CONTROLS=1` to enable cancellation on this route.

```json
{"id":"<request-uuid>","op":"chat-activity","args":{"chatId":"<chat-uuid>","action":"list","query":{"limit":20}}}
```

To let Automation consume an operation's lifecycle events, configure its host with the same authorized owner settings and set `CONDUCTOR_AUTOMATION_OPERATION_SCOPE` to the projection scope. Use `conductor-operation` as the source kind and the `op_` ID as its reference.
