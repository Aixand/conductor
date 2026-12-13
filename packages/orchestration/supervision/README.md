# Conductor supervision

The supervision service retains a scoped mandate, exact watch evidence, one current evaluation per monitor, and stable action keys. The existing Conversation Service owns invocation and turn receipts. The supervisor's checkpoint stays staged until the owner records a successful result for the exact evaluation turn.

When an evaluation ends with an unconfirmed action, the service saves a receipt check and looks up the original operation in the background. Checks survive host restart and use passive owner reads. A checkpoint held for receipts takes effect once those receipts are confirmed under the same mandate and evaluation generation.

For the standalone local route, set `CONDUCTOR_MANAGER_DESCRIPTOR`, `CONDUCTOR_WORKSPACE` and an absolute private `CONDUCTOR_STATE_DIR` using the same settings as the conversation CLI. An optional `CONDUCTOR_AUTHORITY` selects the same workspace scope for both services. Run `pnpm build` and start `pnpm --silent supervision serve` to reconcile watches and evaluations. `supervision tick` performs one observation and reconciliation pass.

The `create` command takes a stable `key` and a `mandate`. Here is a monitor for an already recorded target turn and a separate supervisor conversation.

```json
{
  "key": "review-release-check",
  "mandate": {
    "title": "Review the release check",
    "instruction": "Read the observed result and record whether the release criteria passed.",
    "completionCriteria": "The retained check reports its outcome.",
    "supervisor": { "conversationId": "existing-supervisor-id" },
    "watches": [
      { "kind": "conversation_turn", "conversationId": "target-id", "turnId": "accepted-turn-id" }
    ]
  }
}
```

The TypeScript service also accepts a scoped conversation send receipt, a Runner job with its original submission key and exact job ID, or a delegation with its exact assignment and attempt. The trusted host supplies scoped Workflow Control and Delegation Service readers for those source kinds. A delegated report is retained independently of the conversation's final text.

Use `{ "kind": "conversation_history", "conversationId": "target-id" }` to watch successive settled turns and requests for approval or input. The watch starts at the current history cursor by default. Set `includeExisting` to replay retained observations. The conversation owner supplies a bounded projection from its durable history, so live replay buffer gaps preserve these observations.

An embedding host can supply `observationOwners.carrier.observations` with Suite's passive Carrier observation contract. A `carrier_inbox` watch uses the authorized mailbox ID and retains the dataset and message cursor. `includeExisting` opts into retained messages. Observations preserve Carrier delivery acknowledgments and Suite inbox preferences.

A `timer` watch takes `at` as Unix milliseconds, `intervalSeconds` (30 seconds to 365 days), or both. With just an interval, the first deadline is one interval after registration. The shared Automation Scheduler keeps the deadlines and occurrence receipts. On restart or resume, a recurring timer delivers one overdue occurrence and advances to the next future interval. A one-shot watch becomes inactive after delivery.

A mandate with no watches queues an initial evaluation. With watches, set `evaluateOnCreate` to `true` to also evaluate immediately. New directions and operator resumes queue a wakeup. These wakeups record the reason to evaluate. Completion still requires evidence from an observed operation.

`inspect`, `activity`, `evidence`, `action` and `evaluation` read only the selected monitor's records. `checkpoint` and `follow-up` are trusted local host operations. They require the current evaluation's monitor, evaluation, conversation, and turn IDs. A follow-up must target a conversation authorized in `followUpTargets`. Each accepted follow-up adds a watch for its exact turn.

Suite Server opens the same service through its authenticated Command bridge when `SUITE_CONDUCTOR_CLI` points to the built Conversation CLI and the sibling Supervision build is present. Suite keeps its own chat and project associations and provides the captured conversation and Carrier owner routes over inherited private IPC. A captured supervisor tool sends the token for its evaluation while Suite supplies the active provider turn. The service checks both before accepting a checkpoint, changing watches, or sending an authorized follow-up.

An optional `assignment` records the project or group for a set of explicit watches. To delegate supervision, the root mandate must configure a supervisor launch and a `nesting` policy with `maxDepth` and `maxChildren`. `spawn-child` inherits the launch, assignment, and selected targets from that mandate. A child's evaluations also count toward its ancestor budgets. Parent pause or changed directions revoke descendant evaluations under the previous authority. Child completion, cancellation, and escalation produce retained parent evidence.

Set `allowSteering` and authorize the conversation in `followUpTargets` to enable `steer`. It records the exact active turn and a durable action key before calling Conversation Manager.

`escalate_monitor` delivers to a linked parent by default. Suite can enable human delivery when creating the monitor with `allowHumanEscalation`. The host captures the workspace's Carrier mailbox identity at creation and uses the same delivery key when reconciling a lost response.
