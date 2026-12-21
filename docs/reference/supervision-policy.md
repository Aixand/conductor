# Govern supervision and automation

The supervision host evaluates `supervision.create`, `supervision.spawn_child`, `supervision.create_work_escalation`, `supervision.launch`, `supervision.evaluate`, and the monitor operator controls. Fresh external supervisor actions use their own `supervision.*` operation, such as `supervision.follow_up` or `supervision.workflow_intervention`. The request binds the monitor and exact evaluation revision, generation, and turn. Conductor checks that authority again after Sentinel responds. Previously dispatched actions can still be reconciled from owner receipts. Governed monitor activity includes Sentinel decision references.

For [independent evaluation review](https://github.com/Aixand/sentinel/blob/main/docs/operations/monitoring.md#review-an-evaluation-before-the-supervisor-receives-its-prompt),
publish a review rule on `supervision.evaluate`. The monitor records the
review separately from launch approval. While waiting, it keeps the same
evaluation ID and saved prompt. The next tick after approval checks the
original policy authority, the prompt digest and the live mandate before
submitting the prompt. Keep the supervision database and Sentinel project
configuration available when restarting the host.

Standalone managed Codex supervisor launches use separate Sentinel operation keys for `supervision.launch` and `conversation.start`. Set `CONDUCTOR_SENTINEL_APPROVAL_OPERATION` to the key shown in the review you are redeeming. Conductor retains the outer launch review with the original evaluation and revalidates it against current policy after a payer wait. If the inner startup also requires review, supply its configured approval when retrying.

## Govern schedules and occurrences

The automation host evaluates `automation.create`, `automation.revise`, `automation.enable`, `automation.disable`, and `automation.cancel` before schedule changes. These requests expose the bound target, expected revision, timer and cadence, concurrency, and event source where applicable. Exact creation retries return the retained schedule. A revision leaves a policy decision reference in schedule inspection. The host evaluates `automation.dispatch` again before a fresh owner dispatch. An occurrence denied before dispatch retains its policy decision reference and failure reason. Approval waits and uncertain dispatches retain their occurrence keys for reconciliation. Schedule policies can inspect `context.failure_threshold`. Re-enabling a suspended schedule uses `automation.enable` with the exact suspension reason and occurrence ID for independent review.

Set `CONDUCTOR_SENTINEL_AUTOMATION_ACCESS=1` on the CLI or orchestration MCP
host and publish `automation.list` and `automation.inspect` to govern schedule
reads. An inspection includes the exact retained schedule, trigger, and one
page of occurrence history. Reviews bind the scope, revision, page bounds, and
a digest of the returned page. Sentinel receives the digest and query metadata.
Use `CONDUCTOR_SENTINEL_APPROVAL_OPERATION` and
`CONDUCTOR_SENTINEL_APPROVAL_ID` to redeem a reviewed request. Request a new
review when the page changes. Repeating a creation or requesting a state that
already holds also releases the schedule. With protected reads, this requires
`automation.inspect` for the current definition. The review includes
`replay_command`, the revision and the definition digest. It cannot release
a different revision or an occurrence history page.

For administrators with a registered principal, the host retains a Sentinel
grant on each creation, revision and re-enablement. The scheduler can run as a
separate service in the same project. Grant it the handoff, capacity and
review operations described in [scheduled handoff configuration](https://github.com/Aixand/sentinel/blob/main/docs/reference/identity.md#authorize-a-scheduled-handoff).
The dispatch decision checks the administrator as `initiator` and the
scheduler as `principal`. Retrying creation requires the original service.
For an enrolled schedule, a no-op state change or release of a later revision
also requires `automation.inspect` even if general read protection is off.

The delegation host evaluates `delegation.assign_group`, `delegation.assign`, `delegation.adopt`, `delegation.reassign`, `delegation.cancel`, `delegation.peer_message`, and `delegation.notify_parent`. Each group member passes its own launch check. An approval wait preserves the member's key for a later submission of the group. Peer message policy sees both exact assignment attempts and the message size. Conductor confirms that both attempts are current, active, and free of a cancellation request before enqueueing. Parent notifications bind to the accepted Carrier report and its recorded parent. Receipt recovery uses the original owner operation identity.
