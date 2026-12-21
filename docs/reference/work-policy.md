# Govern Work Manager operations

The Work host evaluates `work.run`, `work.review`, `work.record_result`, `work.report_progress`, `work.complete`, `work.reopen`, `work.escalate_blocker`, `work.propagate_pause`, and `work.propagate_cancel`. Conductor captures Work Manager's scoped context and binds execution policy to the exact work item, version, assignment, and selected execution route. Completion policy receives the Work Manager verification and acceptance states. An approved completion binds to one exact request, and a retained completion receipt can be read again with current owner state. The operation result includes policy decision references alongside work execution and writeback receipts.

## Reopen or override an item

To reopen completed work with a current accepted outcome, call `pnpm work reopen` or the `reopen_work_item` MCP tool with `key`, `workItemId`, `expectedVersion`, `acceptanceId`, and a required `reason`. Publish an enforcing `work.reopen` policy for the eligible operator. Approval binds the exact item, acceptance, prior version, reason, and configured owner route. Use the same key and inputs after a lost reply to recover the original owner activity receipt. Work Manager verifies the exact version and acceptance in the same transaction and applies its configured reopen status and normal blocker rules. The installed Work Manager backend must support `reopen_work_item(expected_acceptance_id=...)`.

Use `pnpm work override-work` with a JSON request on standard input, or call the `override_work_item` MCP tool with the same request. Both require a stable `key`, a `reason`, and a `change` containing the `workItemId` and `expectedVersion`. For a blocker waiver, set `change.kind` to `blocker` and include `blockerId` and `expectedBlockerVersion`. For a disposition override, set `change.kind` to `disposition` and include `fromDisposition` and `toDisposition`.

Publish enforcing policies for `work.waive_blocker` and `work.override_disposition`, scoped to eligible operators. Use `REQUIRE_APPROVAL` with `independent_reviewer` to require a separate reviewer. The Work Manager backend must support `waive_work_blocker` and `override_work_disposition`. It checks the reviewed versions in the write transaction, applies the exact change, and records the reason in its activity log. A blocker waiver clears only the specified explicit blocker. Replay the same key and request after an uncertain reply to recover the owner activity ID. If the target changes before the override is applied, submit the current versions under a new key for evaluation.

For a one-item assignment-policy exception, set `change.kind` to `assignment` and include `assignmentId`, `expectedAssignmentVersion`, `fromActorId`, and `toActorId`. Publish `work.override_assignment` with independent review for eligible operators. Conductor checks `reviewed_independently` in the requesting actor's Sentinel approval status. The Work Manager backend must support `override_work_assignment`. It checks both versions in the write transaction, ends the named assignee period, and creates one replacement assignment for an active actor in the same workspace. The receipt includes the replacement assignment ID and version.

## Change an assignment or accept an exception

For ordinary assignee changes, use `pnpm work change-assignment` with JSON on standard input, or call `change_work_assignment` in MCP. Supply `key`, `reason`, and a `change` containing `workItemId`, `expectedVersion`, and `toActorId`. Set `change.kind` to `assign` to create an assignee period. Set it to `reassign` and include `assignmentId`, `expectedAssignmentVersion`, and `fromActorId` to replace an assignee. Publish enforcing `work.assign` and `work.reassign` policies for eligible operators and targets. Work Manager verifies the Work item and assignment versions in the write transaction. A successful receipt contains `createdAssignment` or `replacementAssignment`. Retry with the same key and inputs to recover that receipt.

For a reviewed acceptance exception, use `pnpm work review-acceptance-exception` or `review_work_acceptance_exception` to read the current assessed outcome. Then use `pnpm work accept-with-exception` or `accept_work_outcome_with_exception` with a stable key, item version, definition revision, current acceptance ID, assessment and result IDs, verification digest, and a reason. Configure Sentinel `work.review_acceptance_exception` for the scoped read and `work.accept_with_exception` to require an independent reviewer. Work Manager checks the item version, assessed outcome and verification digest in its acceptance transaction. Repeat the same key and request to recover the exact acceptance activity after an uncertain reply. This route records outcome acceptance with a reviewed exception. Ordinary verification and blocker requirements still govern lifecycle completion. Install a Work Manager backend with `get_acceptance_exception_target` and the guarded `accept_work_outcome_with_exception` operation.

## Authorize reads

Set `CONDUCTOR_SENTINEL_WORK_ACCESS=1` to govern inspection of Work Manager
items, assignments, and blockers, and inspection of retained attempts,
progress, and dispatch history. Publish the applicable `work.inspect_item`,
`work.inspect_assignment`, `work.inspect_blocker`, `work.inspect_attempt`,
`work.inspect_progress`, and `work.inspect_dispatch` policies. CLI and MCP
bind the review to the workspace, owner route, target, and digest of the
returned snapshot. Only the query metadata and digest enter Sentinel.

## Dispatch work from automation

`work schedule-dispatch` evaluates `work.dispatch.create` against the bound execution routes, target work items, triggers, and concurrency. `work cancel-dispatch` evaluates `work.dispatch.cancel` against the exact schedule and revision. Supply `operationKey` with a cancellation when redeeming an approval under a distinct key. Schedule inspection retains both decisions. Each selected work item still goes through `work.run` before execution.

Set `admissionTimeoutSeconds` on a Work dispatch policy to limit how long a timer, Work Manager change, or automation wake can wait for first execution acceptance. A wake uses the earlier deadline when both the Work policy and the triggering automation specify a timeout. Dispatch inspection shows the retained deadline and the `admission_expired` reason for work that missed it. Accepted execution receipts remain recoverable. A delegation whose native handoff is uncertain stays open for receipt reconciliation.

The automation host restores the original deadline when it reconciles an older Work wake. Run `sentinel init` against an existing Sentinel database when deploying this version so Conductor can seal a workflow admission and recover its budget receipt after a lost reply.
