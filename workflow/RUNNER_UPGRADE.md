# Runner state cutover and rollback

The local rehearsal covers the Suite and Conductor builds of Runner `0.1.0-alpha.2` on Linux and the additive upgrade from schema 4 to schema 7. Keep the configured effect-host address and SDK config identical for compatible unfinished work. Keep the predecessor's matching backup for rollback.

| Retained work | Treatment |
| --- | --- |
| Queued | Compare the effective plan's engine pin with the candidate route. Compatible work keeps its job ID and enters normal scheduling. A mismatched pin blocks the claim with `engine_changed`. |
| Held | Preserve the effective plan revision and held status. Confirm its owner and pin before an explicit release. |
| Active resumable | Quiesce with the previous Runner. Retain checkpoint, old attempt evidence, and exact host effect identities. The replacement can claim a new attempt and reconcile the same operations. |
| Active nonresumable | Drain on its original owner. If already interrupted, retain the uncertain outcome and inspect the original effects. |
| Settled | Keep the original result, job key and ID, and event sequence. |
| Uncertain | Keep the original evidence and state. Explicit resume requires a resumable effective plan and a compatible owner. |
| Cancelled before acceptance | Copy the SQLite tombstone with the job store so the original submission key still rejects delayed requests. |

1. Pause submissions to the selected route and record the old release, explicit state home, SDK config, effect-host endpoint, and representative job and event keys. Select the same workspace and effect-host state on the new route. A separate coordination database retains Conductor's operation references when one already exists.
2. Drain incompatible active work and stop the previous Runner gracefully. Keep a quiesced backup using the existing [Runner installation procedure](runner/docs/installation.md#lifecycle-and-data). Make a separate writable candidate copy, preserve private ownership, and open it under exactly one service owner. Keep IPC endpoints and transient ownership locks outside the copy.
3. Check the retained IDs, lookup keys, result, event cursors, plan revisions, cancellation tombstones, and checkpoints before changing the client route. Route any unqualified unfinished work to its original owner until it drains. Never activate two copies for the same work.
4. Before admitting or continuing production work, rollback consists of restoring the prior service and its matching backup. If work ran on the replacement, first quiesce it and reconcile newly accepted jobs and external effects. Preserve the candidate database and its route for those jobs until each one has an explicit owner. Restoring a database cannot undo an acknowledged effect.

Run the isolated rehearsal with both binaries.

```sh
python3 -B scripts/runtime/rehearse_runner_upgrade.py \
  --predecessor /absolute/path/to/suite/runner \
  --candidate /absolute/path/to/conductor/runner
```

The rehearsal starts its own Unix sockets and a fixture effect host. It opens a real predecessor state home, captures queued, held, active, settled, and uncertain jobs, and takes a SQLite backup after the predecessor exits. The candidate proves compatible reconciliation and incompatible host blocking. The predecessor also reopens a copy of the retained backup. Bring the previous binary's own shared-library environment if required.
