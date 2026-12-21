# Runner capabilities and limits

Use `health` to check which contracts Runner supports. Check the selected provider or effect host separately before dispatching work.

```mermaid
flowchart LR
  accTitle: Evidence needed for a workflow result
  accDescr: Protocol readiness supports admission, admission precedes execution, and execution precedes application judgment. External delivery and provider qualification require their own evidence.
  H[Health and capabilities] --> A[Accepted job]
  A --> X[Execution outcome]
  X --> J[Caller evaluates result]
  X --> D[Separate host delivery evidence]
```

## Runtime limits

| Area | Behavior | Limit |
| --- | --- | --- |
| Job durability | SQLite transitions/events, key replay, queued persistence, exclusive home | No retention cleanup or cross-home deduplication |
| Worker pool | 1–64 whole-job workers, FIFO eligible claims | No effect isolation or FIFO completion guarantee |
| Native chat recovery | Stable job/step identities, stage checkpoints, ack/delivery retry | Host must retain compatible idempotent effects; no rollback of remote work |
| Graph recovery | Allowlisted graph operations and JSON publication restoration | No arbitrary binding or opaque resource restoration |
| Plan edits | Revisions, group locks, holds, retirement, sealed requests, legacy adoption | Started nonresumable legacy SDK scope cannot be adopted |
| Continuations | Up to 100 per parent, pinned templates, mapped inputs, atomic child link | Wait for successful parent; no generic retry of a failed parent |
| SDK | Explicit feature, host config, scoped cleanup and session observations | Independent shipped binary omits SDK; live providers require separate qualification |
| Transport | Unix socket and protected Windows loopback descriptor | Verify endpoint permissions on each target OS |
| Installation | Stateful receipts, shared/private payloads, offline installed verification | Start the service separately after installation |

## Recover an interrupted job

On restart, Runner checks the effective plan. Resumable native work returns to
the queue for reconciliation. See the [recovery matrix](../lifecycles/recovery.md#resumability-is-an-engine-decision)
before taking action on an interrupted job.

`Engine::fingerprint` alone is not every submission's pin: graph/native versions and selected host configuration have specialized fingerprints. Likewise `Job.submission` is original content, while `plan` returns amended effective content. A settled uncertain job can still be reconciled if its effective workflow is resumable.

[Service behavior](../../src/service.rs), [Engine specialization](../../src/engine.rs), [native routing](../../src/native.rs), [focused verification map](../development/verification.md).
