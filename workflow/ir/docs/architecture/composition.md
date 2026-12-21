# Composition and authority

The workspace separates portable contracts, authoring, and execution. A catalog can validate an invocation without granting authority to run it. Host code selects bindings and runtime configuration; workflow text never selects arbitrary executable modules.

```mermaid
flowchart TD
  accTitle: Crate dependency and authority boundaries
  accDescr: Core supplies contracts to the executor, frontend, and authoring service. Authoring uses the frontend for compilation. Verifier and SDK adapter implement execution bindings.
  Core[aixand-ir] --> Executor[aixand-ir-runner]
  Core --> Frontend[aixand-ir-frontend]
  Core --> Authoring[aixand-ir-authoring]
  Frontend --> Authoring
  Executor --> Verifier[aixand-ir-verifier]
  Executor --> Adapter[aixand-ir-aixand]
  Executor --> CLI[aixand-ir-cli]
  Frontend --> CLI
  Authoring --> CLI
  Verifier --> CLI
  Adapter --> CLI
  Config[Trusted host configuration] --> Adapter
```

Arrows show foundations feeding consumers, not runtime call order.

## Ownership map

| Owner | State and responsibility | Entry point |
| --- | --- | --- |
| Core | Closed records, portable JSON, schemas, catalogs, directional types, pure evaluation and visibility | [lib.rs](../../crates/aixand-ir/src/lib.rs) |
| In-memory executor | Binding preparation, ordered blocks, host graph APIs, publication, cancellation and scope cleanup | [runner.rs](../../crates/aixand-ir-runner/src/runner.rs) |
| Verifier | Data-only document checks through the public `Binding` trait | [lib.rs](../../crates/aixand-ir-verifier/src/lib.rs) |
| SDK adapter | Native SDK object retention, asyncio dispatch and selected snapshots | [lib.rs](../../crates/aixand-ir-aixand/src/lib.rs) |
| Frontend | Restricted AST compilation and frontend-only API mappings | [lib.rs](../../crates/aixand-ir-frontend/src/lib.rs) |
| Authoring | Versioned catalog discovery, validation, visible references, examples, and compilation | [Authoring API](../authoring.md) |
| CLI | File I/O, command selection, catalog composition, optional SDK/frontend features | [main.rs](../../crates/aixand-ir-cli/src/main.rs) |
| Separate Runner service | Durable submissions, graph revisions, persistence and recovery outside this component | [Runner README](../../../runner/README.md) |
| SDKs and services | Agent readiness, receipt affinity, messaging journals and process supervision | [Suite Python SDK README](https://github.com/Aixand/aixand-suite/blob/main/sdks/python/README.md) |

Core and executor have no Python/SDK dependency. Frontend uses CPython's parser through PyO3 but does not import the workflow's modules. Adapter uses the existing SDK composition rather than recreating readiness or messaging infrastructure.

## Execution boundaries

The [v0.1 specification](../specification.md) defines sequential workflows. The
[v0.2 extension](../branching-v0.2.md) adds nested conditionals. Neither version
defines parallel blocks, loops, branch output merging, retries or durability.

Hosts can schedule independent operations with [graph APIs](../lifecycles/execution.md#host-graph-apis).
The [Runner graph tests](../../../runner/tests/graph.rs) exercise durable execution.
For trusted application entry points, configure an [SDK host allowlist](../integrations/sdk.md#application-configuration-and-cleanup).
The [Aixand catalog](../../crates/aixand-ir/catalogs/aixand.json) lists exact operation identities.
