# Workflow authoring API

The `aixand-ir-authoring` Rust crate exposes portable workflow authoring over the same catalogs, validator, reference rules, and restricted Python frontend used by IR. It accepts the `aixand.workflow-authoring/v1` envelope. The version of this envelope is independent of the workflow's portable IR version.

The [JSON Schema](../crates/aixand-ir-authoring/schemas/authoring-v1.schema.json) describes request and response envelopes. The CLI exposes it through `aixand-ir schema authoring` with the `frontend` feature.

```json
{
  "schema": "aixand.workflow-authoring/v1",
  "operation": { "op": "catalogs" }
}
```

| Operation | Fields inside `operation` | Result |
| --- | --- | --- |
| `catalogs` | `op` | `catalogs`, with operation identities, versions, and typed input and output ports. |
| `validate` | `op`, `source` as exact portable IR JSON text | `valid`, `diagnostics`, and `document` after structural parsing. Success includes `canonical` as RFC 8785 JSON text. Failure includes `phase` of `structural` or `semantic`. |
| `references` | `op`, `source`, `expected` as an IR type, `before` as a zero-based step position, and optional `sequence` as an IR JSON Pointer defaulting to `/body` | An array of `label`, `value` as a portable reference expression, and `type` for each compatible visible value. |
| `example` | `op`, `variant` of `hand`, `python`, `branch`, or `branch-python` | `document` with the selected retained example. |
| `compile` | `op`, `language` of `python`, `source` as restricted Python text, and optional diagnostic `filename` | `language`, `ir_version`, `document`, `canonical`, and `source_map`. |

The compiler uses `filename` as a diagnostic label and parses the supplied text without executing it. The source map pairs IR JSON Pointers with the frontend's one-based `line`, `column`, `end_line`, and `end_column` spans and `file` labels. The empty pointer describes the root. End positions are exclusive.

Successful requests return `{"schema":"aixand.workflow-authoring/v1","status":"ok","result":...}`. A valid `validate` request can return `result.valid: false` so the editor can display diagnostics while retaining a structurally valid draft. Rejected requests return `status: "error"` with an `error` containing `code` and `message`. Compiler and IR errors can also include `error.details.diagnostics`. Unknown envelope versions or operations return the `request` error code.

## Clients

- Rust hosts construct `Authoring` with their selected catalogs or use `Authoring::bundled()`. An authoring request uses that registry for validation, reference lookup, and compilation. Catalog selection is host configuration.
- The standalone CLI accepts the envelope in a JSON file. Build it with `cargo build --locked -p aixand-ir-cli --features frontend` from `workflow/ir` and run `target/debug/aixand-ir author request.json`.
  Pass `--catalog FILE` for each trusted catalog to replace the bundled catalog selection.
- Suite exposes it on the authenticated `/api/workflows/ws` connection. Send `{ "id": "request-id", "op": "author", "args": <authoring request> }`. The gateway's `type: "result"` frame carries the versioned response in `result`. The existing `catalogs`, `validate`, `references`, and `example` commands use the same crate and retain their editor response shapes. Suite selects catalogs through `WORKFLOW_CATALOG_PATHS` or uses the bundled catalogs.

Suite's graph and sequence canvas compilers retain ownership of editor-specific draft lowering and invocation identities. The bridge continues to serve existing run and cancel calls during the durable execution cutover.
