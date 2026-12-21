# Contributing to Conductor

Start with the [repository map](docs/architecture.md) to find the package
that owns the behavior. Include a focused test for a change to a public
command, a workflow contract or recovery after a lost reply.

## Set up and test

Use the [source installation guide](docs/getting-started/installation.md)
for tool versions and optional runtime dependencies. From the repository
root, check the TypeScript workspace with

```sh
pnpm install --frozen-lockfile
pnpm check
pnpm test
```

`pnpm test` builds before running Vitest. For a faster iteration, build
once after each source change and select the affected suite.

```sh
pnpm build
pnpm exec vitest run tests/operations.test.ts
```

| If you change | Also check |
| --- | --- |
| CLI, MCP or owner adapters | [Integration environments and tests](docs/development/testing.md) |
| Workflow semantics or bindings | [IR tests and fixtures](workflow/ir/docs/development.md) |
| Durable jobs, IPC or storage | [Runner checks](workflow/runner/docs/development/verification.md) and [upgrade procedure](workflow/RUNNER_UPGRADE.md) |
| Python client | [Client verification](workflow/runner/python/docs/development/verification.md) |
| Markdown, navigation or examples | [Documentation preview](docs/publication.md) |

Use disposable state directories for tests. Keep credentials, customer data
and real workspaces out of fixtures. For changes to an operation that can
start work, test an exact retry and a conflicting request with the same key.

## Prepare a change

- Describe the user-visible behavior, how to reproduce it and which checks ran.
  Identify any integration checks that skipped for missing dependencies.
- Update the owning guide or example with the implementation. Keep the root
  README short and link to detailed instructions.
- Keep personal notes, AI reports, implementation plans, analysis and raw
  terminal captures in the ignored `.work/` directory. Use synthetic fixtures
  for repeatable examples.
- Review `git status --short` and `git diff --check` before submitting.
  Stage only the files that belong to the change.
