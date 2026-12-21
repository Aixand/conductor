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

## GitHub Actions and releases

The [repository checks](.github/workflows/repository.yml) run the TypeScript
tests, check Markdown links and diagrams offline, and check tracked files.
Run the documentation and file checks locally with

```sh
python3 -B scripts/checks/check-docs.py --root .
python3 -B scripts/checks/check-repository-files.py
python3 -B -m unittest discover -s tests/tooling/checks -p '*_test.py'
```

Manual runs default to verification. Use the
[Actions tab](https://github.com/Aixand/conductor/actions) to inspect a run.

| Workflow | What it checks | Publication |
| --- | --- | --- |
| [Native Conductor](.github/workflows/qualify-product.yml) | Standalone CLI install and runtime tests | Assemble GitHub release archives and checksums |
| [Runner installers](.github/workflows/runner-installers.yml) | Linux and macOS on x86-64 and ARM64, Windows on x86-64 | Native artifacts and lifecycle reports |
| [Python client](.github/workflows/registry-release.yml) | Installed wheel on Python 3.11–3.14 | `runner-client/vVERSION` publishes `aixand-conductor` to PyPI |
| [Rust packages](.github/workflows/rust-release.yml) | IR tests, Cargo dry run, standalone and combined source archives | `ir/vVERSION` or `runner/vVERSION` publishes the selected component to crates.io |

To release the CLI, select a new `vVERSION` tag matching `installation.toml`
in the native workflow. Choose `draft` for review or `publish` to create a
public release immediately. Both options rebuild and verify all targets in
the same run. Publish a reviewed draft in GitHub Releases. Existing releases
are never overwritten. Branch pushes only prepare the archives and checksums.

Before tagging Rust packages, update the workspace version, path dependency
versions, lockfiles and Runner notice inventory together. Each IR crate needs
a fresh version. Publish IR before Runner so Cargo can resolve its dependencies.
The Runner release also requires all five installer checks to pass. Configure
`CARGO_REGISTRY_TOKEN` only in the `crates-io` GitHub environment. Use the
[Python release instructions](workflow/runner/python/docs/development/verification.md#publish-the-python-client)
for Python prerelease spelling and trusted publishing.
