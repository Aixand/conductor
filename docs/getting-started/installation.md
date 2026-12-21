# Install Conductor

Use the native package for the `conductor` command. It includes Node.js.
The separate Runner service, provider accounts and Manager integrations require
their own setup. Installing Conductor does not start any services.

## Install the native CLI

The [GitHub prerelease](https://github.com/Aixand/conductor/releases/tag/v0.1.0-alpha)
provides archives and `SHA256SUMS`. The hosted installer verifies the download
and passes the pinned manifest digest to the product bootstrap. First-time
setup needs network access to download the bootstrap helper.

On Linux x86-64 with glibc 2.35 or later, or Apple silicon with macOS 26 or later,
download the script and inspect the plan before installing.

```sh
curl -fsSL 'https://installer.aixand.org/conductor?version=0.1.0-alpha' -o install-conductor.sh
sh install-conductor.sh --plan
sh install-conductor.sh --install
```

Add `$HOME/.local/bin` to your PATH if needed. Existing commands are preserved.
On Windows x86-64 (build 19041 or later), use PowerShell 5.1 or later.

```powershell
Invoke-WebRequest -UseBasicParsing -Uri 'https://installer.aixand.org/conductor/install.ps1?version=0.1.0-alpha' -OutFile install-conductor.ps1
.\install-conductor.ps1 -Mode Plan
.\install-conductor.ps1 -Mode Install
```

Open a new terminal and run `conductor --version`. Expect `conductor 0.1.0-alpha`.
Use `conductor --help` to list command groups. For example, use
`conductor automation --help` in place of `pnpm --silent automation --help`
in the source guides.

If another version already owns the shared command, inspect the plan and
back up state before changing software. For an isolated evaluation, use a
new private prefix with `--scope private --owner demo --prefix /absolute/path`.
Private installs leave PATH unchanged. Run the command from the prefix's
`bin` directory.

## Install the Python client

Install the [Python package](https://pypi.org/project/aixand-conductor/)
in your application's Python 3.11 or newer environment.

```sh
python -m pip install "aixand-conductor==0.1.0a3"
python -c "from aixand_conductor import Client"
```

The import check works without a service. To submit a job, start
[Runner](../../workflow/runner/docs/installation.md) and follow the
[client example](../../workflow/runner/python/README.md#submit-your-first-job).
The older Suite client uses the separate `runner_client` module. You can
keep both installed while moving your application to `aixand_conductor`.

## Build from source

Choose the tools for the part of Conductor you want to run. The TypeScript
commands and the Rust verifier can each run independently.

| Component | Requirements | Entry point |
| --- | --- | --- |
| Orchestration CLI and MCP servers | Node.js 24.15.0 through 24.x, pnpm 11.24.0 | [Workspace scripts](../../package.json) |
| Portable verifier | Rust 1.95 or later and Cargo | [Workflow IR](../../workflow/ir/README.md) |
| Durable jobs | Rust 1.95 or later, Workflow IR and the matching Undercurrent source | [Runner build](../../workflow/RUNNER.md) |
| Python client | Python 3.11 or later and a running Runner | [Client setup](../../workflow/runner/python/README.md) |

Run the shell examples from the repository root unless a guide names another directory.

## Build the CLI and MCP servers

```sh
node --version
pnpm --version
pnpm install --frozen-lockfile
pnpm build
pnpm --silent automation --help
```

The build writes JavaScript to each package's `dist` directory. Rebuild after
changing TypeScript. The root scripts run these compiled files. Use
`pnpm --silent` when another process reads JSON or MCP frames from stdout.

For a packaged Linux installation, see [building the Conductor product](../development/packaging.md).
The product ships a private Node runtime. Keep mutable workspace state outside
the installation directory so an upgrade preserves operation receipts.

## Build the verifier

```sh
cargo build --locked --manifest-path workflow/ir/Cargo.toml -p aixand-ir-cli
```

This builds `aixand-ir` with the built-in verifier. The [TypeScript authoring
example](../../packages/workflow/authoring/README.md) uses the optional
`frontend` feature and a Python interpreter. The [SDK bindings](../../workflow/ir/docs/integrations/sdk.md)
have separate dependencies for launching agents.

## Build Runner

Cargo resolves the Windows platform adapter even on Linux. Check the exact
version in [Runner's Cargo manifest](../../workflow/runner/Cargo.toml).
If a matching checkout already exists at `../undercurrent`, run the build
directly. Otherwise, from a fresh layout with that path unused, prepare the
pinned source first.

```sh
python3 -B scripts/runtime/dependencies.py --output "$PWD/../undercurrent"
cargo build --locked --manifest-path workflow/runner/Cargo.toml
```

The helper checks the archive against the [dependency lock](../../scripts/runtime/dependencies.lock.json)
and requires an unused destination. If a different version occupies that path,
use the [isolated build](../troubleshooting.md#cargo-cannot-select-the-undercurrent-adapter).
The verifier job runs locally without an Undercurrent daemon or a provider account.

Continue to the [quickstart](quickstart.md) or [submit a durable job](../examples/runner.md).
