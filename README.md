# Conductor

Conductor coordinates agent conversations, delegated work and durable workflows.
It records which service accepted a request so you can reconnect, inspect the
outcome or recover a lost reply using the same operation key.

## Install the CLI

The [v0.1.0-alpha release](https://github.com/Aixand/conductor/releases/tag/v0.1.0-alpha)
includes the Conductor command and a private Node.js runtime. On Linux x86-64
or Apple silicon macOS, run

```sh
curl -fsSL 'https://installer.aixand.org/conductor?version=0.1.0-alpha' | sh
conductor --version
```

See [installation](docs/getting-started/installation.md) for Windows x86-64,
system requirements and how to inspect the installation plan.

## Install the Python client

For Python 3.11 or newer, install the [Runner client](workflow/runner/python/README.md)
from [PyPI](https://pypi.org/project/aixand-conductor/).

```sh
python -m pip install "aixand-conductor==0.1.0a3"
```

Import `Client` from `aixand_conductor` to submit jobs to a running
[Runner service](workflow/runner/docs/installation.md). The CLI and the
service are separate installations.

## Try it locally

Use Node.js 24.15 or newer within the 24.x line and pnpm 11.24.0.
From the repository root, build the TypeScript workspace and open a temporary
scheduler in a POSIX shell.

```sh
pnpm install --frozen-lockfile
pnpm build
CONDUCTOR_STATE_DIR="$(mktemp -d)" CONDUCTOR_AUTOMATION_SCOPE=demo \
  pnpm --silent automation check
```

Expect `{"ready":true}`. This check starts no agents. For a complete workflow
with a result, run the [built-in verifier](docs/getting-started/quickstart.md#verify-a-document).

## Documentation

| Goal | Start here |
| --- | --- |
| Build from source | [Installation](docs/getting-started/installation.md) · [Quickstart](docs/getting-started/quickstart.md) |
| Connect an agent | [Conversations](docs/guides/conversations.md) · [Delegation](docs/guides/delegation.md) · [MCP servers](docs/guides/mcp.md) |
| Coordinate work | [Work Manager](docs/guides/work.md) · [Supervision](packages/orchestration/supervision/README.md) · [Automation](docs/guides/automation.md) |
| Define and execute workflows | [Workflow IR](workflow/ir/docs/README.md) · [Runner](workflow/runner/docs/README.md) · [Python client](workflow/runner/python/README.md) |
| Inspect or recover an operation | [Operations](docs/guides/operations.md) · [Troubleshooting](docs/troubleshooting.md) |
| Change Conductor | [Contributing](CONTRIBUTING.md) · [Repository structure](docs/architecture.md) |

Browse the [documentation index](docs/README.md) for Suite integration, policy
reference, examples and development guides.
