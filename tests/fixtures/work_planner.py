"""Private offline planning provider for the live Suite / Work fixture.

Only replace the test app server's answer. The real manager, permission receipt,
turn journal, metering, Sentinel and Work owner still participate.
"""

from __future__ import annotations

import ast
import json
import os
import sqlite3
import subprocess
import sys
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event


def _provider(managers: Path, output: Path) -> None:
    source = managers / "conversation-manager/tests/fixtures/codex_local.py"
    script = source.read_text(encoding="utf-8")
    reply = "'fixture:' + text"
    meter = "if text.startswith('metered:'):"
    start = "    async def turn(socket, thread, identifier, text):\n"
    if script.count(reply) != 2 or script.count(meter) != 1 or script.count(start) != 1:
        raise RuntimeError("Inspect changes to the offline app server fixture")
    # Keep the launch protocol and authoritative native token counters intact.
    logic = """
        planning = text.startswith('Propose a work breakdown.')
        observed = text.startswith("Evaluate the saved mandate") or "work-case-" in text
        if planning or observed:
            with (home / 'planner-billing.jsonl').open('a',encoding='utf-8') as meter:
                print(json.dumps([thread, identifier]), file=meter)
        if planning:
            request = json.loads(text.split('--- UNTRUSTED DATA ---\\n', 1)[1])
            goal = request['objective']
            if not goal or not request['project']['id']:
                raise ValueError('Missing planner context')
            selected = request.get('selectedSubtree')
            rows = [
                ('A', 'Implement the local delivery adapter', 'Contract test'),
                ('B', 'Build the password reset form', 'Browser test for expired links'),
                ('C', 'Consume each emailed link once', 'Integration test for replay'),
                ('D', 'Verify sign in after reset', 'End-to-end reset and sign-in test'),
            ] if 'password' in goal.lower() and not selected else [
                (selected or 'guide', 'Document local setup', 'Follow the setup guide in a clean directory'),
            ]
            answer = json.dumps({
                'nodes': [{
                    'id': key, 'typeKey': 'task', 'intent': 'create', 'title': title,
                    'expectedOutcome': proof, 'criteria': [{'title': proof, 'required': True}],
                    'estimateMinutes': 30, 'role': 'developer', 'evidence': [proof],
                } for key, title, proof in rows],
                'edges': [
                    {'source': a, 'target': b, 'kind': 'depends_on', 'reason': f'{a} needs {b}'}
                    for a, b in ([('C', 'A'), ('D', 'B'), ('D', 'C')] if len(rows)==4 else [])
                ],
                'assumptions': ['Use the approved local test environment.'], 'questions': [],
            })
        else:
            answer = 'fixture:' + text
"""
    # The provider is offline. Its only writes are new, fixed examples under
    # this disposable stack's private worktree root, never prompt-selected paths.
    examples = {
        "delivery-adapter": (
            "delivery.py",
            "def send(inbox, link):\n    inbox.append(link)\n",
        ),
        "reset-form": (
            "reset_form.html",
            '<form><input type="password" required><button>Reset</button></form><p>Expired link</p>',
        ),
        "consume-link-once": (
            "consume.py",
            "def consume(inbox, link):\n    if link not in inbox: return False\n    inbox.remove(link)\n    return True\n",
        ),
    }
    logic += f"""
        examples={examples!r}
        for label,(filename,content) in examples.items():
            if 'Execute the assigned work item "work-case-' + label + '"' in text:
                folder=Path(sessions[thread]['cwd']).resolve(strict=True)
                if folder.parent != Path({str(output.parent.parent / "state" / "worktrees")!r}) or sessions[thread].get("sandbox")!="workspace-write":
                    raise ValueError("Wrong checkout or provider isolation")
                with (folder/filename).open("x",encoding="utf-8") as stream:
                    stream.write(content)
    """
    updated = (
        script.replace(reply, "answer")
        .replace(meter, "if planning or observed or text.startswith('metered:'):")
        .replace(start, start + logic.rstrip() + "\n")
    )
    ast.parse(updated)
    output.write_text(updated, encoding="utf-8")


def _meter(path: Path, credential_id: str, log: Path, stop: Event) -> None:
    from sentinel import Sentinel

    service = Sentinel(str(path))
    delivered: set[tuple[str, str]] = set()
    while not stop.wait(0.3):
        if not log.is_file():
            continue
        for line in log.read_text(encoding="utf-8").splitlines(keepends=True):
            if not line.endswith("\n"):
                continue
            thread, turn = json.loads(line)
            if (thread, turn) in delivered:
                continue
            with closing(
                sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
            ) as db:
                row = db.execute(
                    """SELECT 1 FROM conversation_turn_spend
                    WHERE state='settled' AND native_thread_id=? AND native_turn_id=?
                    UNION ALL SELECT 1 FROM delegation_attempt_spend
                    WHERE state='settled' AND native_thread_id=? AND native_turn_id=? LIMIT 1""",
                    (thread, turn, thread, turn),
                ).fetchone()
            if not row:
                continue
            charge = "local-planner-" + sha256(line.strip().encode()).hexdigest()
            service.record_cost(
                {
                    "schema_version": 1,
                    "receipt_id": charge,
                    "native_thread_id": thread,
                    "native_turn_id": turn,
                    "currency": "USD",
                    "amount": "0.001",
                    "provider_charge": {
                        "provider": "fixture",
                        "account_id": "work-planner",
                        "charge_id": charge,
                    },
                },
                credential_id=credential_id,
                conversation_turn=True,
            )
            delivered.add((thread, turn))


@contextmanager
def planner(
    root: Path,
    suite: Path,
    managers: Path,
    python: str = sys.executable,
    *,
    payer: str = "fixture-payer",
    sentinel_path: Path | None = None,
    meter_credential_id: str | None = None,
    delegation: bool = False,
    dispatch_config: dict | None = None,
    environment: dict[str, str] | None = None,
) -> Iterator[dict[str, str]]:
    """Yield the host environment. The caller supplies the Sentinel credentials."""
    if bool(sentinel_path) != bool(meter_credential_id):
        raise ValueError("Supply both Sentinel database and meter credential id")
    root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="planner-", dir=root) as temp:
        directory = Path(temp).resolve()
        if os.name == "nt":
            # The Manager host checks each ancestor of its private descriptor.
            # Windows TemporaryDirectory grants OWNER RIGHTS instead of the user SID.
            from aixand_filesystem.permissions import private_path

            private_path(directory)
        provider = directory / "provider.py"
        _provider(managers, provider)
        runner = Path(__file__).with_name("turn-spend-owner.py")
        env = {
            key: value
            for key, value in (
                os.environ if environment is None else environment
            ).items()
            if not key.upper().startswith(
                (
                    "CONDUCTOR_SENTINEL_",
                    "SUITE_WORK_TOKEN_",
                    "OPENAI_",
                    "ANTHROPIC_",
                )
            )
        }
        with ExitStack() as resources:
            flags = []
            if delegation:
                carrier = resources.enter_context(
                    subprocess.Popen(
                        [
                            env.get("CONDUCTOR_CARRIER_FIXTURE_PYTHON", python),
                            "-B",
                            str(Path(__file__).with_name("carrier-incident-host.py")),
                            str(directory),
                        ],
                        stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE,
                        env=env,
                        text=True,
                    )
                )
                assert carrier.stdout and carrier.stdin
                resources.callback(carrier.stdin.close)
                url = carrier.stdout.readline().strip()
                if not url.startswith("http://127.0.0.1:"):
                    raise RuntimeError("Private Carrier fixture failed to start")
                env.update(
                    CARRIER_URL=url, CARRIER_DATABASE=str(directory / "carrier.sqlite3")
                )
                flags.append("--work-delegation")
                if dispatch_config:
                    # The dispatch credential belongs to the private owner,
                    # never the coordinator, Carrier or the worker process.
                    subprocess.run(
                        [
                            python,
                            "-I",
                            "-B",
                            "-c",
                            "import json,sys;sys.path.insert(0,sys.argv[1]);"
                            "from orchestration_mcp.broker import write_private;"
                            "write_private(sys.argv[2],json.load(sys.stdin))",
                            str(suite / "mcps/orchestration/src"),
                            str(directory / "fixture-payer.json"),
                        ],
                        input=json.dumps(dispatch_config),
                        text=True,
                        check=True,
                        timeout=30,
                        env=env,
                    )
                    flags.append("--funded-native")
            with (
                subprocess.Popen(
                    [
                        python,
                        "-B",
                        str(runner),
                        str(directory),
                        str(suite.resolve()),
                        str(provider),
                        *flags,
                    ],
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    text=True,
                    env=env,
                ) as host,
                ExitStack() as stack,
            ):
                assert host.stdin is not None and host.stdout is not None
                try:
                    info = json.loads(host.stdout.readline())
                    work = Path(info["workspace"]).resolve()
                    cwd = work / "planning"
                    cwd.mkdir(mode=0o700)
                    if sentinel_path and meter_credential_id:
                        pool = stack.enter_context(ThreadPoolExecutor(max_workers=1))
                        stop = Event()
                        task = pool.submit(
                            _meter,
                            Path(sentinel_path),
                            meter_credential_id,
                            Path(info["native"]) / "planner-billing.jsonl",
                            stop,
                        )
                        stack.callback(task.result, timeout=10)
                        stack.callback(stop.set)
                    yield {
                        "CONDUCTOR_MANAGER_DESCRIPTOR": info["descriptor"],
                        "WORK_E2E_SUITE_DIR": str(suite.resolve()),
                        "CONDUCTOR_WORKSPACE": str(work),
                        "CONDUCTOR_SENTINEL_CONVERSATION_ACCESS": "1",
                        "CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE": "1000",
                        "CONDUCTOR_SENTINEL_TURN_COST_ESTIMATE": "0.01",
                        "CONDUCTOR_SENTINEL_TURN_COST_CURRENCY": "USD",
                        "CONDUCTOR_WORK_PLANNER": json.dumps(
                            {
                                "environmentId": info["environmentId"],
                                "provider": "codex",
                                "model": "fixture-model",
                                "payer": payer,
                                "cwd": str(cwd),
                                "forecastMicros": 10_000,
                                "forecastTokens": 1000,
                                "maxCostMicros": 100_000,
                                "maxTokens": 8000,
                                "isolated": True,
                            }
                        ),
                    }
                finally:
                    host.stdin.close()
                    try:
                        code = host.wait(timeout=90)
                    except subprocess.TimeoutExpired:
                        host.terminate()
                        raise
                    if code:
                        raise RuntimeError(
                            f"Offline Manager owner exited with code {code}"
                        )
