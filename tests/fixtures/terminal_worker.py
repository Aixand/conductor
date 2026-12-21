"""Test-only entry point for the disposable OpenCode project worker."""

import asyncio
from pathlib import Path
import sys

from .adapters import opencode
from .original_worker import main


class TerminalFixture(opencode.OpenCodeAdapter):
    async def create(self, settings, **options):
        session, evidence = await super().create(settings, **options)
        await self.http("POST", f"/api/experimental/session/{session}/terminal", {
            "command": sys.executable,
            "args": ["-c", "import time; print('fixture-terminal-ready', flush=True); time.sleep(120)"],
            "title": "Disposable project terminal", "cwd": settings["cwd"], "env": {},
        })
        if (Path(settings["cwd"]).parent / "seed-agent").is_file():
            workspace = Path(settings["cwd"])
            body = {"location": {"directory": str(workspace)}, "model": self.model(settings["model"])}
            child = (await self.http("POST", "/api/session", dict(body, parentID=session)))["data"]["id"]
            unrelated = (await self.http("POST", "/api/session", body))["data"]["id"]
            (workspace.parent / "unrelated-agent").write_text(unrelated, encoding="utf-8")
            await self.http("POST", f"/api/session/{child}/prompt", {
                "text": "private-child-request", "delivery": "steer",
            })
            # Return only after the local model has replied on the child.
            async with asyncio.timeout(20):
                while not any(
                    message.get("type") == "assistant" and part.get("text") == "Offline result"
                    for message in await self.messages(child)
                    for part in message.get("content", [])
                ):
                    await asyncio.sleep(.1)
        return session, evidence


if __name__ == "__main__":
    opencode.OpenCodeAdapter = TerminalFixture
    main()
