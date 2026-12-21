"""Run a real Carrier HTTP service with private test mailboxes."""

import json
import os
from pathlib import Path
import socket
import sys
from threading import Thread
import time

import uvicorn

from carrier.service import Store, create_app


root = Path(sys.argv[1])
database = str(root / "carrier.sqlite3")
store = Store(database)


def credentials(name):
    token = store.provision(name)
    fd = os.open(root / f"{name}.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as output:
        json.dump({"address": name, "token": token}, output)


credentials("incident-source")
credentials("incident-operator")
credentials("incident-backup")
with socket.socket() as listener:
    listener.bind(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(create_app(database), log_level="error"))
    worker = Thread(target=server.run, kwargs={"sockets": [listener]})
    worker.start()
    try:
        deadline = time.monotonic() + 8
        while not server.started and worker.is_alive() and time.monotonic() < deadline:
            time.sleep(.01)
        if not server.started:
            raise SystemExit("Carrier fixture failed to listen.")
        print(f"http://127.0.0.1:{listener.getsockname()[1]}", flush=True)
        sys.stdin.read()
    finally:
        server.should_exit = True
        worker.join()
