"""A real worker process is killed mid-task; the work still completes exactly once.

This is the claim the project is built around, so the test uses a separate OS
process and a real SIGKILL, not a mock: the child claims a task, writes a marker,
and is killed while it still holds the lease. The parent then runs a normal worker
loop and must finish the task exactly once, on attempt 2.
"""
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from nileflow.engine import Engine
from nileflow.handlers import all_handlers
from nileflow.textjobs import row_stats
from nileflow.worker import run_with_heartbeat

CHILD = """
import sys, time
from pathlib import Path
from nileflow.engine import Engine

db, marker = sys.argv[1], Path(sys.argv[2])
engine = Engine(db)
task = engine.claim(lease_seconds=1)
if task is None:
    sys.exit(3)
marker.write_text(task["name"], encoding="utf-8")
time.sleep(60)
"""

PAYLOAD = {"id": "1", "text": "تجربة ممتازة، التطبيق سريع والواجهة واضحة"}


def test_killed_worker_does_not_lose_or_duplicate_the_task(tmp_path):
    db = tmp_path / "crash.db"
    marker = tmp_path / "claimed.txt"
    engine = Engine(db)
    workflow = engine.submit(
        [{"name": "work", "handler": "row", "payload": PAYLOAD, "max_attempts": 3}],
        "crash-recovery",
    )

    child = subprocess.Popen(
        [sys.executable, "-c", CHILD, str(db), str(marker)],
        cwd=str(Path(__file__).resolve().parents[1]),
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1])},
    )
    try:
        deadline = time.time() + 30
        while not marker.exists():
            if time.time() > deadline or child.poll() is not None:
                pytest.fail("child worker never claimed the task")
            time.sleep(0.05)
    finally:
        child.send_signal(signal.SIGKILL)
        child.wait(timeout=10)

    # The killed process still holds the lease until it expires, so the engine
    # reconciles it on the next claim: attempt 1 is abandoned, attempt 2 runs.
    state = engine.snapshot(workflow)[0]
    assert state["state"] in {"running", "pending"}
    assert state["attempt"] == 1

    # The child claimed with a one-second lease, so recovery is a short wait.
    time.sleep(1.2)
    while run_with_heartbeat(engine, all_handlers(), lease_seconds=30):
        pass

    tasks = engine.snapshot(workflow)
    assert [task["state"] for task in tasks] == ["succeeded"]
    assert tasks[0]["attempt"] == 2
    assert tasks[0]["result"] == json.loads(json.dumps(row_stats(PAYLOAD)))

    events = [event["type"] for event in engine.events(workflow)]
    assert events.count("succeeded") == 1
    assert "lease_expired" in events
    assert events.count("claimed") == 2
