"""Run the Arabic review pipeline end to end with in-process workers.

    python -m examples.arabic_text_pipeline            # data/arabic_reviews.csv -> out/
    python -m examples.arabic_text_pipeline --db wf.db --out /tmp/report
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from nileflow.engine import Engine
from nileflow.textjobs import HANDLERS, build_tasks
from nileflow.worker import run_once

REPO_ROOT = Path(__file__).resolve().parents[1]


def main(argv=None) -> dict:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", default=str(REPO_ROOT / "data" / "arabic_reviews.csv"))
    parser.add_argument("--out", default="out")
    parser.add_argument("--db", default="arabic_pipeline.db")
    args = parser.parse_args(argv)

    engine = Engine(args.db)
    tasks, summary = build_tasks(args.csv, args.out)
    workflow_id = engine.submit(tasks, f"arabic-reviews:{Path(args.csv).name}")
    while run_once(engine, HANDLERS):
        pass

    snapshot = {task["name"]: task for task in engine.snapshot(workflow_id)}
    failed = [name for name, task in snapshot.items() if task["state"] != "succeeded"]
    result = {
        "workflow": workflow_id,
        "tasks": len(tasks),
        "rows_read": summary["rows_read"],
        "rows_rejected": len(summary["rejected"]),
        "report": snapshot["report"]["result"],
        "failed_tasks": failed,
    }
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return result


if __name__ == "__main__":
    main()
