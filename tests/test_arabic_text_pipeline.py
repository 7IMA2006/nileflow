"""End-to-end test of the Arabic review workload on the real committed CSV."""
import json
from pathlib import Path

from nileflow.engine import Engine
from nileflow.textjobs import HANDLERS, build_tasks, clean_rows, load_reviews, normalize_arabic
from nileflow.worker import run_once

CSV = Path(__file__).resolve().parents[1] / "data" / "arabic_reviews.csv"


def run(tmp_path, key="test-run"):
    engine = Engine(tmp_path / "wf.db")
    tasks, summary = build_tasks(CSV, tmp_path / "out")
    workflow_id = engine.submit(tasks, key)
    while run_once(engine, HANDLERS):
        pass
    return engine, workflow_id, tasks, summary


def test_normalization_strips_diacritics_and_unifies_alef():
    assert normalize_arabic("خِدْمَةٌ رَائِعَةٌ") == "خدمة رائعة"
    assert normalize_arabic("أحمد  إبراهيم") == "احمد ابراهيم"
    assert normalize_arabic("مممـــتاز") == "مممتاز"


def test_committed_csv_is_read_and_bad_rows_are_rejected_with_a_reason():
    rows = load_reviews(CSV)
    assert len(rows) == 40
    cleaned = clean_rows(rows)
    assert {row["id"] for row in cleaned["rejected"]} == {"12", "14"}
    reasons = {row["id"]: row["reason"] for row in cleaned["rejected"]}
    assert reasons == {"12": "empty_after_normalization", "14": "fewer_than_two_words"}


def test_pipeline_produces_a_report_over_the_real_corpus(tmp_path):
    engine, workflow_id, tasks, summary = run(tmp_path)
    states = {task["name"]: task["state"] for task in engine.snapshot(workflow_id)}
    assert set(states.values()) == {"succeeded"}
    assert len(tasks) == 40 - 2 + 2  # one task per accepted row, plus aggregate and report

    report = json.loads((tmp_path / "out" / "report.json").read_text(encoding="utf-8"))
    assert report["rows_read"] == 40
    assert report["rows_accepted"] == 38
    assert report["rows_rejected"] == 2
    assert report["words"] > 200
    assert report["top_words"] and report["top_words"][0][1] >= 2
    assert len(report["rows"]) == 38

    markdown = (tmp_path / "out" / "report.md").read_text(encoding="utf-8")
    assert "rejected: 2" in markdown and "12: empty_after_normalization" in markdown


def test_resubmitting_the_same_corpus_is_idempotent(tmp_path):
    engine, first, tasks, _ = run(tmp_path, key="same-corpus")
    second = engine.submit(tasks, "same-corpus")
    assert second == first
    assert len(engine.snapshot(first)) == len(tasks)
