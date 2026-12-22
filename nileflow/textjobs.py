"""A real text workload over committed Arabic CSV data.

Four stages, one real fan-out/fan-in DAG:

    load  ->  clean  ->  row-<i> (one task per accepted row)  ->  aggregate  ->  report

`load` reads the committed CSV, `clean` normalizes Arabic and rejects rows with a
reason, each `row-<i>` task computes one row's statistics, `aggregate` merges them
and `report` writes the JSON and Markdown report.

Everything here is ordinary Python: no model, no network, no API key. The point of
the workload is that it is a real pipeline whose stages can die and be retried, not
that the statistics are hard.
"""
from __future__ import annotations

import csv
import json
import re
from pathlib import Path

DIACRITICS = re.compile(r"[\u064b-\u065f\u0670\u0640]")
WHITESPACE = re.compile(r"\s+")
WORD = re.compile(r"[\w\u0600-\u06ff]+")

# Question words and very common particles carry no signal in a word count.
STOPWORDS = {
    "في", "من", "على", "عن", "الى", "إلى", "مع", "هذا", "هذه", "ذلك", "التي",
    "الذي", "لكن", "لكنه", "و", "او", "أو", "ثم", "قد", "كل", "بعد", "قبل",
    "عند", "حتى", "لم", "لا", "ما", "هو", "هي", "ان", "أن", "إن", "كان",
    "كانت", "به", "بها", "لم", "ولم", "ولا", "انه", "أنه",
}

MIN_WORDS = 2


def normalize_arabic(text: str) -> str:
    """Unify alef forms, drop diacritics and tatweel, collapse whitespace."""
    text = text.replace("أ", "ا").replace("إ", "ا").replace("آ", "ا")
    text = text.replace("ى", "ي").replace("ة", "ة")
    text = DIACRITICS.sub("", text)
    return WHITESPACE.sub(" ", text).strip()


def words(text: str) -> list[str]:
    return [w for w in WORD.findall(normalize_arabic(text)) if len(w) > 1]


def load_reviews(path) -> list[dict]:
    """Read id,review rows. Returns every row, including rows that are later rejected."""
    rows = []
    with open(path, encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            rows.append({"id": row["id"].strip(), "review": row.get("review") or ""})
    return rows


def clean_rows(rows: list[dict]) -> dict:
    """Split rows into accepted (with normalized text) and rejected (with a reason)."""
    accepted, rejected = [], []
    for row in rows:
        normalized = normalize_arabic(row["review"])
        tokens = words(normalized)
        reason = None
        if not normalized:
            reason = "empty_after_normalization"
        elif len(tokens) < MIN_WORDS:
            reason = "fewer_than_two_words"
        if reason:
            rejected.append({"id": row["id"], "reason": reason})
        else:
            accepted.append({"id": row["id"], "text": normalized})
    return {"accepted": accepted, "rejected": rejected}


def row_stats(payload: dict) -> dict:
    """Per-row statistics for one accepted review."""
    text = payload["text"]
    tokens = words(text)
    content = [w for w in tokens if w not in STOPWORDS]
    counts: dict[str, int] = {}
    for word in content:
        counts[word] = counts.get(word, 0) + 1
    top = sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:5]
    return {
        "id": payload["id"],
        "chars": len(text),
        "words": len(tokens),
        "content_words": len(content),
        "unique_content_words": len(counts),
        "top_words": top,
    }


def aggregate_stats(clean: dict, parents: dict) -> dict:
    """Merge every per-row result. Parents arrive keyed by task name."""
    rows = [parents[name] for name in sorted(parents) if name.startswith("row-")]
    rows.sort(key=lambda item: int(item["id"]))
    totals = {
        "rows_read": clean["rows_read"],
        "rows_accepted": len(rows),
        "rows_rejected": len(clean["rejected"]),
        "rejected": clean["rejected"],
        "chars": sum(row["chars"] for row in rows),
        "words": sum(row["words"] for row in rows),
        "content_words": sum(row["content_words"] for row in rows),
    }
    totals["mean_words_per_review"] = round(totals["words"] / len(rows), 2) if rows else None
    merged: dict[str, int] = {}
    for row in rows:
        for word, count in row["top_words"]:
            merged[word] = merged.get(word, 0) + count
    totals["top_words"] = sorted(merged.items(), key=lambda item: (-item[1], item[0]))[:10]
    totals["rows"] = [{"id": row["id"], "words": row["words"], "chars": row["chars"]} for row in rows]
    return totals


def write_report(payload: dict) -> dict:
    """Write the JSON and Markdown report next to each other. Returns their paths."""
    out_dir = Path(payload["out_dir"])
    out_dir.mkdir(parents=True, exist_ok=True)
    totals = payload["totals"]
    json_path = out_dir / "report.json"
    md_path = out_dir / "report.md"
    json_path.write_text(json.dumps(totals, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    lines = [
        "# Arabic review corpus report",
        "",
        f"- rows read: {totals['rows_read']}",
        f"- accepted: {totals['rows_accepted']}",
        f"- rejected: {totals['rows_rejected']}",
        f"- words: {totals['words']}",
        f"- mean words per review: {totals['mean_words_per_review']}",
        "",
        "## Rejected rows",
        "",
    ]
    lines += [f"- {row['id']}: {row['reason']}" for row in totals["rejected"]] or ["- none"]
    lines += ["", "## Most frequent content words", ""]
    lines += [f"- {word}: {count}" for word, count in totals["top_words"]]
    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return {"json": str(json_path), "markdown": str(md_path)}


def build_tasks(csv_path, out_dir) -> tuple[list[dict], dict]:
    """Read and clean the CSV here, then return the DAG over the accepted rows.

    The task list is fixed at submit time (the engine does not add tasks to a
    running workflow), so the driver does the cheap read/clean step and the
    engine runs one task per review, fanning in to `aggregate` and `report`.
    """
    cleaned = clean_rows(load_reviews(csv_path))
    tasks = [
        {"name": f"row-{row['id']}", "handler": "row", "payload": {"id": row["id"], "text": row["text"]}}
        for row in cleaned["accepted"]
    ]
    row_names = [task["name"] for task in tasks]
    summary = {"rows_read": len(cleaned["accepted"]) + len(cleaned["rejected"]),
               "rejected": cleaned["rejected"]}
    tasks.append({"name": "aggregate", "handler": "aggregate", "depends_on": row_names,
                  "payload": {"clean": summary}})
    tasks.append({"name": "report", "handler": "report", "depends_on": ["aggregate"],
                  "payload": {"out_dir": str(out_dir)}})
    return tasks, summary


HANDLERS = {
    "row": lambda payload, parents: row_stats(payload),
    "aggregate": lambda payload, parents: aggregate_stats(payload["clean"], parents),
    "report": lambda payload, parents: write_report({"out_dir": payload["out_dir"], "totals": parents["aggregate"]}),
}
