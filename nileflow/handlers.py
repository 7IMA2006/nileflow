"""Handler registry: the name -> callable map a worker process resolves tasks with.

Handlers are ordinary Python functions with the signature ``handler(payload, parents)``.
A task stores only the handler *name*, so any worker process that imports this module can
execute it. Nothing in a payload is ever executed.
"""
from __future__ import annotations

from . import textjobs


def _extract(payload, parents):
    return payload["values"]


def _sum(payload, parents):
    return sum(parents["extract"])


def _count(payload, parents):
    return len(parents["extract"])


def _mean(payload, parents):
    return parents["sum"] / parents["count"]


BUILTIN = {
    # examples/pipeline.py
    "extract": _extract,
    "sum": _sum,
    "count": _count,
    "mean": _mean,
    # the Arabic review workload
    "row": lambda payload, parents: textjobs.row_stats(payload),
    "aggregate": lambda payload, parents: textjobs.aggregate_stats(payload["clean"], parents),
    "report": lambda payload, parents: textjobs.write_report(
        {"out_dir": payload["out_dir"], "totals": parents["aggregate"]}
    ),
}


def resolve(name: str):
    """Return the handler registered under ``name`` or raise a clear error."""
    try:
        return BUILTIN[name]
    except KeyError:
        raise KeyError(f"no handler registered under {name!r}; known: {sorted(BUILTIN)}") from None


def all_handlers() -> dict:
    return dict(BUILTIN)
