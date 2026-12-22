# NileFlow

A durable DAG job engine that runs on a single SQLite file. It schedules tasks, hands them to local workers under expiring leases, retries failures, recovers work from workers that died mid-task, and keeps an append-only event log you can inspect.

It exists to answer one question properly: what happens when a worker dies between claiming a task and committing its result? NileFlow fences that write with a per-attempt lease token, keeps every state change and its audit event in one transaction, and tests the failure with real processes, not mocks.

This is an experimental systems project. It is not a replacement for Airflow, Dagster, Temporal or Celery, and it makes no production-readiness claim.

## Quick start (standard library only)

The engine, the worker helper and the example import nothing outside the Python standard library. Python 3.10+.

```bash
python3 -m examples.pipeline
```

That submits a four-task fan-out/fan-in DAG (extract values, sum, count, join to a mean), runs it to completion with the built-in worker loop, and prints the workflow with its per-task results. The last task computes `25.0` from `[10, 20, 30, 40]`.

The example writes `example.db` in the current directory. It uses a fixed idempotency key, so running it again returns the existing workflow instead of duplicating it. Delete `example.db` to execute from scratch.

## A real workload: the Arabic review pipeline

`examples/pipeline.py` is arithmetic on four numbers. The committed workload is a real
text pipeline over `data/arabic_reviews.csv` (40 self-authored Arabic reviews, committed
so it runs as-is):

```bash
python3 -m examples.arabic_text_pipeline      # or: make text
```

It builds a 40-task DAG: one task per accepted review, fanning in to `aggregate` and then
`report`. Each row task normalizes Arabic (alef forms unified, diacritics and tatweel
removed), counts words and content words, and returns its top words; `aggregate` merges
them; `report` writes `out/report.json` and `out/report.md`.

On the committed CSV it reads 40 rows, accepts 38, rejects 2 with a stated reason (row 12
is empty after normalization, row 14 has fewer than two words), and reports 322 words and a
mean of 8.47 words per review. Those numbers come from this exact file; the command
reproduces them. The statistics are deliberately simple: the point of the workload is that
its stages can die and be retried, not that counting words is hard.

## HTTP API

```bash
python -m venv .venv
. .venv/bin/activate
pip install -e '.[test]'
export NILEFLOW_API_KEY=local-dev-key
uvicorn nileflow.api:create_app --factory --host 127.0.0.1 --port 8000
```

```bash
# submit
curl -s localhost:8000/workflows -H "X-API-Key: $NILEFLOW_API_KEY" \
  -H 'content-type: application/json' -d '{
    "idempotency_key": "readme-demo-1",
    "tasks": [
      {"name": "extract", "handler": "extract", "payload": {"values": [10, 20, 30, 40]}},
      {"name": "sum", "handler": "sum", "depends_on": ["extract"]},
      {"name": "mean", "handler": "mean", "depends_on": ["sum"]}
    ]}'

# inspect, cancel, events, metrics
curl -s localhost:8000/workflows/<id>        -H "X-API-Key: $NILEFLOW_API_KEY"
curl -s -X POST localhost:8000/workflows/<id>/cancel -H "X-API-Key: $NILEFLOW_API_KEY"
curl -s localhost:8000/workflows/<id>/events -H "X-API-Key: $NILEFLOW_API_KEY"
curl -s localhost:8000/metrics               -H "X-API-Key: $NILEFLOW_API_KEY"
```

Every route requires `X-API-Key` to match `NILEFLOW_API_KEY`. An unset server key fails closed with 503 rather than opening the API. The API submits and inspects work; it never executes handlers. A worker process imports a trusted handler registry and calls `run_once(engine, handlers)` or `run_with_heartbeat(...)`. Bind to loopback: there is shared-key authentication but no tenancy, secrets store, rate limiting or TLS.

`GET /metrics` returns Prometheus text gauges for task states, ready tasks, expired leases and retry attempts, computed from one consistent read. It contains no workflow IDs, task names, payloads or error text.

## Checks

```bash
pip install -e '.[test]'
make check    # test suite plus the example
make smoke    # boots the real server and drives the HTTP API end to end
make stress   # 200 workflows, 600 tasks, four worker threads
```

`make check` passes on a clean clone after that install: **69 tests** on CPython 3.10.12 (Linux, SQLite 3.37.2). CI runs the same suite on 3.10, 3.11 and 3.12 plus a container build. `make smoke` is the served application, not the in-process test client: factory startup, API-key enforcement, submission, status, cancel and events over real HTTP.

| Test file | What it establishes |
| --- | --- |
| `test_engine.py` | Idempotency, DAG validation and cycles, dependency outputs, restart, stale-token rejection, retry backoff, heartbeat extension, cancellation fencing, parallel claims, handler failure recording |
| `test_atomicity_limits.py` | Injected failure during submission and completion rolls back both state and events; oversized submission and result leave no partial rows |
| `test_races_metrics.py` | Cancel-versus-complete races repeat 30 times with one terminal event; heartbeat at the exact expiry boundary; metrics reads do not reconcile |
| `test_process_recovery.py` | Real OS processes: one dies immediately after claiming; four claimers complete 60 tasks with no duplicate attempt |
| `test_randomized_recovery.py` | Seeded random DAGs assert ordering, bounded attempts, terminal states, unique ordered events |
| `test_heartbeat_worker.py` | A handler outliving its first lease stays on attempt 1; oversized or non-finite results fail instead of hanging |
| `test_backup.py` | Online snapshot restores committed work, never overwrites, and cleans up on deadline |
| `test_api.py`, `test_boundary_contracts.py` | Auth fails closed, metrics are authenticated, 413 on raw and chunked bodies over the cap, numeric contract rejection |

## How it works

```text
client -> submit DAG + idempotency key -> one SQLite transaction
                                            |
worker -> claim ready task -> attempt + lease token
   |            |
 handler     heartbeat renews the lease
   |
 complete / fail -> fenced state transition -> children become eligible
                                            |
                          ordered events + /metrics inspection
```

- **Fencing.** A claim writes a fresh random token and a lease deadline. Every completion, failure and heartbeat must present that token while the lease is still valid; anything else raises `LostLease` and changes nothing. A worker that stalls past its lease can keep computing, but its write is rejected.
- **Atomicity.** Task state and its audit event commit together, so a crash cannot leave a succeeded task without its event or the reverse. Transactions wrap state changes only, never handler execution, which keeps SQLite's write lock short.
- **Recovery without a janitor.** Expired leases are reconciled when a worker claims or a status is read. A task with attempts left returns to `pending`; the last attempt fails and its descendants are cancelled transitively.
- **Explicit tradeoffs.** Different workflow content under the same idempotency key is rejected rather than silently reused. Failed parents cancel descendants instead of leaving them pending forever. Payloads and results are JSON; no code from a payload is executed. Lease, backoff and result values must be finite; names, keys and payloads are size-limited.

## Evidence

Recorded on one local machine (CPython 3.10.12, SQLite 3.37.2, Linux 7.3.4, temporary filesystem). These are single runs of functional workloads, not capacity, latency percentiles or an SLO.

| File | Run |
| --- | --- |
| `evidence/local-load.json` | `benchmarks/local_load.py`: 1,000 no-op tasks, 4 threads, 1,585 tasks/s, claim+complete p50 0.47 ms, p95 0.59 ms, every task succeeded once |
| `evidence/concurrent-600-tasks.json` | `benchmarks/dag_workload.py`: 200 workflows / 600 tasks, 4 workers, 200 injected transient retries, all DAG results verified, 0.78 s |

Re-run both on your own disk before drawing any capacity conclusion. Threads here are not network workers, and the no-op handler does no application work.

## Limits

- **At-least-once, not exactly-once.** Leases fence writes to this scheduler only. They cannot undo an email, payment or model call already performed by a stale handler. Side-effecting handlers need their own idempotency key and external deduplication. Cancellation invalidates the lease; it does not kill running Python.
- **One disk, one machine.** SQLite serializes scheduler writes. Use one local database shared by local processes, never NFS or replicas. Worker clocks must agree if processes share the database.
- **No operational layer.** No tenancy, schema migrations, retention policy, dead-letter store, alerting, dashboard, encryption or automatic deployment. `docs/RECOVERY.md` describes the manual backup and restore drill, including what it does not prove.
- **Not a benchmark.** The numbers above are single local runs, and the container image is not hermetic because dependency ranges are resolved at build time.
- **Bounded, not exhaustive, testing.** Randomized recovery samples seeded scenarios; race tests repeat fixed interleavings. No claim of exhaustive model checking, power-cut or filesystem-corruption safety.

## Repository layout

| Path | Contents |
| --- | --- |
| `nileflow/engine.py` | Schema, transactions, DAG validation, claims, leases, retries, state and event queries |
| `nileflow/worker.py` | Trusted handler dispatch, result validation, optional heartbeat thread |
| `nileflow/api.py` | FastAPI submission and inspection, API-key dependency, byte-limit middleware |
| `nileflow/backup.py` | Online SQLite snapshot with integrity check and deadline |
| `examples/pipeline.py` | Executable fan-out/fan-in demo, standard library only |
| `benchmarks/` | Local load and concurrent DAG workloads |
| `scripts/api_smoke.py` | End-to-end check of the served HTTP API |
| `docs/` | Recovery runbook and boundary decisions |
| `evidence/` | Recorded run output, including the caveats above |
| `SECURITY.md` | Threat boundaries and what authentication does not cover |

MIT licensed.
