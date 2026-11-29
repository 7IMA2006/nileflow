# NileFlow

A durable **local** DAG job engine for data and AI pipelines. SQLite stores workflows, tasks, dependencies, expiring worker leases and an append-only event log. Built as an experimental open-source systems project, not a production orchestration replacement.

## Working features

- Workflow submission with content-checked idempotency keys.
- DAG validation, cycle rejection, dependency-aware execution and fan-in outputs.
- Atomic task claims using `BEGIN IMMEDIATE`, WAL and a busy timeout.
- Per-attempt random lease tokens. Expired workers cannot commit stale results.
- Heartbeat renewal, lease-expiry recovery, bounded attempts and exponential retry delay.
- Transitive cancellation after dependency failure, and explicit workflow cancellation.
- FastAPI submission/status/cancellation/events interface and locally registered handlers.
- No code execution from payloads. Payloads and results are JSON.
- 22 tests including parallel claims, restart recovery, stale completion, retries and cancellation.

## Architecture

```text
Client -> submit DAG + idempotency key -> SQLite transaction
                                               |
Worker -> claim ready task -> attempt lease -----+
   |            |
 handler     heartbeat
   |
 complete / fail -> fenced state transition -> children become eligible
                                               |
                              ordered audit events + API inspection
```

## Run

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e '.[test]'
pytest -q
python examples/pipeline.py
uvicorn nileflow.api:create_app --factory --host 127.0.0.1 --port 8000
```

The example extracts `[10,20,30,40]`, runs sum and count independently, and joins them to compute a mean of `25.0`. Re-running it uses the same workflow rather than creating duplicates. Run against a fresh DB to execute again.

The API submits and inspects work. It does not execute handlers itself. A worker process imports a trusted handler registry and calls `run_once(engine, handlers)`. Long-running handlers must arrange heartbeats using the engine API; the simple worker helper does not run a heartbeat thread. An expired attempt may continue computing, but its state write is rejected.

## Execution guarantees, read before use

This is **at-least-once**, not exactly-once execution. Leases fence writes to this scheduler only. They cannot undo an external email, payment or model-provider call performed by a stale handler. Side-effecting handlers require their own idempotency key and external deduplication. Cancellation invalidates the lease but does not kill running Python code.

SQLite serializes scheduler writes. Use one local disk database shared by local processes, not NFS or replicas. Tests cover 8 concurrent claim threads over 40 tasks, four independent OS processes completing 60 tasks without duplicate attempts, and a worker process exiting immediately after claiming a task. These are correctness tests, not a throughput benchmark. Worker clocks must agree if multiple processes share the DB. There is basic shared-key API authentication, but no tenancy, secrets service, retention policy or automatic deployment. Bind the demo API to loopback only.

## Files

| File | Responsibility |
| --- | --- |
| `nileflow/engine.py` | Schema, transactions, DAG validation, claims, leases, retries, state and event queries |
| `nileflow/worker.py` | Trusted handler dispatch, result serialization check, failure reporting |
| `nileflow/api.py` | Local HTTP submission and inspection |
| `examples/pipeline.py` | Executable fan-out/fan-in example |
| `tests/test_engine.py` | Failure, recovery, idempotency, concurrency and validation tests |
| `tests/test_api.py` | HTTP integration tests |
| `.github/workflows/ci.yml` | Python 3.10/3.11/3.12 test matrix |

## Design tradeoffs

A transaction covers each state transition, never handler execution. This keeps database lock duration short. An expired lease is reconciled on claim or status inspection, so no separate janitor is needed, but recovery is not instantaneous without polling. Different workflow content under the same idempotency key is rejected rather than silently reused. Failed parents cancel descendants instead of leaving them pending forever.

Next: load benchmarks, schema migrations, structured metrics and an authenticated UI. No certification, commercial use or adoption claim is made.

MIT license.

## API protection and heartbeat helper

All workflow API routes now require `X-API-Key` matching `NILEFLOW_API_KEY`; an unset server key fails closed. Read `SECURITY.md`. The earlier no-auth limitation is superseded by this basic shared-key control, not by full production authorization. `run_with_heartbeat(engine, handlers, lease_seconds=30)` renews a task's lease in a helper thread. A regression runs a real handler beyond its initial lease and checks it stays on attempt 1. Renewal failure fences helper publication, but cannot interrupt handler side effects. The simpler `run_once` remains available without automatic renewal.

## Operational snapshot and reproducible local load

Authenticated `GET /metrics` returns Prometheus text gauges for task states, ready tasks, expired running leases and retry attempts. They are computed from a consistent database read without reconciling or changing task state. An expired lease remains visible until a worker claim or status read reconciles it. Metrics do not contain workflow IDs, task names, payloads or handler-error text. There is no collector, alert manager or dashboard deployed. Metric reads scan the local database and should not be scraped aggressively on large histories; start at 60 seconds.

`python benchmarks/local_load.py` submits and completes 1,000 no-op tasks with four local threads. The recorded single run is in `evidence/local-load.json`. Its timing reflects the temporary filesystem and machine used for that run, not durable-disk performance, production capacity or an SLO. No application/model work is included. Every task succeeded at attempt 1. Re-run on your target disk and workload before making a capacity decision.

Regression tests now repeat cancellation-versus-completion races 30 times, checking only one terminal event can win, and verify heartbeat fencing at the exact expiry boundary. They do not prove all possible OS/crash/storage interleavings. 26 local tests pass.

## Transaction failure and input limits

State changes and audit events commit together. Regression tests inject exceptions during the second submission event and during completion-event persistence; both prove that partial rows/state changes roll back. These are injected Python failures, not physical power-cut or filesystem-corruption tests.

Lease duration and retry backoff must be finite numbers; NaN/Infinity are rejected rather than producing stuck tasks. Names/handler identifiers and idempotency keys are limited to 200 characters, and serialized workflow/result JSON to 1 MB each. These application checks run after HTTP body parsing and are not an ingress/body-size or memory-exhaustion defense. Configure a reverse proxy body limit before exposing the API. Oversized results do not commit success and the existing attempt can still submit a smaller result or expire/retry. 38 local tests pass.

## Backup and restore drill

`python -m nileflow.backup --source nileflow.db --destination backups/new-name.db` creates an exclusive mode-0600 online SQLite snapshot and runs integrity checking. The restore regression checks a running task recovers under a new attempt and its old token cannot complete. Follow `docs/RECOVERY.md` before any restore: stop original workers, reconcile external side effects and never run original/restored databases as peers. No offsite backup, encryption, retention schedule or measured RPO/RTO is supplied. 40 local tests pass.

Ten seeded randomized DAG scenarios combine completion, failure and expiry. They assert dependency ordering, bounded attempts, eventual terminal states, ordered unique events, at most one success event and rejection of every expired token. This samples scenarios; it is not exhaustive model checking. 50 local tests pass in the current suite.

Worker result validation uses the same JSON/finite-number/1 MB contract as engine completion, before the commit branch. Oversized or nonserializable results become normal failed attempts (with configured retry policy), rather than leaving the simple worker's task running until its lease expires. This does not make large handler computation memory-bounded: handlers still run trusted local Python and can allocate before returning.

## Operational release 0.2

API body cap is enforced on actual bytes before parsing, including chunked bodies. Unknown task/submission fields are rejected so misspelled retry settings cannot silently apply defaults. Numeric lease/backoff ranges now reject bool, huge integers and nonfinite inputs; leases max one day, base retry backoff max one hour. These are explicit contract tightenings. Unicode configured-key mismatches fail closed.

`make check` runs tests plus example after installing `.[test]`; `make stress` runs the concurrent DAG/retry workload. Actual `evidence/concurrent-600-tasks.json`: 200 workflows/600 tasks, four workers, 200 authored transient retries, every DAG result/attempt checked. This is synthetic functional evidence, not capacity, p99 or an SLO. See [boundary decisions](docs/adr/0001-boundaries-and-workload.md) and SECURITY.md for limits.

Optional isolated demo: `docker build -t nileflow-local .` then `docker run --rm --network none --read-only --tmpfs /tmp:rw,noexec,nosuid,size=128m nileflow-local`. CI builds/runs it separately; local editing had no Docker daemon. Container build downloads service packages; runtime is network-disabled. Mutable base/dependency ranges mean this is not hermetic. No production-readiness certification is implied.
