# Backup and recovery runbook

## Backup

Use the SQLite online backup API, not a plain copy of the `.db` while WAL writes are active:

```bash
python -m nileflow.backup --source nileflow.db --destination backups/nileflow-unique-name.db
```

Destination must not exist. It is created with mode 0600, checked with `PRAGMA integrity_check`, and removed if the operation fails. Backup includes payload/results/events, including private data. Protect and encrypt the storage outside this project. There is no remote/offsite copy, schedule, rotation, encryption or access revocation built in. One snapshot on the same disk is not a disaster recovery plan.

## Restore exercise

1. Stop every API and worker process that uses the original database. Ensure no stale workers remain able to call external services.
2. Keep the original for investigation. Restore to a new path from a verified backup; do not overlay a live database or its WAL files.
3. Start a single trusted worker against the restored path and the same handler versions/configuration. Running leases in the snapshot will expire according to wall clock and become retryable on claim.
4. Inspect task counts and events. Reconcile external side effects by their application idempotency keys before enabling side-effecting handlers.
5. Run a harmless canary workflow and verify expected output before normal traffic.

Never operate the original and restored copies as active peers: their lease tokens are no longer a shared fencing authority. The scheduler cannot prevent duplicate external effects between independent database copies. Restore rolls state back to snapshot time, so already-completed external calls may repeat. Recovery objectives (RPO/RTO) have not been specified or measured. The regression test restores an online snapshot with a running task, expires its copied lease, rejects its stale token and completes a fresh attempt. It is a local correctness drill, not a physical disk-loss test.

The online-backup helper now has a cooperative 30-second deadline (`--max-seconds` or Python `max_seconds`). Backup progresses in 128-page steps and aborts with `TimeoutError` on deadline, deleting the incomplete destination; an explicit retry can start fresh. An actual source held under an exclusive SQLite lock reproduces the former unbounded-wait risk and now exercises timeout/cleanup/retry. The bound is cooperative between SQLite backup steps, not a hard real-time guarantee, and does not bound every filesystem stall or the final integrity scan. Raise it deliberately for a large database. Do not treat a destination still being written as a complete backup; use only the successful return/exit as completion. This is not retention, encryption or off-machine disaster recovery.
