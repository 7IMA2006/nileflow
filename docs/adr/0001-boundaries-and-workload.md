# ADR 0001: local boundary limits before parsing

Status: accepted.

Decision: reject unknown submission/task fields, bound raw HTTP request bodies to 1,050,000 bytes before JSON parsing, including chunked requests. Workflow canonical JSON remains capped at 1 MB inside the engine. Reject bool/nonfinite/out-of-range leases/backoff before SQLite writes. Lease is at most one day; base backoff at most one hour. This is an explicit 0.2 tightening, not a silent API compatibility claim.

Why: a post-parse workflow cap did not bound incoming body allocation; misspelled max_attempts could silently take the default. Non-ASCII configured keys could cause compare_digest to raise TypeError; comparing UTF-8 bytes makes mismatches fail closed. Header transport still favors ASCII secrets. These tests are not a penetration test.

Limits: ASGI middleware buffers up to the byte cap per request. Concurrent requests, slow uploads, deeply nested JSON and network floods need server/proxy timeouts/concurrency controls. No network exposure is recommended. Worker leases fence DB result writes, not handler side effects; external effects require independent idempotency. Lease expiry/clock adjustments and SQLite lock contention remain operational concerns.

Evidence: local synthetic 200-workflow/600-task run with four workers, 200 injected first-attempt transform failures, all parent-count results/attempts checked. No throughput or p99 claim. Actual process-death/race/backup tests remain separate. Nonroot isolated Docker demo runs no network, while build installs optional service dependencies from a mutable index/base tag; this is not hermetic supply-chain assurance.
