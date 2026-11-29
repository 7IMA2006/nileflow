# Security and operations

The local HTTP API now requires `NILEFLOW_API_KEY` and an `X-API-Key` header on all workflow routes. An unset server key fails closed. A shared API key does not provide tenant separation or role-based access. `/docs` still exposes the API schema, not workflow data. Bind to loopback; use TLS, request-size limits and rate limits before any network deployment. The database and its files must be private to the operator. Payloads, results, errors and events may contain sensitive application data. No retention policy is implemented.

Handlers are registered trusted Python functions. Never import or execute code from payloads. There is no sandbox, secrets isolation or hostile-code containment. Handler errors are persisted; avoid including credentials. This project has no security audit or compliance claim.

`run_with_heartbeat` renews leases every lease_seconds/3 in a background thread. If renewal fails, it stops publishing through that helper; it cannot stop the handler or its external effects. Final state writes are still checked by the engine transaction. For CPU-bound handlers, pauses or database contention, allow a generous lease. A machine freeze can expire ownership despite heartbeats. Use external idempotency for side effects and supervise worker processes. Never assume exactly-once execution.

## 0.2 boundary hardening

HTTP requests are capped by actual ASGI bytes before JSON parsing (1,050,000 bytes including chunked uploads); engine workflow/result JSON still has its own 1 MB cap. Unknown fields fail rather than silently ignoring misspellings. Numeric lease/backoff checks reject bool, huge integers and nonfinite values; leases max 86,400 seconds, base backoff max 3,600. Configured Unicode key mismatches return unauthorized rather than raising a string comparison server error.

This is not a network-hardening certificate. Buffering is bounded per request, not across all clients. Slow bodies, concurrent load, deep nesting and header/path limits require separate server/proxy controls. Keep loopback-only, protect DB/backup directories, and never treat a lease as fencing external side effects. CI actions are commit-pinned and repository permissions read-only; mutable image/dependency ranges need maintenance. No clean vulnerability-scan or independent review claim is made.
