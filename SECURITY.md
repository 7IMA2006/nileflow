# Security and operations

The local HTTP API now requires `NILEFLOW_API_KEY` and an `X-API-Key` header on all workflow routes. An unset server key fails closed. A shared API key does not provide tenant separation or role-based access. `/docs` still exposes the API schema, not workflow data. Bind to loopback; use TLS, request-size limits and rate limits before any network deployment. The database and its files must be private to the operator. Payloads, results, errors and events may contain sensitive application data. No retention policy is implemented.

Handlers are registered trusted Python functions. Never import or execute code from payloads. There is no sandbox, secrets isolation or hostile-code containment. Handler errors are persisted; avoid including credentials. This project has no security audit or compliance claim.

`run_with_heartbeat` renews leases every lease_seconds/3 in a background thread. If renewal fails, it stops publishing through that helper; it cannot stop the handler or its external effects. Final state writes are still checked by the engine transaction. For CPU-bound handlers, pauses or database contention, allow a generous lease. A machine freeze can expire ownership despite heartbeats. Use external idempotency for side effects and supervise worker processes. Never assume exactly-once execution.
