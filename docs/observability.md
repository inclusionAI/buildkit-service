# Build diagnostics

English · [简体中文](zh-CN/observability.md)

## No build ID

Check process health at `GET /healthz`. Durable entries also serve `GET /v1/intake-ready` with API authentication when enabled. A ready entry can still reject an upload on quota grounds. On HTTP 503 inspect `Retry-After` and `X-Buildkit-Admission` when present.

| Admission header | What to check |
| --- | --- |
| `upload-slots` | This entry is receiving its limit of uploads. Reduce concurrency or wait for a slot. |
| `queue-full` | Check global job and byte limits, including upload reservations. |
| `disk-busy` | Check writable shards and free space. |
| `draining`, `intake-state-error` | Check traffic removal or errors reading the drain marker. |

## Accepted job

1. Fetch [status and logs](buildctl-daemon.md) from the original endpoint. Record the ID, time, status and any `error_phase` and `error_code`. For durable logs, `X-Buildkit-Log-Status` values `partial` and `unknown` leave completeness unconfirmed. Even `complete` returns only the requested tail.
2. For a growing queue, check executor occupancy, worker availability and database lock waits. For push failures, check the actual destination and registry response.
3. Scrape `GET /metrics` per entry. Sum `buildctl_durable_uploads_inflight` and calculate the rate of `buildctl_durable_accepted_total` per instance before summing. Measure delivery separately from submission to terminal success. Count cancellations and retries separately.
