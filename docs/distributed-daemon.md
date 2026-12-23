# Durable builds

English · [简体中文](zh-CN/distributed-daemon.md)

The durable entry serves the [build API](buildctl-daemon.md) under both `/v1/builds` and `/v2/builds` with the same bearer authentication. A gateway can route these paths to different clusters. Keep using the original endpoint for status, logs and cancellation.

## Choose a deployment

A standalone entry tracks jobs in memory and connects directly to buildkitd. Send follow-up requests to the same process. Its queue does not survive a restart. Use durable execution for multiple entries or executor recovery.

1. Review `durableExecution` in the [chart defaults](../chart/values.yaml) and [control plane template](../chart/templates/durable-control.yaml). Pin worker, entry, executor and filestore images. Supply `database-url`, `api-token` and `shard-token` through a Secret and configure registry credentials separately for pushes.
2. Allow PostgreSQL [migrations](../internal/durable/migrations.go), keep shard IDs and volumes stable and give entries and executors the same scope and shard directory. Database backups exclude shard contents.
3. Before routing traffic, check [intake readiness](observability.md), submit a `push=false` build and verify success by ID through another entry. Test publication separately with [isolated checks](v1-compat-regression.md).

## Submission and recovery

- The entry streams the upload to a file shard and records the job in PostgreSQL. An asynchronous 202 means the job was accepted. Any entry in the same deployment can look up its ID.
- Jobs wait for capacity within their deadline. An executor claims a lease, reads the input and selects a Worker. For routed modes, poll by ID for the target pinned before the first Solve. It can be empty at acceptance.
- Recovery after lease expiry can repeat execution under the same ID, subject to the remaining deadline and retry budget. Recovery requires access to the original input shard.
- In direct push mode, a successful Solve and a valid exporter digest establish delivery. Confirmed registry HTTP 500, 502 and 504 errors can trigger backoff under the same ID. A broken pipe alone does not establish a registry failure.

## Reuse and cancellation

With direct push and reuse enabled, overlapping single-format pushes can share a result only when scope, mode, image, routing, destination, input bytes and options match. Each request retains its own ID, cancellation and deadline. Followers verify the source, dependencies and final tag before accepting a result. Failed verification falls back to independent execution. Requests using `no_cache`, `both` or `push=false` bypass reuse.

Cancellation cannot undo a registry write. A canceled build can leave a tag behind. Use distinct tags when outputs must be isolated.

## Verify database recovery

When using CloudNativePG, `postgresql.backup.enabled` configures object storage. Schedule base backups separately and check the latest completed backup and WAL coverage. Restore to an isolated instance without production executors or push credentials. Compare build IDs and states at the recovery point, verify that pending jobs can still read their shard inputs and record recovery time and gaps.

See the [compatibility checks](v1-compat-regression.md) and [maintenance tools](tools.md).
