# Durable builds

English · [简体中文](zh-CN/distributed-daemon.md)

The durable entry serves the [build API](buildctl-daemon.md) under both `/v1/builds` and `/v2/builds` with the same bearer authentication. A gateway can route these paths to different clusters. Keep using the original endpoint for status, logs and cancellation.

## Choose a deployment

A standalone entry tracks jobs in memory and connects directly to buildkitd. Send follow-up requests to the same process. Its queue does not survive a restart. Use durable execution for multiple entries or executor recovery.

1. Review `durableExecution` in the [chart defaults](../chart/values.yaml) and [control plane template](../chart/templates/durable-control.yaml). Pin worker, entry, executor and filestore images. Supply `database-url`, `api-token` and `shard-token` through a Secret and configure registry credentials separately for pushes.
2. Allow PostgreSQL [migrations](../internal/durable/migrations.go), keep shard IDs and volumes stable and give entries and executors the same scope and shard directory. Database backups exclude shard contents.
3. Before routing traffic, check [intake readiness](observability.md), submit a `push=false` build and verify success by ID through another entry. Test publication separately with [isolated checks](v1-compat-regression.md).

## Enable V2 conversions

Use a Nydus-capable Worker and disable routing in the default mode. Configure the following under `durableExecution` for the [conversion API](buildctl-daemon.md#convert-a-tagged-image-to-nydus).

- Set `executor.publishRepositories` to the exact repositories the service may publish to. Both roles enforce `executor.publishTagPrefix` on the final tag. The prefix `durable-` is reserved for attempts.
- Provide pull and push credentials via `executor.dockerConfigSecret`. Set `entry.mountRegistry=true` for authenticated image checks against private registries.
- If overriding `registryCheckHostRules`, include every registry you use. This map replaces the generated rules. For each registry list the exact API host, token host and any trusted host that serves redirected configuration blobs. A configuration GET can follow one HTTPS 307 without forwarding registry credentials. Wildcards only cover unauthenticated HEAD requests.

### Rollout and rollback

1. Block `POST /v2/conversions` during the upgrade. Upgrade **all executors in the scope first**, including publication recovery processes. Check that startup applied migrations [020](../internal/durable/migrations/020_conversions.sql), [021](../internal/durable/migrations/021_build_failure_info.sql) and [022](../internal/durable/migrations/022_export_failure_info.sql) and that all old executors have exited. Older executors cannot process conversion inputs or enforce the destination check during recovery.
2. Upgrade every entry. With authentication, check `GET /v2/intake-ready` and `HEAD /v2/images?image=<encoded-ref>`. Test one conversion with a dedicated immutable tag and verify the output before opening the route to clients.
3. To roll back, block new conversions and stop submitting them from clients. Keep the new binaries running until all accepted conversions have finished and all pending or uncertain publications have been reconciled. Check the registry even for canceled jobs. Roll back entries first, then executors. Keep the additive migration and the original input shards.

## Submission and recovery

- The entry streams the upload to a file shard and records the job in PostgreSQL. An asynchronous 202 means the job was accepted. Any entry in the same deployment can look up its ID.
- Jobs wait for capacity within their deadline. An executor claims a lease, reads the input and selects a Worker. For routed modes, poll by ID for the target pinned before the first Solve. It can be empty at acceptance.
- Recovery after lease expiry can repeat execution under the same ID, subject to the remaining deadline and retry budget. Recovery requires access to the original input shard.
- In direct push mode, a successful Solve and a valid exporter digest establish delivery. Confirmed registry HTTP 500, 502 and 504 errors can trigger backoff under the same ID. A broken pipe alone does not establish a registry failure.

### Conversion recovery

When a conversion fails, the executor classifies the error before redacting diagnostics that contain URLs or query parameters. The task API reads `error_code`, `error_phase` and `registry_error` from the separately saved classification. Older records retain the text-based fallback.

If a staged export fails and the private tag lookup is inconclusive, recovery keeps the classification with that attempt and stage. It reports the classification only if the attempt ends in terminal failure. A late manifest, a successful retry or cancellation does not surface the earlier failure.

The entry stores a small marker ZIP on the input shard. Before the first Solve, the executor validates the source and saves its manifest digest in PostgreSQL. Retries use that digest and check the destination again. A valid existing destination can turn a retry into a successful skip.

Entries sharing PostgreSQL admit one active conversion per registry API host, repository and source tag or digest. An explicit default port and an omitted port share a key after authorization. A tag and a digest use separate keys. This works even when `directReuse` is off. Authorization and build visibility remain scoped. The owning scope receives the same ID for concurrent requests. Other scopes receive HTTP 202 without that ID. Cancellation by the owner affects all callers. After completion a new request checks the registry again.

Digest conversions use a private `durable-*` attempt even with direct push enabled. The repository policy applies to the source and `publishTagPrefix` is checked against `sha256-<hex>` without creating a final tag. The executor checks Referrers again before publication and saves the final digest with the job before sending. A lost receipt can be verified after the private attempt expires. A definitive denial of the first write fails the job. An uncertain write can be reconciled until 45 seconds after the deadline.

Drain existing conversions and upgrade all entries and executors before resuming submissions. Conversion jobs use the admission key through publication and take no separate publication target lock. Ordinary staged builds keep their target reservations. Late writes, external writers or stale indexes can produce multiple Nydus digests for one subject. Any verified match satisfies the conversion, including during recovery.

For staged tag conversions the publisher defers the write if destination checks disagree. It rechecks the tag before each manifest PUT and sends `If-None-Match: *`. A registry may ignore this condition, and direct pushes also have a window between checking and writing. Reserve the matching `_nydus_v3` tag for this service and enforce tag immutability in the registry to prevent concurrent overwrites. Use a separate source tag for each version.

## Reuse and cancellation

With direct push and reuse enabled, overlapping single-format pushes can share a result only when scope, mode, image, routing, destination, input bytes and options match. Each request retains its own ID, cancellation and deadline. Followers verify the source, dependencies and final tag before accepting a result. Failed verification falls back to independent execution. Requests using `no_cache`, `both` or `push=false` bypass reuse.

Cancellation cannot undo a registry write. A canceled build can leave a tag behind. Use distinct tags when outputs must be isolated.

## Verify database recovery

When using CloudNativePG, `postgresql.backup.enabled` configures object storage. Schedule base backups separately and check the latest completed backup and WAL coverage. Restore to an isolated instance without production executors or push credentials. Compare build IDs and states at the recovery point, verify that pending jobs can still read their shard inputs and record recovery time and gaps.

See the [compatibility checks](v1-compat-regression.md) and [maintenance tools](tools.md).

## Optional node memory protection

Apply migration 023 and upgrade all executors before enforcement. With Kubernetes worker discovery enabled, set `durableExecution.nodePressure.nodeSelector` to the worker pool and configure tolerations as needed. Start with `mode: shadow` (logs only), then set `mode: enforce` after calibrating `stallRate` (default 1000 allocation stalls per second). The default is `off`. Use one controller per database with a session connection. Keep sampler port 9127 internal and allow controller and readiness probes. Samplers read Linux /proc without host mounts or database access. The sampler requests 10m CPU and can burst to one core. TCP readiness checks the listener without triggering a second /proc scan. The controller polls every 20 seconds in shadow mode and every 10 seconds in enforce mode. A gap over 25 seconds resets the baseline, so a missed shadow round normally triggers warmup. In shadow mode, compare sampled and ready counts with the expected node count to detect missing data.

Every ten seconds, inspect Normal zone free pages, reclaimable Slab, allocation stalls and OOM counter changes. Cache size alone leaves scheduling unchanged. Half the configured stall rate with low free memory (below 1/16 of RAM capped at 8 GiB, or below the Normal low watermark) lowers preference. Severe pressure stops new assignments within a soft budget of 10% of ready samplers (one for small multi-node pools). Active leases remain intact. After at least five minutes and three healthy minutes, the node limit ramps through 1, 2, 4 and 8 at two-minute intervals, bounded by static limits. Existing manual drains still apply. If sampling stops or enforcement is disabled, limits expire within 90 seconds. Monitor controller logs, executor_node_pressure, queue delay and deliveries. This does not prevent OOM in running builds.

### Single-node Slab reclaim canary

Set `durableExecution.nodePressure.onlyNode` to one worker node name to scope controller decisions while sampling the entire pool. An empty value permits pool-wide scheduling changes in enforce mode. Set `reclaim.hostname` to the same hostname label. Build a static Linux binary from ./cmd/node-reclaim and package it with its Dockerfile. Pin `reclaim.image` by digest. Start with `reclaim.mode: shadow` (default off), no host mount. Verify migration 023 and all executors before switching the controller to enforce. Keep reclaim in shadow until scheduling has been verified.

Active mode requires enforce in the chart. It runs locally without waiting for the controller or for running builds to finish. It has no API, database or service token. Only active mode mounts the host file /proc/sys/vm/drop_caches writable. The process runs as UID 0 with all capabilities dropped. Every two seconds check that reclaimable Slab is at least 1/8 of RAM and MemFree below 1/32 (threshold capped at 4 GiB). Require five intervals at the configured stall rate with falling or flat free memory or below Normal low, or two intervals below Normal min or at four times the rate. Write 2 once, synchronously in this independent process. Allow 15 minutes after startup and between attempts, including errors. This may evict useful metadata and slow builds. It cannot guarantee a memory ceiling or prevent OOM. To stop new writes, turn reclaim off and verify pod deletion. Existing writes cannot be undone. Return scheduling to shadow and wait for existing limits to expire.
