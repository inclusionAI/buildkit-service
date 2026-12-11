# Distributed build daemon

Enable `durableExecution.enabled` to deploy an additional entry Service, leased executors and a set of file shards. The existing daemon Service remains available. Keep clients on the same entry Service throughout each build. Entry replicas sharing the same database, scope and shards can serve the same build ID. A returned asynchronous build ID means the input and queue record were committed. Single-build endpoints resolve only IDs admitted under the same `--durable-scope`, so production and canary scopes sharing one database cannot read, cancel or rewrite each other's builds. Worker capacity and executor availability determine when execution starts.

Build the repository's service image and set both `durableExecution.daemonImage` and `durableExecution.filestoreImage` to that image. Provide a Secret named by `durableExecution.secretName` containing `database-url`, `api-token` and `shard-token`. Use a dedicated PostgreSQL database with permission to create tables and apply migrations. Supply the worker inventory through the ConfigMap named by `durableExecution.executor.workersConfigMap`, in the key `workers.json`. Each entry needs a stable worker UID, node identity, TCP endpoint with a literal IP address and positive node and worker concurrency limits.

```json
[{"uid":"worker-1","node":"node-1","addr":"tcp://192.0.2.10:1234","node_limit":20,"worker_limit":20}]
```

Configure `durableExecution.executor.publishRepositories`, `publishTagPrefix`, `dockerConfigSecret` and registry host rules before enabling push traffic. Reserve the tag prefix for this pool. Without a publisher, use `push=false`. Setting `dockerConfigSecret` mounts the registry credential on the executor for final publication and on the entry for HEAD image existence checks; enabling `publishRepositories` without it fails at chart render time. Point build clients at the release's `<release>-durable-entry:8080` Service, using the API token.

The default distributed profile targets a ten-minute burst of 1,707 submissions per minute. The chart reserves the configured CPU, memory and ephemeral-storage limits as requests on dedicated control-plane nodes. Label those nodes with `buildkit-service.io/pool=control-plane` and apply the matching `NoSchedule` taint before enabling the profile, or supply the corresponding `durableExecution.nodeSelector` and `durableExecution.tolerations` for an existing dedicated pool. The default deployment uses an external PostgreSQL instance; budget 4 CPUs, 16 GiB of memory and a 200 GiB SSD volume for the primary. Each entry and executor Pod caps its own connection pool with `--db-max-conns` (10 for the entry and 16 for each executor in the default profile; 0 keeps the library default), so the shared instance never inherits the per-node core count as its connection demand. The 80% per-shard storage target is an operational monitoring threshold. Existing larger PVCs require an explicit data migration to use smaller volumes.

Scale entry and executor replicas independently. The entry HPA uses CPU requests and takes ownership of the replica count when enabled. Executor concurrency is per process and bounded by the shared pool and worker limits. Before terminating, an executor stops claiming tasks immediately and waits up to `--executor-drain-timeout` (100 seconds in the default deployment) for in-flight solves to finish; anything unfinished is recovered through lease takeover after the deadline. `terminationGracePeriodSeconds` is 120 seconds, covering the drain window plus teardown. A build also survives transient database failures: lease renewals keep retrying inside the lease horizon (only definitive fencing signals or a lapsed horizon stop the solve), and synchronous HTTP waits tolerate renewal and poll failures for half the sync-wait TTL before answering deterministically. Each stable filestore shard ID maps to one RWO PVC. Add a shard to increase capacity. Mark a shard non-writable to stop new uploads while retaining reads. Removing a shard that still owns referenced files makes those inputs or logs unavailable.

During and after admission, an omitted `timeout_seconds` preserves legacy v1 semantics: the submission has no caller-driven deadline and the build deadline defaults to the service cap (`--durable-max-build-time`), so a queue backlog cannot cancel healthy submissions wholesale. `GET /v1/builds` returns an unpaged JSON array covering every task in the retention window, mirroring the legacy in-memory list. At the 1,707 submissions-per-minute planning target the default 30-minute window holds roughly 51,000 records, so treat the list as an operational endpoint rather than a high-frequency query path. Intake rejections carry the admission reason in the `X-Buildkit-Admission` header: `draining`, `upload-slots` or `intake-state-error` for the generic 503, alongside `queue-full` and `disk-busy` for their dedicated rejections.

To exercise database integration tests, set `DURABLE_TEST_DATABASE` to a disposable PostgreSQL database and run `go test ./internal/durable ./internal/builddaemon`.


### Database failover and admission

To provision PostgreSQL through CloudNativePG, install the operator and CRDs, enable `postgresql.enabled`, set `postgresql.imageName`, and point the entry and executors at the cluster's read-write Service using the existing database Secret. Set synchronous replication on the database. Admission waits for the commit acknowledgement. A connection to a demoted primary returning SQLSTATE 25006 is reset and retried once. If the outcome of a commit is uncertain, the entry checks the original build ID before acknowledging it.

Migration 016 builds the FIFO queue index inside the migration transaction. Measure index creation time on a representative database and schedule the upgrade for a window that can tolerate blocked writes to the builds table.

Migration 017 lets a synchronous caller read the terminal result until its wait lease expires, including when result retention is zero. Ordinary status reads still follow the configured retention period.

The entry stays ready for reads at `/healthz` while upload slots are full. Use `/v1/intake-ready` to check admission capacity. Set `durableExecution.entry.maxQueuedBuilds` and `maxQueuedBytes` to bound the shared queue. Both default to zero. Slow list clients release the database connection between pages while receiving the v1 JSON array.

With routed modes, configure `durableExecution.modes` and `durableExecution.routingTargets`. The executor hashes the extracted source context and persists the target before starting a Solve. Replacement executors reuse the recorded target.

### Worker replacement and quota recovery

Register the updated inventory under the same pool. A running attempt keeps the address and node IP it claimed. After an address change, the new endpoint accepts claims when the old lease and outstanding Solve reservations have drained. Lowering a limit blocks new claims until current usage fits.

Use a distinct, immutable UID for each worker instance. If an executor disappears between recording a Solve and sending it, an empty worker history leaves the slot reserved. When an operator has confirmed the original instance was permanently destroyed and cannot run that Solve, record its UID with the parameterized statement `INSERT INTO executor_retired_workers(uid) VALUES ($1) ON CONFLICT DO NOTHING`. This permanently fences the UID from new claims. Each scope's reaper then releases its suspect reservations on that worker. Removing a worker from inventory or waiting for a build deadline alone cannot establish retirement.

### Storage ownership and retention

Use a stable, unique entry scope per storage fleet. Upload reservations and file GC rows carry that scope even when two fleets reuse a shard ID. Before running multiple fleets on an upgraded database, drain all entries running the old unscoped collector. Historical rows whose owner cannot be inferred are retained for manual reconciliation.

Reserve `durable-*` tags for private attempts. Configure the registry to unlink only expired attempt tags, and keep final tags outside that prefix. The retention period must cover the maximum build deadline plus the publication reconciliation and outage recovery windows. Exempt every attempt still needed by an active or uncertain publication. A registry without tag-only unlink or a way to protect those references must retain them. Digest deletion can remove a final tag's manifest and must never be used to expire an attempt. Run `REGISTRY_TEST_URL=<disposable-registry> bash scripts/test-registry-attempt-retention.sh` to verify the registry can unlink an attempt tag while preserving its final tag and shared digest.

When publication is disabled for the scope, a create request with omitted or true `push` returns HTTP 400. A request with `push=false` remains valid. With publication enabled, the entry accepts push work while executors are temporarily offline.
