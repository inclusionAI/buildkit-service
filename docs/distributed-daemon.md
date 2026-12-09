# Distributed build daemon

Enable `adx.enabled` to deploy an additional entry Service, leased executors and a set of file shards. The existing daemon Service remains available. Keep clients on the same entry Service throughout each build. Entry replicas sharing the same database, scope and shards can serve the same build ID. A returned asynchronous build ID means the input and queue record were committed. Worker capacity and executor availability determine when execution starts.

Build the repository's service image and set both `adx.daemonImage` and `adx.filestoreImage` to that image. Provide a Secret named by `adx.secretName` containing `database-url`, `api-token` and `shard-token`. Use a dedicated PostgreSQL database with permission to create tables and apply migrations. Supply the worker inventory through the ConfigMap named by `adx.executor.workersConfigMap`, in the key `workers.json`. Each entry needs a stable worker UID, node identity, TCP endpoint with a literal IP address and positive node and worker concurrency limits.

```json
[{"uid":"worker-1","node":"node-1","addr":"tcp://192.0.2.10:1234","node_limit":20,"worker_limit":20}]
```

Configure `adx.executor.publishRepositories`, `publishTagPrefix`, `dockerConfigSecret` and registry host rules before enabling push traffic. Reserve the tag prefix for this pool. Without a publisher, use `push=false`. Point build clients at the release's `<release>-adx-entry:8080` Service, using the API token.

Scale entry and executor replicas independently. The entry HPA uses CPU requests and takes ownership of the replica count when enabled. Executor concurrency is per process and bounded by the shared pool and worker limits. Each stable filestore shard ID maps to one RWO PVC. Add a shard to increase capacity. Mark a shard non-writable to stop new uploads while retaining reads. Removing a shard that still owns referenced files makes those inputs or logs unavailable.

To exercise database integration tests, set `DURABLE_TEST_DATABASE` to a disposable PostgreSQL database and run `go test ./internal/durable ./internal/builddaemon`.
