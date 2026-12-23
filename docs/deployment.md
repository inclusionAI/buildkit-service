# Deploy on Kubernetes

English · [简体中文](zh-CN/deployment.md)

## Images and local verification

Helm runs `moby/buildkit:v0.35.2` directly as `workerImage`. The cluster needs access to Docker Hub or a mirror. Set `image` for the standalone API and batch runner. Durable entry, executor and filestore use the service image specified below. Updating the service image leaves workers independent. To share a custom image containing all binaries, explicitly set `workerImage: ""`.

The API defaults to OCI via `defaultImageType`. For `nydus` or `both`, supply a worker with Nydus support. Custom CNI configurations also require matching plugins in the worker. With digest enforcement, pin the worker and each service role separately.

The demo targets Linux amd64. Run `bash scripts/kind-demo.sh durable` on a trusted Docker host for a fresh Kind cluster with disposable PostgreSQL, two entries, one executor and one file shard. It uses a separate kubeconfig, random credentials and a loopback port. Ctrl+C deletes the cluster and data. The `ci` profile also pushes to a temporary in-cluster test registry, checks the tag and cleans up automatically.

Build from source by default or set `DEMO_IMAGE` to a trusted published image. On a GitHub push of a `v*` tag the workflow publishes the tested image to `ghcr.io/<owner>/<repo>/buildkit-service:<tag>` with a lowercase repository path. Maintainers should verify package visibility and pull access. For an existing image set `IMAGE` to that reference and skip the build and push steps.

## Prepare Kubernetes Secrets

Public values leave credentials empty. Create a Kubernetes Secret in the target namespace or reuse an existing one. No external secret manager is required. The Kind demo handles this step automatically.

Choose the command for your deployment. Set `NAMESPACE` and the corresponding Secret name. Point each file variable to a protected local file with a nonempty value and no trailing newline. Generate independent API and shard tokens. Keep these files out of Git.

**Standalone**

```bash
kubectl -n "${NAMESPACE:?}" create secret generic "${TOKEN_SECRET:?}" \
  --from-file="token=${API_TOKEN_FILE:?}"
```

**Durable**

```bash
kubectl -n "${NAMESPACE:?}" create secret generic "${DURABLE_SECRET:?}" \
  --from-file="database-url=${DATABASE_URL_FILE:?}" \
  --from-file="api-token=${API_TOKEN_FILE:?}" \
  --from-file="shard-token=${SHARD_TOKEN_FILE:?}"
```

An empty standalone `existingSecret` selects `<daemon-name>-token`. Durable mode requires `durableExecution.secretName`, with the PostgreSQL connection string in `database-url`. Empty names do not disable authentication. Configure private registry pull and push credentials separately.

## Standalone build service

1. Use a dedicated namespace on a trusted Linux cluster that permits privileged BuildKit workers. Restrict worker TCP traffic to trusted clients. The HTTP token only protects the daemon API. Check your kubectl context before installing.
2. Set `IMAGE` to a writable registry tag readable by the cluster, `NAMESPACE` to an existing namespace and `TOKEN_SECRET` to a Secret there with a nonempty `token` key. Use [registry settings](../chart/values.yaml) for private pulls and pushes. Keep credentials out of values files.
3. From the repository root, build and push the [service image](../chart/images/buildkit/Dockerfile), review the rendered resources, then install and forward the API port.

```bash
set -euo pipefail
docker build -f chart/images/buildkit/Dockerfile -t "${IMAGE:?}" .
docker push "$IMAGE"
helm template builds chart --namespace "${NAMESPACE:?}" \
  --set-string image="$IMAGE" --set-string buildctlDaemon.auth.existingSecret="${TOKEN_SECRET:?}"
helm upgrade --install builds chart --namespace "$NAMESPACE" \
  --set-string image="$IMAGE" --set-string buildctlDaemon.auth.existingSecret="$TOKEN_SECRET" --wait
kubectl -n "$NAMESPACE" port-forward svc/buildkit-service-buildctl-daemon 18080:80
```

4. In another shell, check `curl -fsS http://127.0.0.1:18080/healthz`. Follow the [quick start](../README.md#use-an-existing-buildkitd) submission example, adding `-H "Authorization: Bearer ${BUILDCTL_TOKEN:?}"` to each build API call.

## Customize a release

The default install uses one worker, ClusterIP services and the release namespace. Select a different worker with `buildctlDaemon.buildkitdAddr`. Size the worker cache, ephemeral storage and concurrency together. Keep site-specific overrides in private files passed via `-f`. Helm replaces lists, including `registries`. Compare rendered manifests before upgrading.

- [Modes and authentication](buildctl-daemon.md) cover custom queues and Secret rotation.
- [Package mirrors](package-mirror.md) are opt-in. Build the optional cache images, replace example repositories and enable the desired registry mirrors separately.
- [Durable builds](distributed-daemon.md) require PostgreSQL and persistent storage. Disable the standalone entry for a durable-only release. If enabling the additional load balancer, supply `durableExecution.entry.loadBalancerAnnotations` for private access on your provider.

## Durable installation

Use a separate namespace, the service image above, a dedicated PostgreSQL database with migration privileges and a default StorageClass supporting ReadWriteOnce. Set `DURABLE_SECRET` to the name of the Secret prepared above. Entries and executors reach shards via cluster DNS. The installer must be able to create namespace-scoped RBAC resources.

```bash
set -euo pipefail
helm upgrade --install builds chart -n "${NAMESPACE:?}" -f deploy/durable.yaml \
  --set-string "durableExecution.secretName=${DURABLE_SECRET:?}" \
  --set-string "image=${IMAGE:?}" --set-string "durableExecution.daemonImage=$IMAGE" \
  --set-string "durableExecution.filestoreImage=$IMAGE" --wait
kubectl -n "$NAMESPACE" port-forward svc/builds-durable-entry 18080:8080
```

Submit the authenticated `push=false` job above with `api-token`. Publication is disabled in this example. A single shard has no redundancy. Helm retains the PVC on uninstall. For production, pin image digests, back up PostgreSQL and shards, size resources, restrict network traffic and configure `durableExecution.executor.publishRepositories` and `dockerConfigSecret` if publishing. Prefer per-registry `registries[].tokenHosts` for additional trusted hosts. Set `registryCheckExtraHosts` only for hosts trusted by all registries. A standalone entry or canary can replace the derived list entirely with its own `registryCheckHostRules` map. Include the registry itself in each list.

With static shards, the [operations CLI](tools.md) supports `show` and `verify` for Kubernetes rollout checks on the entry, executor, discovered workers and file shards. Database membership and applied runtime checks require both `durableExecution.liveLimits.enabled` and `durableExecution.filestore.liveDirectory`.

### Routing and shard capacity

Use 2–32 distinct registry prefixes for routing. Each mode needs positive integer concurrency. Their sum must fit the configured concurrency limit. For routed pushes with an explicit repository list, include every possible destination. For example, with prefixes `one.example.org/team` and `two.example.org/team`, publishing `source.example.org/app:v1` requires `durableExecution.executor.publishRepositories` to include both `one.example.org/team/app` and `two.example.org/team/app`. The entry rejects incomplete coverage before queuing the build.

`durableExecution.filestore.minFreeBytes` reserves 64 MiB per volume by default. Set it in bytes, including zero if needed. Leave room for filesystem overhead, the initial 8 MiB allocation and concurrent uploads on the smallest shard.
