# Deployment tools

These tools depend on external infrastructure. Verify account, cluster, repository and permissions before use.

## Durable maintenance

Use [buildkit_ops.py](../scripts/buildkit_ops.py) with an explicit `--context`, `--release` and `--namespace-uid`. Set `--namespace` if it differs from the Helm release name. Set `--pool` to `durableExecution.pool` if it differs from `durable`. Entry drain checks the entry Service and, when configured, the additional load balancer. Older deployments without the annotation require both. Start with `show` and `verify`. Changes require `--apply`. Worker operations expect the `<release>-pool` label with value `standard` or `large`. The [offline chart fixture](../chart/tests/durable-values.yaml) illustrates these selectors for the `example` release.

With a static shard directory (including the default durable example), `show` reports desired and ready replicas. `verify` waits for the entry, executor, discovered worker Deployments and shard StatefulSets to roll out. This Kubernetes-only check does not inspect database membership or applied runtime limits. Enable both `durableExecution.liveLimits.enabled` and `durableExecution.filestore.liveDirectory` for full runtime checks and maintenance. A missing live ConfigMap fails the full check.

## Release server

The [release server](../cmd/buildkit-release-server/main.go) builds and publishes images and can upgrade configured Helm releases. Restrict access to trusted callers. Use `GET /healthz` for health and authenticated `GET /v1/targets` to inspect destinations.

Set `BUILDKIT_RELEASE_IMAGE_REPOSITORY` to a repository you control, without a tag. The [environment example](../deploy/buildkit-release.env.example) uses placeholder values. The default pipeline runs staging before production. Deployment is disabled in the example until you configure and enable both targets.

By default the release server builds the uploaded project with [the service Dockerfile](../chart/images/buildkit/Dockerfile). Include the repository root, Go sources, chart and Makefile in the source ZIP. The server needs Go, the LMDB development package for Linux tests, Docker, Helm and kubectl. Leave `BUILDKIT_RELEASE_CONTEXT_ZIP` and `BUILDKIT_RELEASE_BASE_IMAGE` empty for the upstream base.

For a custom worker bundle, set `BUILDKIT_RELEASE_CONTEXT_ZIP` to a ZIP containing a Dockerfile and `buildkitd` at its root or in one top-level folder. This path uses Make to compile Linux amd64 `buildctl-batch` and `buildctl-daemon` into that folder. The Dockerfile must install them. A base override replaces the first FROM in a bundle or supplies the BASE_IMAGE build argument in a source build.

Check the [target definitions](../deploy/buildkit-release-targets.example.json) before sending multipart `source` (ZIP) and `version` to `POST /v1/releases`.

| Request | Effect |
| --- | --- |
| Omit `deploy` or set it to true | Run the full deployment pipeline. A specific `target` is rejected. |
| Set `deploy=false` | Build, push, render and compare manifests. Optionally restrict the comparison with `target`. |

Standalone releases override `image` and `buildctlDaemon.image`. Set `release_worker: true` on a target only to deploy the same digest to workers. Otherwise Helm uses `workerImage`. The server waits for both rollouts and checks their images against the rendered deployments. Canary images are managed separately.

For deployment checks, set `full_test.default_mode` to the expected non-routing default (initially `default_mode`). The server builds OCI and verifies its manifest. Set `full_test.routed_mode` to a distinct routing-enabled mode to also verify both formats, build order and the routed manifests. Leave it empty for OCI-only checks. Confirm that the deployment allows manifest checks for the test registry before starting a release.

Inspect `GET /v1/releases/{id}` and its `/logs` before retrying. Reuse the same `Idempotency-Key` only for retries of the same release.

## ACR synchronization

Read [sync-images.sh](../cmd/sync-images.sh) and run `bash cmd/sync-images.sh --help`. Set the source instance and the destination region, instance, namespace and account as listed in the help output. Without an image list, also specify the source repository ID and target repository name. Use separate CLI profiles where needed. Verify the selected namespace, tag set and destination with `--dry-run` before submitting sync tasks.

Use `--image-list-file` for one `namespace/repository:tag` per line. Keep separate state and failure files for each destination. A submitted task still needs destination verification.
