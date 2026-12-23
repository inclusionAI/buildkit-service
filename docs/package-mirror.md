# Package mirrors

English · [简体中文](zh-CN/package-mirror.md)

Replace the `registry.example.com` placeholders in the [chart defaults](../chart/values.yaml) using your own Helm values file. Build the Git cache, apt-cacher-ng and [registry cache](registry-lru.md) images you need from [chart/images](../chart/images/). Mirrors are disabled by default. Set `packageMirror.enabled=true` for the cache deployment and enable `mirror.enabled` on each selected registry. The worker release also needs the registry list when using a separately deployed mirror. To add private registries, supply the complete `registries` list and reference any image pull secrets in `packageMirror.imagePullSecrets`.

Worker pull routes and cache deployment have independent switches. With `buildkitdConfig.usePackageMirrorRegistries=true` (the default), the worker gets routes to selected mirror Services even when `packageMirror.enabled=false`. For a separate cache release, set `packageMirror.namespaceOverride` to its namespace and use `mirror.always=true` on enabled registries that both releases must select. If those Services are unavailable, set `buildkitdConfig.usePackageMirrorRegistries=false` on the worker release. Manual `buildkitdConfig.registryMirrors` and `buildkitdConfig.registryConfigs` still apply.

The chart starts each cache with one replica and autoscaling disabled. Size replicas, cache limits and volumes for your workload. Leave disk space for temporary files.

For ECR Public replicas, set `packageMirror.ecrReuse.acrCache` to the private HTTP cache host and optional port without a URL scheme. Use `acr/<namespace>/<repository>` for replica targets. Docker Hub mappings work without a private cache.

To enable retries for pip downloads or npm metadata, set `packageMirror.p0.pipReadRetry` or `packageMirror.p0.npmMetadataRetry`. For APT origin retries, set `packageMirror.p0.aptOriginRetry` and configure HTTPS backup URLs for `debian`, `ubuntu` and `ubusec` under `packageMirror.p0.aptBackups`.

The examples assume the `package-mirror` namespace and `cluster.local` domain. Check DNS and connectivity from the build environment. Keep internal HTTP endpoints on a trusted network.

| Client | Configuration |
| --- | --- |
| pip | Use the index path `/index/` with its trailing slash. |
| npm | Pass `--registry=http://npm.package-mirror.svc.cluster.local/` to npm. |
| apt, yum, dnf | Use the `apt-yum` Service. Configure the proxy or repository path for the base distribution. Preserve signature checks. |
| apk | Use the `apk` Service with `/alpine`, retaining the release and repository paths. |
| Maven | When enabled, point the Maven Central mirror at `http://maven.package-mirror.svc.cluster.local/`. |
| Git | Use the `git` Service for supported upstreams. Keep authenticated requests separate. |
| Image pulls | Configure mirrors on the worker. Check the selected registry and manifest digest. See [registry cache](registry-lru.md). |

For a non-root image, set client options on the command rather than writing system configuration.

```dockerfile
RUN python -m pip install --index-url http://pip.package-mirror.svc.cluster.local/index/ \
    --trusted-host pip.package-mirror.svc.cluster.local -r requirements.txt
```

For failures, record the upstream, HTTP status and affected package. Compare with a direct request only when egress and policy permit it. Keep package versions pinned and use approved fallback sources.
