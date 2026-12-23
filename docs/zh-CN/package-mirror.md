# 包镜像

[English](../package-mirror.md) · 简体中文

部署前，在自己的 Helm 配置中替换[默认配置](../../chart/values.yaml)里的 `registry.example.com` 示例地址。使用 [chart/images](../../chart/images/) 中的 Dockerfile 构建所需的 Git 缓存、apt-cacher-ng 和[镜像仓库缓存](../registry-lru.md)镜像。镜像服务默认关闭。部署缓存时设置 `packageMirror.enabled=true`，逐个开启所需仓库的 `mirror.enabled`。独立部署缓存时也需为 Worker 配置相应仓库列表。添加私有仓库时，传入完整的 `registries` 列表，并通过 `packageMirror.imagePullSecrets` 引用拉取镜像所需的 Secret。

Worker 拉取路由和缓存服务部署分别配置。默认的 `buildkitdConfig.usePackageMirrorRegistries=true` 会为选中的镜像服务生成拉取路由，即使 `packageMirror.enabled=false` 也会生效。单独部署缓存时，将 `packageMirror.namespaceOverride` 设为缓存服务所在命名空间。两个 Release 都需要选中的仓库应启用镜像并设置 `mirror.always=true`。如果这些服务不可用，在 Worker 侧设置 `buildkitdConfig.usePackageMirrorRegistries=false`。手工配置的 `buildkitdConfig.registryMirrors` 和 `buildkitdConfig.registryConfigs` 仍会生效。

默认使用单副本，关闭自动扩缩容。部署前按可用磁盘和并发需求调整副本数、缓存上限和卷大小，为临时文件预留空间。

使用 ECR Public 镜像副本时，将 `packageMirror.ecrReuse.acrCache` 设置为私有缓存的 HTTP 主机名和可选端口，不带协议前缀。副本目标使用 `acr/<命名空间>/<仓库>` 格式。仅使用 Docker Hub 映射时无需设置该缓存。

需要在 pip 下载或 npm 元数据请求失败时重试，可启用 `packageMirror.p0.pipReadRetry` 或 `packageMirror.p0.npmMetadataRetry`。启用 `packageMirror.p0.aptOriginRetry` 时，在 `packageMirror.p0.aptBackups` 下为 `debian`、`ubuntu` 和 `ubusec` 分别指定 HTTPS 备用地址。

示例假设命名空间为 `package-mirror`，集群域为 `cluster.local`。从构建环境检查 DNS 和连通性。仅在可信网络中使用内部 HTTP 端点。

| 客户端 | 配置方式 |
| --- | --- |
| pip | 索引路径使用 `/index/`，保留末尾斜杠。 |
| npm | 为 npm 添加 `--registry=http://npm.package-mirror.svc.cluster.local/`。 |
| apt、yum、dnf | 使用 `apt-yum` 服务，按基础发行版配置代理或仓库路径，保留签名校验。 |
| apk | 使用 `apk` 服务的 `/alpine` 路径，保留版本及仓库路径。 |
| Maven | 启用后将 Maven Central 的镜像地址设为 `http://maven.package-mirror.svc.cluster.local/`。 |
| Git | 对支持的上游使用 `git` 服务，鉴权请求单独处理。 |
| 镜像拉取 | 在 Worker 配置镜像源，核对实际仓库与 manifest 摘要。参见 [Registry 缓存（英文）](../registry-lru.md)。 |

非 root 用户可通过命令参数指定源，避免写入系统配置。

```dockerfile
RUN python -m pip install --index-url http://pip.package-mirror.svc.cluster.local/index/ \
    --trusted-host pip.package-mirror.svc.cluster.local -r requirements.txt
```

失败时记录上游、HTTP 状态码和受影响的包。只有网络和策略允许时才做直连对照。固定依赖版本，仅使用批准的备用源。
