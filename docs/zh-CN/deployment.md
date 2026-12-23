# 在 Kubernetes 部署

[English](../deployment.md) · 简体中文

## 镜像与本地验证

Helm 的 `workerImage` 默认直接使用 `moby/buildkit:v0.35.2`，集群需能访问 Docker Hub 或对应镜像源。`image` 用于单机 API 和批量任务。持久化入口、执行器和文件服务使用下文的服务镜像。更新服务镜像不会替换 Worker。如需共用包含全部二进制文件的自定义镜像，显式设置 `workerImage: ""`。

API 通过 `defaultImageType` 默认选择 OCI。使用 `nydus` 或 `both` 时需指定支持 Nydus 的 Worker。自定义 CNI 配置还需要 Worker 提供匹配的插件。开启摘要校验后须分别固定 Worker 和各服务镜像的摘要。

演示环境使用 Linux amd64。在可信 Docker 主机运行 `bash scripts/kind-demo.sh durable`，可在全新的 Kind 集群体验临时 PostgreSQL、两个入口、一个执行器和一个文件分片。脚本使用独立 kubeconfig、随机凭据和回环端口。按 Ctrl+C 删除集群和数据。`ci` 模式额外向临时集群内的测试仓库推送并校验标签，完成后自动清理。

默认从源码构建。也可将 `DEMO_IMAGE` 设为已发布的可信镜像。GitHub 仓库推送 `v*` 标签时，工作流将通过验收的镜像发布到 `ghcr.io/<owner>/<repo>/buildkit-service:<tag>`，路径使用小写。维护者需确认包可见性和拉取权限。使用现成镜像时，将 `IMAGE` 设为对应地址并跳过构建和推送。

## 部署前准备 Secret

公开配置将凭据留空。部署时在目标命名空间创建 Kubernetes Secret，也可以直接引用已有 Secret。无需额外的凭据管理服务。Kind 示例自动完成这一步。

按部署模式选择下面一条命令。将 `NAMESPACE` 和对应的 Secret 名称设为自己的值。文件路径指向本地受保护的非空文件，内容不含末尾换行。为 API 和分片分别生成独立令牌。请勿提交凭据文件。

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

单机模式的 `existingSecret` 留空时，Chart 默认引用 `<daemon-name>-token`。持久化模式必须提供 `durableExecution.secretName`，其中 `database-url` 是 PostgreSQL 连接串。留空不会关闭鉴权。私有镜像仓库的拉取和推送凭据单独配置。

## 单进程构建服务

1. 在受信任且允许特权 BuildKit Worker 的 Linux 集群中使用独立命名空间。限制 Worker TCP 访问来源，HTTP 令牌仅保护 daemon API。安装前核对 kubectl context。
2. 将 `IMAGE` 设为可推送且集群可拉取的镜像标签，`NAMESPACE` 设为已有命名空间，`TOKEN_SECRET` 设为该命名空间内包含非空 `token` 键的 Secret 名称。私有仓库拉取和推送参见[仓库配置](../../chart/values.yaml)，不要在 values 文件中保存凭据。
3. 从仓库根目录构建并推送[服务镜像](../../chart/images/buildkit/Dockerfile)，核对渲染结果后安装，转发 API 端口。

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

4. 在另一终端执行 `curl -fsS http://127.0.0.1:18080/healthz`。按[快速上手](../../README.zh-CN.md#使用已有-buildkitd)提交任务，每次调用构建 API 都要添加 `-H "Authorization: Bearer ${BUILDCTL_TOKEN:?}"`。

## 自定义发布

默认使用一个 Worker、ClusterIP 服务和发布所在的命名空间。通过 `buildctlDaemon.buildkitdAddr` 选择其他 Worker。结合并发调整 Worker 缓存和临时存储。环境差异写入私有配置，通过 `-f` 加载。Helm 会整体替换 `registries` 等列表，升级前对比渲染清单。

- 自定义队列与 Secret 轮换见[模式和鉴权](buildctl-daemon.md)。
- [包镜像](package-mirror.md)按需启用。构建相应缓存镜像，替换示例仓库，并单独启用所需的 Registry 镜像源。
- [持久化构建](distributed-daemon.md)需要 PostgreSQL 和持久卷。仅使用持久化模式时关闭单进程入口。启用额外负载均衡时，通过 `durableExecution.entry.loadBalancerAnnotations` 设置云厂商的内网访问参数。

## 持久化部署

使用独立命名空间、上述服务镜像、可运行迁移的独立 PostgreSQL 数据库和支持 ReadWriteOnce 的默认 StorageClass。将 `DURABLE_SECRET` 设为上面准备好的 Secret 名称。入口和执行器通过集群 DNS 访问分片。安装账号需要创建命名空间级 RBAC 资源的权限。

```bash
set -euo pipefail
helm upgrade --install builds chart -n "${NAMESPACE:?}" -f deploy/durable.yaml \
  --set-string "durableExecution.secretName=${DURABLE_SECRET:?}" \
  --set-string "image=${IMAGE:?}" --set-string "durableExecution.daemonImage=$IMAGE" \
  --set-string "durableExecution.filestoreImage=$IMAGE" --wait
kubectl -n "$NAMESPACE" port-forward svc/builds-durable-entry 18080:8080
```

按上文提交带鉴权的 `push=false` 任务，令牌使用 `api-token`。此示例未开启发布，单分片不提供高可用。卸载后保留 PVC。生产环境应固定镜像摘要、备份数据库和分片、设置资源及网络策略，并按需配置 `durableExecution.executor.publishRepositories` 和 `dockerConfigSecret`。仓库额外信任域名优先配置到各自的 `registries[].tokenHosts`。仅当所有仓库均需要时才设置 `registryCheckExtraHosts`。主入口或灰度入口可用各自的 `registryCheckHostRules` 映射完整替换自动生成的规则。每组列表需包含仓库本身。

默认静态分片配置下，[运维工具](../tools.md) 的 `show` 和 `verify` 可检查入口、执行器、自动发现的 Worker 和文件分片的 Kubernetes 发布状态。核对数据库成员和运行时配置需同时启用 `durableExecution.liveLimits.enabled` 与 `durableExecution.filestore.liveDirectory`。

### 路由与分片容量

路由需要 2 至 32 个不同的仓库前缀。每个模式的并发数应为正整数，总和不得超过已设置的并发上限。使用显式仓库列表时，应覆盖每个镜像的所有路由目的地。例如，前缀为 `one.example.org/team` 和 `two.example.org/team` 时，发布 `source.example.org/app:v1` 需要在 `durableExecution.executor.publishRepositories` 中同时列出 `one.example.org/team/app` 和 `two.example.org/team/app`。覆盖不全的请求会在入队前被拒绝。

`durableExecution.filestore.minFreeBytes` 默认在每个卷预留 64 MiB，以字节为单位，允许设为零。最小的分片也需要留出文件系统开销、首次分配的 8 MiB 和并发上传所需空间。
