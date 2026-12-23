# 构建 HTTP API

[English](../buildctl-daemon.md) · 简体中文 · [本地示例](../../README.zh-CN.md#快速上手)

使用 `/v1/builds`，持久化入口也支持 `/v2/builds`。同一任务始终使用原入口。启用鉴权时通过 HTTPS 发送 `Authorization: Bearer <token>`，不要把凭据写进 URL。

## 配置单进程 Helm 部署

在守护进程所在命名空间创建包含非空 `token` 键的 Secret，将 `buildctlDaemon.auth.existingSecret` 设置为它的名称。默认引用 `<daemon-name>-token`。Canary 默认共用该 Secret，也可用 `buildctlDaemonCanary.tokenSecretName` 单独指定。显式传入空的 `--auth-token` 会导致启动失败。仅在无需鉴权时省略此参数。

从 Helm 管理的令牌迁移时，先用不同名称创建新 Secret 再升级。轮换令牌后重启相关 Pod。如需 Helm 管理 Secret，安装时注入 `buildctlDaemon.auth.token` 并留空 `existingSecret`。Helm 会在发布历史中保存传入的配置值。持久化模式单独配置凭据，详见[持久化构建](distributed-daemon.md)。

## 提交构建上下文

使用 POST 提交 multipart 表单。每份 ZIP 只包含一个上下文，Dockerfile 位于根目录或唯一的顶层目录中。需要隔离产物时使用独立标签。

| 字段 | 行为 |
| --- | --- |
| `file`、`image` | ZIP 必填。镜像地址优先使用表单值，其次为上下文内 `metadata.json` 的 `target`。至少提供一个地址。 |
| `image_type`、`push` | Helm 通过 `BUILDCTL_DAEMON_DEFAULT_IMAGE_TYPE` 默认选择 `oci`，未设环境变量时沿用 `nydus`。显式传入的 `oci`、`nydus` 或 `both` 优先。Nydus 追加 `_nydus_v3`。默认推送，设为 false 仍执行导出但不发布。 |
| `sync`、`mode` | `sync=true` 等待终态，否则异步接单返回 202。省略 `mode` 时使用部署配置中的默认队列，初始名称为 `default_mode`。 |
| `timeout_seconds`、`retry`、`retry-interval` | 任务超时秒数、额外重试次数和间隔秒数。默认重试 3 次，间隔 10 秒。重试次数为 0 时关闭构建级重试。 |
| `target`、`no_cache`、`build_arg.NAME` | Dockerfile 阶段、禁用前端缓存和构建参数。不要在构建参数中放入凭据。 |

### Dockerfile heredoc

两种入口都支持将独立的 `RUN cat > /file <<'EOF'` 或 `RUN cat <<'EOF' > /file` 改写为原生 `COPY` heredoc。请使用固定文件路径。命令链、管道、追加重定向和变量路径在改写后可能改变语义。遇到这些不支持的写法，入口会在入队前返回 HTTP 400 并标明原始行号。

建议直接使用 `COPY <<'EOF' /file`，需要设置权限时单独执行 `RUN chmod`。原生 `COPY`、`ADD` 和 `RUN <<EOF` heredoc 保持原样。持久化入口校验原始 Dockerfile，执行器改写工作副本，路由仍使用原上下文的摘要。

显式指定 `SHELL ["python3", "-c"]` 等解释器时，预处理器会原样保留 `RUN print(1<<3)`。直接引用前面命名阶段的构建阶段会继承解释器设置。切回 `/bin/sh` 等可识别的 Shell 后恢复 Shell 处理。预处理器无法推断外部基础镜像内置的解释器。

### 选择构建模式

省略 `mode` 即可跟随部署的默认配置。默认配置下，`routed_target` 与请求的镜像地址一致。各模式的 `routingEnabled` 决定是否启用镜像仓库路由。未知模式名返回 HTTP 400。

在 `buildctlDaemon`、`buildctlDaemonCanary` 或 `durableExecution` 中自行命名。配置非空的 `modes` 时，必须包含 `defaultMode` 指定的名称。升级时保留已有名称，确保旧客户端和在途任务仍能匹配。单进程入口为每个显式配置的模式建立队列。

```yaml
buildctlDaemon:
  defaultMode: standard
  modes:
    standard:
      concurrency: 2
    cached:
      concurrency: 4
      schedulingPolicy: base_image
```

`schedulingPolicy` 控制单进程 Worker 亲和性。默认 `context` 根据完整构建上下文调度。`base_image` 按 Dockerfile 基础镜像分组，无法解析基础镜像或命中带标签的 `sharedBaseImage`（环境变量 `BUILDCTL_DAEMON_SHARED_BASE_IMAGE`）时回退到上下文。仓库路由独立配置。持久化模式共享执行器容量，不使用单进程亲和策略。

### 选择等待方式

- 默认异步请求在接单时返回 HTTP 202 和 `id`。保存集合地址和 ID。回执丢失时先查询任务列表，重复提交可能创建新任务。
- `sync=true` 正常等待完成时返回 HTTP 200，仍须检查 `status`。连接断开可能取消未完成任务。需要断线后继续执行时使用异步提交。
- 同一选项只放在表单中，避免查询参数与表单的优先级差异。持久化入口未配置推送仓库时须显式设置 `push=false`。

## 将已有镜像转换为 Nydus

使用持久化入口的 `POST /v2/conversions` 转换已有镜像，无需上传 ZIP。服务不提供 `/v1/conversions`。如果需要从新的构建上下文同时产出两种格式，在构建接口传入 `image_type=both`。

将 `BASE_URL` 设为不含版本后缀的服务根地址。请将示例替换为允许发布的仓库中的**独立、不可变源标签**。

```bash
curl -fsS -H "Authorization: Bearer ${BUILDCTL_TOKEN:?}" \
  -H 'Content-Type: application/json' \
  --data '{"image":"registry.example.com/team/app:v1","image_type":"nydus"}' \
  "${BASE_URL:?}/v2/conversions"
```

JSON 请求体上限为 4 KiB，仅接收 `image` 和 `image_type` 两个字段。源镜像必须包含完整仓库地址和显式标签或 SHA-256 摘要，`image_type` 固定为 `nydus`。不接受同时带标签和摘要的引用、已有 `_nydus_v3` 后缀的源标签、自定义目标或其他构建参数。示例产物为同仓库的 `registry.example.com/team/app:v1_nydus_v3`。服务须开启发布，默认模式须关闭仓库路由。

按摘要转换时，提交 `registry.example.com/team/app@sha256:<64 位十六进制值>`。执行器校验源 manifest，按内容摘要向同仓库发布无标签的 RAFS v5 manifest。产物的 `subject` 指向源 manifest，`artifactType` 为 `application/vnd.akernel.nydus.v1`。仓库需原生支持 OCI 1.1 Referrers API。找到首个通过校验的匹配产物即可复用，即使它由其他转换任务发布。查询不完整或所有 Nydus 候选均无效时停止发布。

字段不合法时入口返回 400，仓库或发布目标未获允许时返回 403，请求体过大时返回 413，内容类型不支持时返回 415。默认模式启用了路由时返回 503。 旧任务过期后，即使原作用域离线，新请求也能结束旧任务并重新接单。若仍有 PUT 等待确认，截止时间后最多 45 秒内的新请求会收到带 `Retry-After` 的 503 响应。

新任务和当前作用域内的重复请求返回 HTTP 202 和构建 ID。如果相同转换已在其他作用域执行，则返回 HTTP 202 和 `{"accepted":true}`，不返回构建 ID。拿到 ID 后可轮询 `GET /v2/builds/{id}`，通过 `GET /v2/builds/{id}/logs` 查看日志。执行器在接单后校验 manifest 和镜像配置，每次元数据响应上限为 4 MiB。仅支持单个 OCI 或 Docker 镜像，不支持镜像索引、制品、Nydus 源镜像或带 `ONBUILD` 指令的镜像。新产物带有 `io.akernel.nydus.source-digest` 标签。

按标签提交时，目标标签已有有效 manifest 或索引时，任务跳过转换并返回成功。跳过时不会核实目标格式或确认其是否对应当前源摘要。只有仓库明确返回 `MANIFEST_UNKNOWN` 时才允许新建产物。每个版本使用新的源标签，并将对应的目标标签留给该转换任务独占。恢复、并发写入及升级顺序见[持久化构建](distributed-daemon.md)。

## 查询结果

对启用鉴权的入口，将 `BUILDS_URL` 设为完整的构建集合地址，使用接单返回的 `id` 查询。

```bash
curl -fsS -H "Authorization: Bearer ${BUILDCTL_TOKEN:?}" "${BUILDS_URL:?}/${ID:?}"
curl -fsS -H "Authorization: Bearer ${BUILDCTL_TOKEN:?}" "$BUILDS_URL/$ID/logs?tail_bytes=8192"
```

- GET 集合地址列出任务。查询单个任务的 `status`，在 `queued` 和 `running` 时继续轮询。终态为 `succeeded`、`failed` 或 `canceled`。日志可能晚于状态更新。
- DELETE 任务或 POST 到任务的 `/cancel` 请求取消。此时仓库写入可能已完成。
- `image` 保留请求地址。单进程入口入队前确定 `routed_target`。持久化入口开启路由时，异步 202 中该字段为空。按 ID 轮询，执行器在首次 Solve 前固定目标，重试沿用该值。
- 使用 `GET /healthz` 检查进程存活。持久化入口通过需鉴权的 `GET /v2/intake-ready` 检查接单状态，也保留 V1 路径。检查通过后，后续提交仍可能被拒绝。返回 503 时，检查响应中是否包含 `X-Buildkit-Admission` 和 `Retry-After`。
- 持久化入口使用 `HEAD /v2/images?image=<编码后的引用>` 查询镜像标签。两种入口也都支持 `HEAD /v1/images`。200 仅确认存在，可通过响应中的 `Docker-Content-Digest` 核对摘要。已配置的路由返回 404 表示 manifest 缺失，403 表示仓库未获允许，502 表示上游错误。解读 404 前请先确认网关已转发镜像查询路径。

参见[持久化构建](distributed-daemon.md)和[排障指南](observability.md)。
