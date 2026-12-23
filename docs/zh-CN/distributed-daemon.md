# 持久化构建

[English](../distributed-daemon.md) · 简体中文

持久化入口的 `/v1/builds` 和 `/v2/builds` 共用[构建 API](buildctl-daemon.md) 和 Bearer 鉴权。网关可能把两个路径指向不同集群，查询、日志和取消都应使用提交时的入口。

## 选择部署方式

单进程入口在内存中管理任务，直接连接 buildkitd。查询需回到同一进程，重启后无法恢复队列。需要多副本接单或执行器故障恢复时使用持久化模式。

1. 对照 [Chart 默认值](../../chart/values.yaml)和[控制面模板](../../chart/templates/durable-control.yaml)检查 `durableExecution`。为 Worker、入口、执行器和文件服务指定不可变镜像。通过 Secret 提供 `database-url`、`api-token` 和 `shard-token`，按推送目标另配仓库凭据。
2. 确保 PostgreSQL 可执行[迁移](../../internal/durable/migrations.go)，分片 ID 和卷稳定，入口和执行器共享作用域及分片目录。数据库备份不含分片内容。
3. 切流前检查[接单状态](observability.md)，提交一次 `push=false` 构建，经另一入口查询同一 ID 并确认成功。推送链路另做[隔离验证](../v1-compat-regression.md)。

## 启用 V2 转换

使用支持 Nydus 的 Worker，关闭默认模式的仓库路由。在 `durableExecution` 下为[转换接口](buildctl-daemon.md#将已有镜像转换为-nydus)配置以下选项。

- 将 `executor.publishRepositories` 设为允许发布的完整仓库名列表。入口和执行器都会检查最终标签是否符合 `executor.publishTagPrefix`。前缀 `durable-` 保留给临时标签。
- 通过 `executor.dockerConfigSecret` 提供拉取和推送凭据。入口查询私有仓库时设置 `entry.mountRegistry=true`。
- 自定义 `registryCheckHostRules` 会完整替换自动生成的规则，需包含所有使用中的仓库。为每个仓库明确列出 API 域名、鉴权域名和镜像配置文件重定向到的可信域名。读取配置的 GET 请求只跟随一次 HTTPS 307，不转发仓库凭据。通配符仅适用于不带鉴权信息的 HEAD 请求。

### 升级与回滚

1. 升级期间关闭 `POST /v2/conversions` 的流量。**先升级同一作用域内的全部执行器**，包括负责发布恢复的进程。确认启动时已应用迁移 [020](../../internal/durable/migrations/020_conversions.sql)、[021](../../internal/durable/migrations/021_build_failure_info.sql) 和 [022](../../internal/durable/migrations/022_export_failure_info.sql)，且旧执行器均已退出。旧执行器无法处理转换输入，恢复发布时也无法执行目标检查。
2. 再升级全部入口。携带鉴权信息检查 `GET /v2/intake-ready` 和 `HEAD /v2/images?image=<编码后的引用>`。使用专用的不可变标签测试一次转换，确认产物后再向客户端开放接口。
3. 回滚时先关闭新转换的流量并停止客户端提交。保留新版进程，等已接单的转换全部结束，确认所有待发布或结果不确定的任务均已完成核对。对已取消任务也要检查仓库。先回滚入口，再回滚执行器，保留新增的数据库表和原输入分片。

## 接单与恢复

- 入口流式上传到文件分片，在 PostgreSQL 登记任务。异步 202 表示已接单，同一部署内任一入口都能按 ID 查询。
- 任务在截止时间内等待容量。执行器持租约读取输入并选取 Worker。启用路由时，目标地址在首次 Solve 前固定，接单时可能为空。
- 失租后可在剩余时间和重试预算内按原 ID 恢复，可能重复执行。恢复依赖原输入分片可读。
- 直推模式以 Solve 成功且返回有效导出摘要为交付依据。确认仓库返回 HTTP 500、502、504 后可在原 ID 下退避重试。单独的管道断开不能证明仓库故障。

### 转换恢复

转换失败时，执行器会先识别错误类型，再对带 URL 或查询参数的错误信息脱敏。任务接口从单独保存的分类信息中读取 `error_code`、`error_phase` 和 `registry_error`。旧任务仍按原有规则从错误文本判断。

如果分阶段导出失败，且暂时无法确认临时标签是否存在，执行器会按本次尝试和执行阶段保存分类，供后台恢复使用。只有此次尝试导致任务最终失败时，任务接口才返回该分类。后续确认产物已到达、重试成功或任务取消时，不会返回上一次的失败分类。

入口在输入分片保存一个小型标记 ZIP。首次 Solve 前，执行器校验源镜像，将其 manifest 摘要写入 PostgreSQL。重试沿用该摘要并重新检查目标。若目标已存在且有效，重试可跳过转换并返回成功。

同一作用域内，归一化源标签相同且执行时间重叠的转换共享**同一个 ID**，即使关闭 `directReuse` 也生效。取消任务会影响所有调用方。任务结束后再提交会获得新 ID，并重新检查仓库。

分阶段发布转换产物时，如果目标检查结果矛盾，发布方会暂缓写入。每次 PUT manifest 前都会复查目标标签，并在写入时携带 `If-None-Match: *`。部分仓库可能忽略该条件，直推也存在检查与写入之间的时间窗口。请为每个版本使用独立的源标签，将对应的 `_nydus_v3` 标签留给本服务独占，并在仓库侧启用标签不可变策略，防止并发覆盖。

## 复用与取消

同时开启直推和去重时，仅时间重叠且作用域、模式、镜像、路由、目标、输入字节及选项一致的单格式推送有机会复用。各请求保留独立 ID、取消和截止时间。跟随任务复核来源、依赖和最终标签，无法确认时回退独立执行。`no_cache`、`both` 和 `push=false` 不参与复用。

取消无法撤销仓库写入，已取消任务仍可能留下标签。需要隔离时使用独立标签。

## 验证数据库恢复

使用 CloudNativePG 时，`postgresql.backup.enabled` 只配置对象存储。另行安排基础备份，检查最近完成的备份和 WAL 覆盖范围。恢复到隔离实例，避免接入生产执行器和推送凭据。核对恢复点的构建 ID 和状态，确认未完成任务的分片输入仍可读，并记录恢复耗时和数据缺口。

参见[兼容性回归（英文）](../v1-compat-regression.md)与[运维工具（英文）](../tools.md)。
