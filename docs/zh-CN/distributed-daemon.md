# 持久化构建

[English](../distributed-daemon.md) · 简体中文

持久化入口的 `/v1/builds` 和 `/v2/builds` 共用[构建 API](buildctl-daemon.md) 和 Bearer 鉴权。网关可能把两个路径指向不同集群，查询、日志和取消都应使用提交时的入口。

## 选择部署方式

单进程入口在内存中管理任务，直接连接 buildkitd。查询需回到同一进程，重启后无法恢复队列。需要多副本接单或执行器故障恢复时使用持久化模式。

1. 对照 [Chart 默认值](../../chart/values.yaml)和[控制面模板](../../chart/templates/durable-control.yaml)检查 `durableExecution`。为 Worker、入口、执行器和文件服务指定不可变镜像。通过 Secret 提供 `database-url`、`api-token` 和 `shard-token`，按推送目标另配仓库凭据。
2. 确保 PostgreSQL 可执行[迁移](../../internal/durable/migrations.go)，分片 ID 和卷稳定，入口和执行器共享作用域及分片目录。数据库备份不含分片内容。
3. 切流前检查[接单状态](observability.md)，提交一次 `push=false` 构建，经另一入口查询同一 ID 并确认成功。推送链路另做[隔离验证](../v1-compat-regression.md)。

## 接单与恢复

- 入口流式上传到文件分片，在 PostgreSQL 登记任务。异步 202 表示已接单，同一部署内任一入口都能按 ID 查询。
- 任务在截止时间内等待容量。执行器持租约读取输入并选取 Worker。启用路由时，目标地址在首次 Solve 前固定，接单时可能为空。
- 失租后可在剩余时间和重试预算内按原 ID 恢复，可能重复执行。恢复依赖原输入分片可读。
- 直推模式以 Solve 成功且返回有效导出摘要为交付依据。确认仓库返回 HTTP 500、502、504 后可在原 ID 下退避重试。单独的管道断开不能证明仓库故障。

## 复用与取消

同时开启直推和去重时，仅时间重叠且作用域、模式、镜像、路由、目标、输入字节及选项一致的单格式推送有机会复用。各请求保留独立 ID、取消和截止时间。跟随任务复核来源、依赖和最终标签，无法确认时回退独立执行。`no_cache`、`both` 和 `push=false` 不参与复用。

取消无法撤销仓库写入，已取消任务仍可能留下标签。需要隔离时使用独立标签。

## 验证数据库恢复

使用 CloudNativePG 时，`postgresql.backup.enabled` 只配置对象存储。另行安排基础备份，检查最近完成的备份和 WAL 覆盖范围。恢复到隔离实例，避免接入生产执行器和推送凭据。核对恢复点的构建 ID 和状态，确认未完成任务的分片输入仍可读，并记录恢复耗时和数据缺口。

参见[兼容性回归（英文）](../v1-compat-regression.md)与[运维工具（英文）](../tools.md)。
