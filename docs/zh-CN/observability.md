# 构建排障

[English](../observability.md) · 简体中文

## 未收到构建 ID

检查 `GET /healthz` 确认进程存活。持久化入口还提供 `GET /v1/intake-ready`，启用鉴权时需携带令牌。接单检查通过后，上传仍可能受配额限制。HTTP 503 时先查看 `Retry-After` 和 `X-Buildkit-Admission`。

| 接单响应头 | 检查项 |
| --- | --- |
| `upload-slots` | 本入口上传槽已满，降低并发或等待上传完成。 |
| `queue-full` | 检查全局任务数、输入字节和上传预留。 |
| `disk-busy` | 检查文件分片的可写状态和磁盘余量。 |
| `draining`、`intake-state-error` | 检查实例摘流进度或排空标记读取错误。 |

## 已收到构建 ID

1. 使用[原提交地址](buildctl-daemon.md)查询任务和日志。记录 ID、时间、状态以及返回的 `error_phase` 和 `error_code`。持久化日志头 `X-Buildkit-Log-Status` 的 `partial` 或 `unknown` 表示完整性尚未确认。`complete` 也只返回请求范围内的日志尾部。
2. 排队持续增长时检查执行器占用、Worker 可用性和数据库锁等待。推送阶段失败时核对实际目标与仓库响应。
3. 从各入口的 `GET /metrics` 汇总 `buildctl_durable_uploads_inflight`，对 `buildctl_durable_accepted_total` 先逐实例计算速率再求和。另按提交到成功终态统计交付耗时，单列取消和重试。
