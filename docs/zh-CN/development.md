# 开发指南

[English](../development.md) · 简体中文 · [文档导航](README.md)

## 跟踪一次构建

| 改动范围 | 代码入口 |
| --- | --- |
| HTTP 提交和取消 | [单进程处理与路由注册](../../cmd/buildctl-daemon/main.go)、[持久化处理](../../cmd/buildctl-daemon/durable_http.go) |
| 归档与 Dockerfile 处理 | [持久化 ZIP 检查](../../cmd/buildctl-daemon/durable_zip.go)、[公共预处理](../../pkg/dockerfilepreprocess/) |
| 状态与输入存储 | [队列、租约与恢复](../../internal/durable/)、[文件分片服务](../../cmd/buildctl-filestore/) |
| Worker 选择与产物交付 | [执行器](../../cmd/buildctl-daemon/executor.go)、[动态发现](../../cmd/buildctl-daemon/worker_discovery.go)、[发布](../../cmd/buildctl-daemon/executor_publish.go) |
| 容量与发布 | [动态限额](../../internal/livelimits/)、[Helm 模板](../../chart/templates/)、[运维 CLI](../../scripts/buildkit_ops.py) |
| 批量直连构建 | [批量命令](../../cmd/buildctl-batch/main.go)独立调用 `buildctl`，不经过 HTTP 队列。 |

修改数据库结构时，在[迁移目录](../../internal/durable/migrations/)按顺序追加 SQL，并在 [migrations.go](../../internal/durable/migrations.go) 注册。验证空库初始化、旧库升级和升级后重复执行。

## 验证

从仓库根目录运行。准备 [go.mod](../../go.mod) 指定的 Go、Linux 启用 cgo 时所需的 C 编译器与 LMDB 开发包、Git、Make、Bash、Helm 和安装了 PyYAML、requests 的 Python 3。测试需要本机回环监听权限。将 `DURABLE_TEST_DATABASE` 指向一次性 PostgreSQL 测试库，未设置时会跳过数据库集成测试。

```bash
make fmt-check
go test -count=1 ./...
go vet ./...
helm lint chart
for test in chart/test-*.sh; do bash "$test" || exit 1; done
python3 -m unittest discover -s scripts
python3 -m unittest discover -s chart/images/package-mirror
python3 chart/test_cache_metrics.py
python3 chart/tests/check_durable.py
python3 chart/tests/check_portable.py
git diff --check
```

- `make fmt-check` 检查 Git 已跟踪的 Go 文件。失败时运行 `make fmt`，检查差异再暂存。
- 修改并发逻辑时运行 `go test -race ./internal/... ./cmd/buildctl-daemon`。
- 修改 API 时执行[兼容性检查（英文）](../v1-compat-regression.md)。验证构建尝试标签的清理逻辑时，将 `REGISTRY_TEST_URL` 指向允许删除且无需认证的一次性测试仓库（如 `registry:3`），再运行 `bash scripts/test-registry-attempt-retention.sh`。脚本会创建两个标签，删除构建尝试标签，并检查最终标签是否仍可用。
- 修改文档时核对链接、标题锚点和双语示例。仓库约定见 [AGENTS.md](../../AGENTS.md)。
