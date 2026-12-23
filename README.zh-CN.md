# BuildKit 镜像构建服务

[English](README.md) · 简体中文

默认通过上游 [BuildKit](https://github.com/moby/buildkit) Worker 构建 OCI 镜像。导出 Nydus 需要支持该格式的 Worker 镜像。单个任务使用 HTTP API，多个构建上下文使用批量 CLI。持久化部署将任务状态写入 PostgreSQL，将输入写入文件分片。

在 Linux 上有 Worker 直连和仓库推送权限时可用[批量 CLI](docs/zh-CN/buildctl-batch.md)。需要共享队列和重启恢复时，参见[持久化构建](docs/zh-CN/distributed-daemon.md)。

## 快速上手

在 Linux amd64 Docker 环境准备好 Kind、kubectl、Helm、Bash、curl、jq、zip 和 OpenSSL 后，从仓库根目录运行以下命令。脚本创建独立的临时集群，构建镜像并验证首个 OCI 任务。按 Ctrl+C 删除集群。使用 `durable` 参数体验持久化队列，详见[部署指南](docs/zh-CN/deployment.md)。

```bash
bash scripts/kind-demo.sh
```

## 使用已有 buildkitd

在仓库根目录运行。准备 Go 1.25+、Bash、curl、jq 和 zip，并确保本机可信的 buildkitd 正在监听 TCP 9094。此示例未启用鉴权，单进程入口只监听本地回环地址。

```bash
go run ./cmd/buildctl-daemon --listen 127.0.0.1:18080 \
  --buildkitd-addr tcp://127.0.0.1:9094 --work-dir "$(mktemp -d)"
```

在另一个终端检查入口，再提交一次不推送到仓库的 OCI 构建。

```bash
set -euo pipefail
curl -fsS http://127.0.0.1:18080/healthz
base=http://127.0.0.1:18080/v1/builds
work=$(mktemp -d)
printf 'FROM scratch\nCOPY message /message\n' > "$work/Dockerfile"
echo hello > "$work/message"
(cd "$work" && zip -q source.zip Dockerfile message)
id=$(curl -fsS -F "file=@$work/source.zip" -F image=example.invalid/demo:local \
  -F image_type=oci -F push=false "$base" | jq -er .id)
curl -fsS "$base/$id" | jq '{id,status}'
```

若状态为 `queued` 或 `running`，重复最后一条命令，预期为 `succeeded`。失败时执行 `curl -fsS "$base/$id/logs"` 查看日志。按 Ctrl+C 停止入口。

继续阅读 [Kubernetes](docs/zh-CN/deployment.md) · [HTTP API](docs/zh-CN/buildctl-daemon.md) · [开发指南](docs/zh-CN/development.md) · [文档导航](docs/zh-CN/README.md)

[Apache License 2.0](LICENSE)
