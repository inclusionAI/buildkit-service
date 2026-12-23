# 批量构建

[English](../buildctl-batch.md) · 简体中文

每个子目录对应一个独立构建上下文时使用批量 CLI。[结果存储](../../cmd/buildctl-batch/lmdb_store_linux.go)需要 Linux、cgo、C 编译器和 LMDB 开发包（Debian 上为 `liblmdb-dev`）。确保 PATH 中可用 `buildctl`，Worker 可达且已配置仓库访问权限。**命令会推送镜像。** 测试时请使用独立仓库。

`contexts/` 下每个子目录都要包含 Dockerfile 和 `metadata.json`，例如 `{"target":"registry.example.org/team/demo:trial"}`。运行前替换目标地址，其他文件放在对应子目录内。

批量构建在临时上下文中将独立的 `RUN cat > /file <<'EOF'` 或 `RUN cat <<'EOF' > /file` 改写为原生 `COPY` heredoc。请使用固定的文件路径。命令链、管道和追加重定向会在准备阶段报错并标明原始行号。需要写入文件并调整权限时，使用 `COPY <<'EOF' /file`，然后单独执行 `RUN chmod`。

```bash
go run ./cmd/buildctl-batch build --image-dirs ./contexts \
  --addrs "${BUILDKIT_ADDRS:?}" --concurrency 1 --fail-fast
```

- `BUILDKIT_ADDRS` 填逗号分隔的 buildkitd 地址。并发数由所有地址共享。
- 构建、导出和预热默认使用 OCI。将 `BUILDCTL_BATCH_DEFAULT_IMAGE_TYPE=nydus` 设为环境变量可更改默认值。准备 Runner 前设置该变量，已有 Pod 需重建。显式传入 `--oci` 或 `--oci=false` 可分别选择 OCI 或 Nydus。构建时使用 `--both-formats` 可同时导出两种格式。Nydus 需要兼容的 Worker。
- `--var KEY=value` 替换 Dockerfile 和元数据中的变量，不要用来传凭据。

使用 Kubernetes 包装脚本时设置 `BUILDKIT_SERVICE_NAMESPACE`、`BUILDKIT_SERVICE_DEPLOYMENT`，可选 `BUILDKIT_SERVICE_ADDR`。通过 `--image` 指定运行镜像。`BUILDCTL_BATCH_IMAGE_PULL_SECRET` 指向运行命名空间中的 Secret，使用公开镜像可设为空字符串。仅在需要 Chart 同时创建运行端 Secret 时设置 `imagePullSecrets.batchNamespace`。默认关闭性能分析，可用 `BUILDCTL_BATCH_DAEMON_PPROF_SERVER` 按需开启。

准备 Pod 和 Job 共用以下资源变量，按顺序默认为 `250m`、`1`、`256Mi`、`1Gi`。`BUILDCTL_BATCH_CPU_REQUEST`、`BUILDCTL_BATCH_CPU_LIMIT`、`BUILDCTL_BATCH_MEMORY_REQUEST`、`BUILDCTL_BATCH_MEMORY_LIMIT`。

## 复跑与导出

复用 `--result` 指定的结果库时，已成功的目标会跳过，失败目标默认重试，`--skip-fail` 会跳过失败目标。若相同标签对应的上下文已变化，请换用新的结果库。失败日志默认写入 `logs.jsonl`，可用 `--logs` 分批保存。

导出上例的 OCI 结果，包含失败记录。导出 Nydus 时传入 `--oci=false`。

```bash
go run ./cmd/buildctl-batch export --from-result result.lmdb --oci --with-fail --result report.jsonl
```
