# Batch builds

English · [简体中文](zh-CN/buildctl-batch.md)

Use the batch CLI when each child directory is a separate build context. The [result store](../cmd/buildctl-batch/lmdb_store_linux.go) requires Linux, cgo, a C compiler and the LMDB development package (for example, `liblmdb-dev` on Debian). Install `buildctl` on PATH, verify worker connectivity and configure registry access. **The command pushes images.** Use a disposable repository for tests.

Each child of `contexts/` must contain a Dockerfile and a `metadata.json` such as `{"target":"registry.example.org/team/demo:trial"}`. Replace the target before running. Keep other files inside the corresponding child directory.

Batch preparation rewrites a standalone `RUN cat > /file <<'EOF'` or `RUN cat <<'EOF' > /file` as a native `COPY` heredoc in a temporary context. Use a literal path. Command chains, pipes and append redirects fail preparation with the original line number. To create a file and set permissions, use `COPY <<'EOF' /file` followed by a separate `RUN chmod` instruction.

```bash
go run ./cmd/buildctl-batch build --image-dirs ./contexts \
  --addrs "${BUILDKIT_ADDRS:?}" --concurrency 1 --fail-fast
```

- Set `BUILDKIT_ADDRS` to comma-separated buildkitd addresses. Concurrency is shared across these addresses.
- Build, export and preheat default to OCI. Set `BUILDCTL_BATCH_DEFAULT_IMAGE_TYPE=nydus` before starting the CLI or creating the runner Pod. Recreate existing runners to change their default. Explicit `--oci` or `--oci=false` selects OCI or Nydus respectively. Use `--both-formats` for a dual build. Nydus requires a compatible worker.
- Use `--var KEY=value` for substitutions in the Dockerfile and metadata. Keep credentials out of substituted files.

For the Kubernetes wrapper, set `BUILDKIT_SERVICE_NAMESPACE`, `BUILDKIT_SERVICE_DEPLOYMENT` and optionally `BUILDKIT_SERVICE_ADDR`. Use `--image` for the runner. Set `BUILDCTL_BATCH_IMAGE_PULL_SECRET` to a Secret in the runner namespace or an empty string for public images. Only set `imagePullSecrets.batchNamespace` if the chart should also provision the runner Secret there. Profiling stays off unless `BUILDCTL_BATCH_DAEMON_PPROF_SERVER` is set.

Preparation pods and jobs use `BUILDCTL_BATCH_CPU_REQUEST`, `BUILDCTL_BATCH_CPU_LIMIT`, `BUILDCTL_BATCH_MEMORY_REQUEST`, `BUILDCTL_BATCH_MEMORY_LIMIT` (defaults of `250m`, `1`, `256Mi`, `1Gi` respectively).

## Resume and export

Reusing the same `--result` database skips successful targets and retries failures unless you pass `--skip-fail`. Use a fresh database when the context changes under an existing tag. Failed build logs go to `logs.jsonl` by default. Use `--logs` to separate runs.

Export the OCI results from the example, including failures. Use `--oci=false` for Nydus.

```bash
go run ./cmd/buildctl-batch export --from-result result.lmdb --oci --with-fail --result report.jsonl
```
