# BuildKit Service

English · [简体中文](README.zh-CN.md)

Build OCI images using upstream [BuildKit](https://github.com/moby/buildkit) workers. Nydus exports require a compatible worker image. Use the HTTP API for individual jobs or the batch CLI for multiple contexts. Durable deployments keep job state in PostgreSQL and inputs on file shards.

On Linux, use the [batch CLI](docs/buildctl-batch.md) only for direct worker access with registry push permissions. For a shared queue and recovery across restarts, see [durable builds](docs/distributed-daemon.md).

## Quick start

With a Linux amd64 Docker engine, Kind, kubectl, Helm, Bash, curl, jq, zip and OpenSSL, run this from the repository root. The script creates a disposable cluster, builds the image and verifies a first OCI job. Ctrl+C deletes the cluster. Pass `durable` to try persistent queues. See the [deployment guide](docs/deployment.md).

```bash
bash scripts/kind-demo.sh
```

## Use an existing buildkitd

From the repository root, use Go 1.25+, Bash, curl, jq and zip. Start a standalone entry against a trusted local buildkitd listening on TCP port 9094. This unauthenticated example binds only to loopback.

```bash
go run ./cmd/buildctl-daemon --listen 127.0.0.1:18080 \
  --buildkitd-addr tcp://127.0.0.1:9094 --work-dir "$(mktemp -d)"
```

In a second shell, check the entry and submit a small OCI build. The image stays unpublished.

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

Repeat the last command while the status is `queued` or `running`. Expect `succeeded`. On failure, run `curl -fsS "$base/$id/logs"`. Stop the entry with Ctrl+C.

Next steps · [Kubernetes](docs/deployment.md) · [HTTP API](docs/buildctl-daemon.md) · [Development](docs/development.md) · [Documentation](docs/README.md)

[Apache License 2.0](LICENSE)
