# Development

English · [简体中文](zh-CN/development.md) · [Documentation](README.md)

## Follow a build through the code

| Change | Start with |
| --- | --- |
| HTTP submission and cancellation | [Standalone handlers and route registration](../cmd/buildctl-daemon/main.go) and [durable handlers](../cmd/buildctl-daemon/durable_http.go) |
| Archive and Dockerfile handling | [Durable ZIP inspection](../cmd/buildctl-daemon/durable_zip.go) and [shared preprocessing](../pkg/dockerfilepreprocess/) |
| State and input storage | [Queue, leases and recovery](../internal/durable/) and [file shard server](../cmd/buildctl-filestore/) |
| Worker selection and output | [Executor](../cmd/buildctl-daemon/executor.go), [worker discovery](../cmd/buildctl-daemon/worker_discovery.go) and [publication](../cmd/buildctl-daemon/executor_publish.go) |
| Capacity and rollout | [Live limits](../internal/livelimits/), [Helm templates](../chart/templates/) and [operations CLI](../scripts/buildkit_ops.py) |
| Direct batch builds | [Batch commands](../cmd/buildctl-batch/main.go) invoke `buildctl` independently of the HTTP queue. |

For schema changes, add the next numbered SQL file under [migrations](../internal/durable/migrations/) and register it in [migrations.go](../internal/durable/migrations.go). Test a fresh database, an upgrade and a second run against the upgraded schema.

## Verification

Run from the repository root. Use the Go version in [go.mod](../go.mod), a C compiler and LMDB headers and library on Linux with cgo, Git, Make, Bash, Helm and Python 3 with PyYAML and requests. Allow loopback listeners. Set `DURABLE_TEST_DATABASE` to a disposable PostgreSQL database for integration tests. Without it those tests skip.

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

- `make fmt-check` checks tracked Go files. If it fails, run `make fmt` and review the diff before staging.
- For concurrency changes run `go test -race ./internal/... ./cmd/buildctl-daemon`.
- For API changes follow the [compatibility checks](v1-compat-regression.md). To test attempt tag cleanup, set `REGISTRY_TEST_URL` to the URL of a disposable registry such as `registry:3` with deletion enabled and authentication disabled. Run `bash scripts/test-registry-attempt-retention.sh`. It creates two tags, deletes the attempt tag and checks that the final tag still resolves.
- For documentation changes check links, heading anchors and matching examples in both languages. Follow [AGENTS.md](../AGENTS.md) for repository conventions.
