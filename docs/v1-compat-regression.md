# Build API compatibility checks

Use the same catalog against the standalone daemon and the [durable entry](distributed-daemon.md). Run from the repository root with Go, Bash and jq.

## Local contract

Run the [shared cases](../compat/cases.go) against an in-process server with a fake build runner. This step requires loopback access only.

```bash
go test -count=1 ./cmd/buildctl-daemon -run TestV1Compat -v
```

## Remote protocol checks

Use an isolated, authenticated entry. Set `BASE_URL` to its service root without `/v1` and provide its bearer token in `BUILDCTL_TOKEN`. Save each report before testing the next entry. The suite expects unauthorized requests to return 401 and checks registry host restrictions. The unauthenticated README example cannot satisfy this contract.

```bash
set -euo pipefail
go run ./cmd/v1compat -base "${BASE_URL:?}" \
  -token-env BUILDCTL_TOKEN -classes protocol -out report.json
jq -e 'length > 0 and all(.[]; .pass and ((.skipped // "") == ""))' report.json
```

A failed case returns a nonzero status even when the CLI writes a report. The CLI permits skips. Require a nonempty report and reject every skipped required case. Inspect the report even when the command fails.

## Isolated integration checks

Use a disposable deployment and registry with distinct test tags, an existing manifest and a known missing tag. These tests can submit, cancel and push real builds. Never use production targets. The intake suite expects OCI by default. Pass `-default-image-type nydus` for the standalone binary with no format override, or specify `both` for a dual-format default. If the default queue has a custom name, pass `-default-mode NAME` to the intake suite. Set `COMPAT_MODE` to a configured non-default mode when available.

```bash
set -euo pipefail
go run ./cmd/v1compat -base "${BASE_URL:?}" -token-env BUILDCTL_TOKEN \
  -classes intake,registry,optional -intake-image "${COMPAT_TEST_IMAGE:?}" \
  -mode "${COMPAT_MODE:-}" -registry-existing "${REGISTRY_EXISTING:?}" \
  -registry-missing "${REGISTRY_MISSING:?}" -out integration.json
jq -e --arg mode "${COMPAT_MODE:-}" '
  any(.[]; .class == "intake") and any(.[]; .class == "registry") and
  all(.[]; if (.skipped // "") != "" then
    .name == "optional/mode-echo" and $mode == ""
  else .pass end)' integration.json
```

Both the synchronous build and the asynchronous log check require a successful build. The fixture uses a named scratch stage with a local file, so it needs no base image pull.

Only `optional/mode-echo` may skip when no extra mode is configured. Compare outcomes by case name. Build IDs, timestamps and durations can differ.

## Durable execution

Run the [database and offline chart checks](development.md#verification) before exercising recovery in an isolated deployment.

- Query an accepted ID through a different entry. Verify that executor replacement preserves the ID and that cancellation reaches a terminal state.
- With `directPush=true`, verify the final tag and pull by digest. Check that a failed follower verification falls back to an independent build.
- Only with `directPush=false`, verify private attempt tags, publication recovery and final tag promotion. Do not require an intermediate tag for direct pushes.
- Follow the [database recovery checklist](distributed-daemon.md#verify-database-recovery) before relying on failover or restore.
