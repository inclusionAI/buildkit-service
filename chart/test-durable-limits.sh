#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
render() {
  helm template live chart --namespace test \
    --set durableExecution.enabled=true,durableExecution.daemonImage=test,durableExecution.filestoreImage=test,durableExecution.secretName=test \
    --set durableExecution.executor.workersConfigMap=workers "$@"
}
discovery=(--set durableExecution.executor.workerDiscovery.enabled=true,durableExecution.executor.workerDiscovery.labelSelector=pool)
live=(--set durableExecution.liveLimits.enabled=true)
tmp=$(mktemp -d)
trap 'rm -f "$tmp/base" "$tmp/live" "$tmp/next" "$tmp/a" "$tmp/b"; rmdir "$tmp"' EXIT
render >"$tmp/base"
grep -q 'workers.json' "$tmp/base"
if grep -q 'BUILDKIT_LIMITS_CONFIGMAP' "$tmp/base"; then exit 1; fi
if render "${live[@]}" >/dev/null 2>&1; then exit 1; fi
if render "${discovery[@]}" "${live[@]}" --set durableExecution.liveLimits.limits.poolConcurrency=0 >/dev/null 2>&1; then exit 1; fi
render "${discovery[@]}" "${live[@]}" >"$tmp/live"
render "${discovery[@]}" "${live[@]}" --set durableExecution.liveLimits.limits.poolConcurrency=12 >"$tmp/next"
test "$(grep -c BUILDKIT_LIMITS_CONFIGMAP "$tmp/live")" = 3
test "$(grep -c 'mountPath: /etc/buildkit-limits, readOnly: true}' "$tmp/live")" = 3
grep -q 'resourceNames: \["live-durable-limits"\]' "$tmp/live"
grep -q 'limits.json: .*12' "$tmp/next"
grep -v '^  limits.json:' "$tmp/live" >"$tmp/a"
grep -v '^  limits.json:' "$tmp/next" >"$tmp/b"
diff -u "$tmp/a" "$tmp/b"
