#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
render() {
  helm template check chart --namespace test \
    --set durableExecution.enabled=true,durableExecution.daemonImage=test,durableExecution.filestoreImage=test,durableExecution.secretName=test \
    --set durableExecution.executor.workerDiscovery.enabled=true,durableExecution.executor.workerDiscovery.labelSelector=pool "$@"
}
base=$(render)
[[ "$base" != *"buildkit-service.io/sampler"* ]]
if render --set durableExecution.nodePressure.mode=enforce >/dev/null 2>&1; then exit 1; fi
for mode in shadow enforce; do
  out=$(render --show-only templates/durable-pressure.yaml --set "durableExecution.nodePressure.mode=$mode,durableExecution.nodePressure.nodeSelector.pool=workers")
  [[ "$out" == *"--mode=$mode"* && "$out" == *"kind: DaemonSet"* ]]
  [[ "$out" == *'tcpSocket: {port: 9127}'* && "$out" != *'/sample,'* ]]
  [[ "$out" == *'limits: {cpu: "1", memory: 96Mi}'* ]]
  if [[ "$mode" == shadow ]]; then
    [[ "$out" != *"database-url"* ]]
  else
    [[ "$out" == *"database-url"* ]]
  fi
done
pin="registry.invalid/test@sha256:$(printf '%064d' 0)"
guard() {
  render --show-only templates/durable-reclaim.yaml \
    --set "durableExecution.nodePressure.mode=$1,durableExecution.nodePressure.nodeSelector.pool=workers,durableExecution.nodePressure.reclaim.mode=$2,durableExecution.nodePressure.reclaim.hostname=n1,durableExecution.nodePressure.onlyNode=$3,durableExecution.nodePressure.reclaim.image=$pin"
}
if guard shadow active n1 >/dev/null 2>&1; then exit 1; fi
if guard enforce active n2 >/dev/null 2>&1; then exit 1; fi
out=$(guard shadow shadow n1)
[[ "$out" != *hostPath* && "$out" != *database-url* ]]
out=$(guard enforce active n1)
[[ "$out" == *"/proc/sys/vm/drop_caches"* && "$out" != *"privileged: true"* ]]
out=$(render --show-only templates/durable-pressure.yaml --set durableExecution.nodePressure.mode=enforce,durableExecution.nodePressure.nodeSelector.pool=workers,durableExecution.nodePressure.onlyNode=n1)
[[ "$out" == *"--only-node=n1"* ]]
