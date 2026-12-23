#!/usr/bin/env bash
set -euo pipefail

chart_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
check_timeout() {
  local expected="$1" rendered
  shift
  rendered="$(helm template check "$chart_dir" --show-only templates/durable-control.yaml \
    --set durableExecution.enabled=true,durableExecution.secretName=test \
    --set durableExecution.daemonImage=test,durableExecution.filestoreImage=test \
    --set durableExecution.executor.workersConfigMap=test "$@")"
  awk -v flag="--durable-max-build-time=$expected" '
    /^  name: / { name=$2 }
    /--durable-max-build-time=/ {
      if (name != "check-durable-entry" || $2 != "\"" flag "\"") bad=1
      count++
    }
    END { exit (bad || count != 1) }
  ' <<<"$rendered"
}

check_timeout 48h
check_timeout 25h30m --set-string durableExecution.entry.maxBuildTime=25h30m
