#!/usr/bin/env bash

set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "usage: $0 <tcp://buildkitd-ip:port> <buildctl-path>" >&2
  exit 2
fi

buildkit_addr="$1"
buildctl_bin="$2"
test_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
work_dir="$(mktemp -d)"
trap 'rm -rf "${work_dir}"' EXIT

go_bin="${GO:-}"
if [[ -z "${go_bin}" ]]; then
  go_bin="$(command -v go || true)"
fi
if [[ -z "${go_bin}" && -x /usr/local/go/bin/go ]]; then
  go_bin=/usr/local/go/bin/go
fi
if [[ -z "${go_bin}" ]]; then
  echo "go is required to build the linux/amd64 port listener" >&2
  exit 2
fi

context_dir="${work_dir}/context"
mkdir -p "${context_dir}"
cp "${test_dir}/Dockerfile" "${context_dir}/Dockerfile"
env CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
  "${go_bin}" build -o "${context_dir}/listener" "${test_dir}/listener.go"

run_build() {
  local run_id="$1"
  "${buildctl_bin}" \
    --addr "${buildkit_addr}" \
    build \
    --frontend dockerfile.v0 \
    --local "context=${context_dir}" \
    --local "dockerfile=${context_dir}" \
    --opt filename=Dockerfile \
    --opt "build-arg:RUN_ID=${run_id}" \
    --output "type=local,dest=${work_dir}/out-${run_id}" \
    >"${work_dir}/${run_id}.log" 2>&1
}

run_build first &
first_pid=$!
run_build second &
second_pid=$!

status=0
wait "${first_pid}" || status=1
wait "${second_pid}" || status=1

if [[ "${status}" -ne 0 ]]; then
  echo "first build log:" >&2
  sed -n '1,240p' "${work_dir}/first.log" >&2
  echo "second build log:" >&2
  sed -n '1,240p' "${work_dir}/second.log" >&2
  exit "${status}"
fi

grep -Fxq first "${work_dir}/out-first/result"
grep -Fxq second "${work_dir}/out-second/result"
echo "same-worker concurrent port isolation passed"
