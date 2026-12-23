#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
unset BUILDCTL_BATCH_CPU_REQUEST BUILDCTL_BATCH_CPU_LIMIT BUILDCTL_BATCH_MEMORY_REQUEST BUILDCTL_BATCH_MEMORY_LIMIT
export BUILDCTL_BATCH_IMAGE=example.invalid/runner:demo
source ./buildctl-batch
for rendered in "$(render_prepare_manifest demo default)" "$(render_job_manifest demo default 60)"; do
  for value in 250m 1 256Mi 1Gi; do
    grep -Fq ": \"$value\"" <<<"$rendered"
  done
done
export BUILDCTL_BATCH_CPU_REQUEST=500m BUILDCTL_BATCH_CPU_LIMIT=2
export BUILDCTL_BATCH_MEMORY_REQUEST=512Mi BUILDCTL_BATCH_MEMORY_LIMIT=2Gi
source ./buildctl-batch
rendered=$(render_job_manifest demo default 60)
for value in 500m 2 512Mi 2Gi; do
  grep -Fq ": \"$value\"" <<<"$rendered"
done
if (RUNNER_CPU_REQUEST=invalid; render_runner_pod_spec) >/dev/null 2>&1; then
  exit 1
fi
export BUILDCTL_BATCH_DEFAULT_IMAGE_TYPE=nydus
rendered=$(render_prepare_manifest demo default)
grep -Fq 'name: BUILDCTL_BATCH_DEFAULT_IMAGE_TYPE' <<<"$rendered"
grep -Fq 'value: "nydus"' <<<"$rendered"
build_query_from_args --oci=false
export_query_from_args --oci=false
preheat_query_from_args --oci=false
[[ "$BUILD_QUERY" == oci=false && "$EXPORT_QUERY" == oci=false && "$PREHEAT_QUERY" == oci=false ]]
