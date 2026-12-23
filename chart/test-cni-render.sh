#!/usr/bin/env bash

set -euo pipefail

chart_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
work_dir="$(mktemp -d)"
trap 'rm -rf "${work_dir}"' EXIT

helm lint "${chart_dir}"

helm template buildkit-service "${chart_dir}" \
  --namespace buildkit-service \
  --show-only templates/configmap.yaml \
  >"${work_dir}/default.yaml"

if grep -Fq 'networkMode =' "${work_dir}/default.yaml"; then
  echo "default render must preserve BuildKit network auto-detection" >&2
  exit 1
fi

if grep -Fq 'cni.json:' "${work_dir}/default.yaml"; then
  echo "default render must not add a CNI config" >&2
  exit 1
fi

helm template buildkit-service "${chart_dir}" \
  --namespace buildkit-service \
  --show-only templates/configmap.yaml \
  --set-string buildkitdConfig.worker.oci.networkMode=cni \
  --set-string buildkitdConfig.worker.oci.cniConfigPath=/etc/buildkit/cni.json \
  --set-string buildkitdConfig.worker.oci.cniBinaryPath=/usr/lib/cni \
  --set buildkitdConfig.worker.oci.cniPoolSize=16 \
  --set-string buildkitdConfig.cniConfig.cniVersion=0.4.0 \
  --set-string buildkitdConfig.cniConfig.name=buildkit \
  --set-string buildkitdConfig.cniConfig.type=bridge \
  --set-string buildkitdConfig.cniConfig.bridge=buildkit0 \
  --set buildkitdConfig.cniConfig.isDefaultGateway=true \
  --set buildkitdConfig.cniConfig.ipMasq=true \
  --set-string buildkitdConfig.cniConfig.ipam.type=host-local \
  --set-string buildkitdConfig.cniConfig.ipam.subnet=172.30.0.0/16 \
  >"${work_dir}/cni.yaml"

grep -Fq 'networkMode = "cni"' "${work_dir}/cni.yaml"
grep -Fq 'cniConfigPath = "/etc/buildkit/cni.json"' "${work_dir}/cni.yaml"
grep -Fq 'cniBinaryPath = "/usr/lib/cni"' "${work_dir}/cni.yaml"
grep -Fq 'cniPoolSize = 16' "${work_dir}/cni.yaml"
grep -Fq 'cni.json: |' "${work_dir}/cni.yaml"
grep -Fq '"bridge": "buildkit0"' "${work_dir}/cni.yaml"
grep -Fq '"subnet": "172.30.0.0/16"' "${work_dir}/cni.yaml"

helm template buildkit-service "${chart_dir}" \
  --namespace buildkit-service \
  --show-only templates/deployment.yaml \
  --set-string buildkitdConfig.worker.oci.networkMode=cni \
  --set-string buildkitdConfig.worker.oci.cniConfigPath=/etc/buildkit/cni.json \
  --set-string buildkitdConfig.cniConfig.cniVersion=0.4.0 \
  --set-string buildkitdConfig.cniConfig.name=buildkit \
  --set-string buildkitdConfig.cniConfig.type=bridge \
  >"${work_dir}/deployment.yaml"

grep -Fq 'mountPath: "/etc/buildkit/cni.json"' "${work_dir}/deployment.yaml"
grep -Fq 'subPath: cni.json' "${work_dir}/deployment.yaml"

helm template buildkit-service "${chart_dir}" \
  --namespace buildkit-service \
  --show-only templates/buildctl-daemon-deployment.yaml \
  --set-string buildctlDaemon.image=registry.example.com/buildkit:daemon-canary \
  >"${work_dir}/daemon.yaml"

grep -Fq 'image: registry.example.com/buildkit:daemon-canary' "${work_dir}/daemon.yaml"

echo "BuildKit CNI chart render checks passed"
