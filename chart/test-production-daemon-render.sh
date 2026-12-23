#!/usr/bin/env bash
set -euo pipefail

chart_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
render() {
  helm template buildkit-service "$chart_dir" --namespace buildkit-service \
    --show-only templates/buildctl-daemon-deployment.yaml "$@"
}

baseline="$(render \
  --set buildctlDaemon.goMemLimit=2GiB \
  --set buildctlDaemon.maxConcurrency=16 \
  --set buildctlDaemon.addrConcurrency=4 \
  --set buildctlDaemon.keepTTL=30m \
  --set-string buildctlDaemon.sharedBaseImage=registry.example.com/team/base:stable)"
grep -A1 'name: GOMEMLIMIT' <<<"$baseline" | grep -Fq 'value: "2GiB"'
grep -A1 -- '--max-concurrency' <<<"$baseline" | grep -Fq '"16"'
grep -A1 -- '--addr-concurrency' <<<"$baseline" | grep -Fq '"4"'
grep -A1 -- '--keep-ttl' <<<"$baseline" | grep -Fq '"30m"'
grep -A1 'name: BUILDCTL_DAEMON_SHARED_BASE_IMAGE' <<<"$baseline" | grep -Fq 'value: "registry.example.com/team/base:stable"'
default_render="$(render)"
if grep -Eq 'name: (GOMEMLIMIT|BUILDCTL_DAEMON_SHARED_BASE_IMAGE)' <<<"$default_render"; then
  echo "unexpected daemon override in default chart" >&2
  exit 1
fi

# A missing or external token must never result in a chart-generated credential.
grep -Fq 'name: "buildkit-service-buildctl-daemon-token"' <<<"$default_render"
external="$(render --set-string buildctlDaemon.auth.existingSecret=example-auth)"
grep -Fq 'name: "example-auth"' <<<"$external"
secrets() {
  helm template buildkit-service "$chart_dir" "$@"
}
default_objects="$(secrets)"
if grep -q '^  token:' <<<"$default_objects"; then
  echo "unexpected token in default chart" >&2
  exit 1
fi
managed="$(secrets --set-string buildctlDaemon.auth.token=example)"
grep -q '^  token:' <<<"$managed"
if secrets --set-string buildctlDaemon.auth.token=example,buildctlDaemon.auth.existingSecret=example-auth >/dev/null 2>&1; then
  echo "expected conflicting token sources to be rejected" >&2
  exit 1
fi

portable="$(helm template demo "$chart_dir" -n sandbox --set fullnameOverride=workers)"
grep -Fq 'tcp://workers.sandbox.svc:9094' <<<"$portable"
if grep -Eq 'namespace: default$|^kind: Secret$|registry-dockerhub|key: owner|--pprof-listen' <<<"$portable"; then
  echo "unexpected deployment-specific defaults" >&2
  exit 1
fi
custom="$(render --set buildctlDaemon.defaultMode=custom,buildctlDaemon.modes.custom.concurrency=2,buildctlDaemon.modes.custom.schedulingPolicy=base_image)"
grep -Fq 'base_image' <<<"$custom"
for flag in buildctlDaemon.modes.unknown.concurrency=1 buildctlDaemon.modes.default_mode.schedulingPolicy=invalid; do
  if render --set "$flag" >/dev/null 2>&1; then
    echo "expected invalid mode configuration to fail" >&2
    exit 1
  fi
done

for role in buildctlDaemon buildctlDaemonCanary; do
  for setting in 'modes.default_mode.concurrency=0' 'modes.default_mode.concurrency=101' \
    'acrRoutingTargets[0]=one.example.org' 'modes.default_mode.routingEnabled=true'; do
    if render --set "buildctlDaemonCanary.enabled=true,buildctlDaemonCanary.image=example.invalid/daemon:v1" \
      --set "$role.maxConcurrency=100,$role.modes.default_mode.concurrency=1,$role.$setting" >/dev/null 2>&1; then
      echo "accepted invalid $role.$setting" >&2
      exit 1
    fi
  done
done
