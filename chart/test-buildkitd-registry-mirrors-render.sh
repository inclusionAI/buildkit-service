#!/usr/bin/env bash
set -euo pipefail

chart_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT

quickstart=(--values "$chart_dir/values-quickstart.yaml")
build_args=(--namespace buildkit-service --set packageMirror.enabled=false
  --set-string buildctlDaemon.auth.token=ci-lint-placeholder)
mirror_namespace=dependency-cache
config_only=(--show-only templates/configmap.yaml)

fail() {
  echo "buildkitd registry mirrors render test: $*" >&2
  exit 1
}

assert_contains() {
  grep -Fq -- "$1" "$2" || fail "expected '$1' in $2"
}

assert_absent() {
  if grep -Fq -- "$1" "$2"; then
    fail "did not expect '$1' in $2"
  fi
}

helm template buildkit-service "$chart_dir" "${quickstart[@]}" "${build_args[@]}" \
  --set buildkitdConfig.usePackageMirrorRegistries=false > "$tmp_dir/build-only.yaml"
assert_absent 'name: registry-dockerhub' "$tmp_dir/build-only.yaml"
assert_absent 'registry-dockerhub.package-mirror.svc.cluster.local' "$tmp_dir/build-only.yaml"
assert_absent '[registry."docker.io"]' "$tmp_dir/build-only.yaml"
assert_contains 'networkMode = "cni"' "$tmp_dir/build-only.yaml"

# Only the BuildKit release sets its worker image to this origin. The shared
# mirror.always setting also selects the Service in the Package Mirror release.
cat > "$tmp_dir/split-registries.yaml" <<'YAML'
registries:
  - name: example
    host: registry.example.com
    remoteUrl: https://registry.example.com
    mirror:
      serviceName: registry-example
      enabled: true
      always: true
YAML
mirror_service=registry-example
mirror_host="$mirror_service.$mirror_namespace.svc.cluster.local"
split_args=(--values "$tmp_dir/split-registries.yaml" --set-string "packageMirror.namespaceOverride=$mirror_namespace")
split_build_args=("${build_args[@]}" "${split_args[@]}" "${config_only[@]}"
  --set-string image=registry.example.com/buildkit/service:test)

helm template buildkit-service "$chart_dir" "${quickstart[@]}" "${split_build_args[@]}" \
  --set buildkitdConfig.usePackageMirrorRegistries=true > "$tmp_dir/split-build.yaml"
assert_contains '[registry."registry.example.com"]' "$tmp_dir/split-build.yaml"
assert_contains "mirrors = [\"$mirror_host\"]" "$tmp_dir/split-build.yaml"
assert_contains "[registry.\"$mirror_host\"]" "$tmp_dir/split-build.yaml"
assert_contains 'http = true' "$tmp_dir/split-build.yaml"

# Older release values can omit the new key.
helm template buildkit-service "$chart_dir" "${quickstart[@]}" "${split_build_args[@]}" \
  --set buildkitdConfig.usePackageMirrorRegistries=null > "$tmp_dir/split-build-old-values.yaml"
cmp -s "$tmp_dir/split-build.yaml" "$tmp_dir/split-build-old-values.yaml" \
  || fail "missing switch must preserve generated mirror routes"

helm template package-mirror "$chart_dir" "${quickstart[@]}" "${split_args[@]}" \
  --values "$chart_dir/values-separate-workers.yaml" \
  --namespace "$mirror_namespace" --set buildkit.enabled=false \
  --set buildkitdConfig.usePackageMirrorRegistries=false > "$tmp_dir/split-mirror.yaml"
assert_absent 'buildkitd.toml:' "$tmp_dir/split-mirror.yaml"
awk -v expected_name="  name: $mirror_service" -v expected_namespace="  namespace: $mirror_namespace" '
  /^---$/ { is_service = found_name = found_namespace = 0 }
  $0 == "kind: Service" { is_service = 1 }
  $0 == expected_name { found_name = 1 }
  $0 == expected_namespace { found_namespace = 1 }
  is_service && found_name && found_namespace { found = 1; exit }
  END { exit !found }
' "$tmp_dir/split-mirror.yaml" || fail "expected Service $mirror_service in namespace $mirror_namespace"

helm template buildkit-service "$chart_dir" "${quickstart[@]}" "${build_args[@]}" "${config_only[@]}" \
  --set buildkitdConfig.usePackageMirrorRegistries=false \
  --set-string 'buildkitdConfig.registryMirrors[0].host=docker.io' \
  --set-string 'buildkitdConfig.registryMirrors[0].mirrors[0]=mirror.example.com:5000' \
  --set-string 'buildkitdConfig.registryConfigs[0].host=mirror.example.com:5000' \
  --set 'buildkitdConfig.registryConfigs[0].http=true' > "$tmp_dir/manual.yaml"
assert_contains '[registry."docker.io"]' "$tmp_dir/manual.yaml"
assert_contains 'mirrors = ["mirror.example.com:5000"]' "$tmp_dir/manual.yaml"
assert_contains '[registry."mirror.example.com:5000"]' "$tmp_dir/manual.yaml"
assert_contains 'http = true' "$tmp_dir/manual.yaml"
assert_absent 'registry-dockerhub.package-mirror.svc.cluster.local' "$tmp_dir/manual.yaml"

echo "buildkitd registry mirrors render test: PASS"
