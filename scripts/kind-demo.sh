#!/usr/bin/env bash
# Run only against a new disposable cluster. Never use the caller's kubeconfig.
set -euo pipefail
cd "$(dirname "$0")/.."
profile=${1:-standalone}
case "$profile" in standalone|durable|ci) ;; *) echo "usage: $0 [standalone|durable|ci]" >&2; exit 2 ;; esac
for tool in docker kind kubectl helm jq zip curl openssl; do
  command -v "$tool" >/dev/null || { echo "Missing $tool" >&2; exit 1; }
done
case "$(docker info --format '{{.OSType}}/{{.Architecture}}')" in
  linux/x86_64|linux/amd64) ;;
  *) echo "Use a Linux amd64 Docker engine for the demo." >&2; exit 1 ;;
esac
umask 077
work=$(mktemp -d)
cluster="builds-$(openssl rand -hex 5)"
export KUBECONFIG="$work/config" KIND_EXPERIMENTAL_PROVIDER=docker
image="buildkit-service:$cluster"
created=false
tagged=false
forward_pid=
stop_forward() {
  if [[ -n $forward_pid ]]; then
    kill "$forward_pid" 2>/dev/null || true
    wait "$forward_pid" 2>/dev/null || true
    forward_pid=
  fi
}
cleanup() {
  stop_forward
  if $created; then
    kind delete cluster --name "$cluster" || echo "Remove cluster $cluster manually" >&2
  fi
  if $tagged; then docker image rm "$image" >/dev/null || true; fi
  rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
if [[ -n ${DEMO_IMAGE:-} ]]; then
  docker pull "$DEMO_IMAGE"
  docker tag "$DEMO_IMAGE" "$image"
else
  docker build -f chart/images/buildkit/Dockerfile -t "$image" .
fi
tagged=true
kind create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" --wait 120s
created=true
[[ $(kubectl config current-context) == "kind-$cluster" ]]
kind load docker-image "$image" --name "$cluster"
printf 'FROM scratch\nCOPY message /message\n' > "$work/Dockerfile"
echo hello > "$work/message"
(cd "$work" && zip -q source.zip Dockerfile message)
openssl rand -hex 32 | tr -d '\n' > "$work/token"
printf 'Authorization: Bearer %s\n' "$(cat "$work/token")" > "$work/header"

forward() {
  stop_forward
  kubectl -n "$ns" port-forward "svc/$1" ":$2" >"$work/forward.log" 2>&1 &
  forward_pid=$!
  for _ in {1..60}; do
    port=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\) .*/\1/p' "$work/forward.log" | head -1)
    if [[ -n $port ]]; then url="http://127.0.0.1:$port"; return; fi
    kill -0 "$forward_pid" 2>/dev/null || break
    sleep 1
  done
  cat "$work/forward.log" >&2
  return 1
}

database() {
  # Disposable database for this cluster only. Generate independent credentials.
  openssl rand -hex 32 | tr -d '\n' > "$work/password"
  openssl rand -hex 32 | tr -d '\n' > "$work/shard"
  printf 'postgres://postgres:%s@postgres:5432/postgres?sslmode=disable' "$(cat "$work/password")" > "$work/db"  # pragma: allowlist secret
  kubectl -n "$ns" create secret generic durable-credentials --from-file=api-token="$work/token" \
    --from-file=shard-token="$work/shard" --from-file=database-url="$work/db"
  kubectl -n "$ns" create secret generic db --from-file=POSTGRES_PASSWORD="$work/password"
  kubectl -n "$ns" create deployment postgres --image=postgres:16 --replicas=0
  kubectl -n "$ns" set env deployment/postgres --from=secret/db
  kubectl -n "$ns" expose deployment postgres --port=5432
  kubectl -n "$ns" scale deployment postgres --replicas=1
  kubectl -n "$ns" rollout status deployment/postgres --timeout=180s
  for _ in {1..60}; do
    if kubectl -n "$ns" exec deployment/postgres -- pg_isready -h 127.0.0.1 -U postgres; then return; fi
    sleep 1
  done
  return 1
}

demo() {
  ns=$1
  kubectl create namespace "$ns"
  local service=buildkit-service-buildctl-daemon api_port=80 target=example.invalid/demo:local push=false
  local args=(--set-string "image=$image")
  if [[ $ns == durable ]]; then
    database
    service=builds-durable-entry
    api_port=8080
    args+=(-f deploy/durable.yaml --set-string durableExecution.secretName=durable-credentials
           --set-string "durableExecution.daemonImage=$image,durableExecution.filestoreImage=$image")
  else
    kubectl -n "$ns" create secret generic demo-token --from-file=token="$work/token"
    args+=(--set-string buildctlDaemon.auth.existingSecret=demo-token)
    if [[ $profile == ci ]]; then
      kubectl -n "$ns" create deployment registry --image=registry:2
      kubectl -n "$ns" expose deployment registry --port=5000
      kubectl -n "$ns" rollout status deployment/registry --timeout=180s
      target=registry.standalone.svc:5000/demo:local
      push=true
      args+=(--set 'buildkitdConfig.registryConfigs[0].host=registry.standalone.svc:5000,buildkitdConfig.registryConfigs[0].http=true')
    fi
  fi
  helm install builds chart -n "$ns" "${args[@]}" --wait --timeout 5m
  kubectl -n "$ns" rollout status deployment/buildkit-service --timeout=120s
  if [[ $profile == ci && $ns == durable ]]; then
    local uid
    uid=$(kubectl get namespace "$ns" -o jsonpath='{.metadata.uid}')
    python3 scripts/buildkit_ops.py --context "kind-$cluster" --release builds \
      --namespace "$ns" --namespace-uid "$uid" --timeout 120 verify
  fi
  forward "$service" "$api_port"
  curl -fsS --max-time 10 "$url/healthz"
  local api="$url/v1/builds" id state
  id=$(curl -fsS --max-time 60 -H "@$work/header" -F "file=@$work/source.zip" \
    -F "image=$target" -F "push=$push" "$api" | jq -er .id)
  for _ in {1..90}; do
    state=$(curl -fsS --max-time 10 -H "@$work/header" "$api/$id" | jq -er .status)
    case "$state" in
      succeeded) break ;;
      failed|canceled|cancelled) curl -fsS -H "@$work/header" "$api/$id/logs" >&2; return 1 ;;
    esac
    sleep 2
  done
  [[ $state == succeeded ]] || { echo "Build timed out ($state)" >&2; return 1; }
  echo "$ns build $id succeeded"
  if $push; then
    forward registry 5000
    curl -fsS --max-time 10 "$url/v2/demo/tags/list" | jq -e '.tags | index("local") != null'
  fi
}

if [[ $profile == ci ]]; then
  demo standalone
  demo durable
  if [[ -n ${DEMO_EXPORT:-} ]]; then docker save -o "$DEMO_EXPORT" "$image"; fi
else
  demo "$profile"
  echo "API $url · curl -H @$work/header $url/v1/builds/$id"
  echo "KUBECONFIG=$KUBECONFIG · Ctrl+C deletes this demo cluster and its data."
  wait "$forward_pid"
fi
