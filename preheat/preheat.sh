#!/usr/bin/env bash
# Submit a Kubernetes Job to preheat images in Dragonfly seed peer caches.
#
# The script returns after submission. The Pod installs grpcurl and calls
# Scheduler.PreheatImage for each image. Kubernetes cleans up the Job and
# its Pod after the configured TTL expires.
#
# Anyone who can read the Job can see any supplied registry credentials.
#
# From the repository root, replace the sample image before running
#   bash preheat/preheat.sh --image-list preheat/images.txt
# Run with --help for all options.

set -euo pipefail

# ---- defaults ----
IMAGE_LIST=""
USERNAME=""
PASSWORD=""
NAMESPACE="default"
NAME=""
SCHEDULER_ADDR="dragonfly-scheduler.dragonfly-system.svc.cluster.local:8002"
INTERVAL_SECONDS="10"
RUNNER_IMAGE="ubuntu:22.04"
KUBECONFIG_PATH="${KUBECONFIG:-}"
TTL_SECONDS="600"

die() {
	echo "Error: $*" >&2
	exit 1
}

usage() {
	cat <<'EOF'
Usage: preheat.sh --image-list FILE [options]

Required:
  --image-list FILE        One fully qualified image per line. Blank lines and
                           lines starting with # are ignored.

Optional registry credentials (visible in the Job):
  --username USER          Registry username
  --password PASS          Registry password

Options:
  --namespace NS           Target namespace (default: default)
  --name NAME              Job name (default: preheat-<random suffix>).
                           Keep the default for concurrent runs.
  --scheduler-addr ADDR    Dragonfly Scheduler gRPC address
                           (default: dragonfly-scheduler.dragonfly-system.svc.cluster.local:8002)
  --interval SECONDS       Delay between preheat requests (default: 10)
  --ttl SECONDS            Delay before cleanup after the Job ends (default: 600)
  --image IMAGE            Job container image (default: ubuntu:22.04)
  --kubeconfig FILE        Path to the kubeconfig file (default: $KUBECONFIG)
  -h, --help               Show this help
EOF
}

# ---- parse args ----
while [[ $# -gt 0 ]]; do
	case "$1" in
	--image-list) IMAGE_LIST="$2"; shift 2 ;;
	--image-list=*) IMAGE_LIST="${1#*=}"; shift ;;
	--username) USERNAME="$2"; shift 2 ;;
	--username=*) USERNAME="${1#*=}"; shift ;;
	--password) PASSWORD="$2"; shift 2 ;;
	--password=*) PASSWORD="${1#*=}"; shift ;;
	--namespace) NAMESPACE="$2"; shift 2 ;;
	--namespace=*) NAMESPACE="${1#*=}"; shift ;;
	--name) NAME="$2"; shift 2 ;;
	--name=*) NAME="${1#*=}"; shift ;;
	--scheduler-addr) SCHEDULER_ADDR="$2"; shift 2 ;;
	--scheduler-addr=*) SCHEDULER_ADDR="${1#*=}"; shift ;;
	--interval) INTERVAL_SECONDS="$2"; shift 2 ;;
	--interval=*) INTERVAL_SECONDS="${1#*=}"; shift ;;
	--ttl) TTL_SECONDS="$2"; shift 2 ;;
	--ttl=*) TTL_SECONDS="${1#*=}"; shift ;;
	--image) RUNNER_IMAGE="$2"; shift 2 ;;
	--image=*) RUNNER_IMAGE="${1#*=}"; shift ;;
	--kubeconfig) KUBECONFIG_PATH="$2"; shift 2 ;;
	--kubeconfig=*) KUBECONFIG_PATH="${1#*=}"; shift ;;
	-h|--help) usage; exit 0 ;;
	*) die "unknown flag: $1 (see --help)" ;;
	esac
done

# ---- validate ----
command -v kubectl >/dev/null 2>&1 || die "kubectl not found in PATH"
[[ -n "${IMAGE_LIST}" ]] || die "--image-list is required (see --help)"
[[ -f "${IMAGE_LIST}" ]] || die "image list file not found: ${IMAGE_LIST}"
[[ "${INTERVAL_SECONDS}" =~ ^[0-9]+$ ]] || die "--interval must be a non-negative integer"
[[ "${TTL_SECONDS}" =~ ^[0-9]+$ ]] || die "--ttl must be a non-negative integer"

if [[ -z "${NAME}" ]]; then
	NAME="preheat-$(LC_ALL=C tr -dc 'a-z0-9' </dev/urandom 2>/dev/null | head -c 8 || echo "$$")"
fi
JOB_NAME="${NAME}"

# Base64 preserves line breaks when the image list is embedded in the Job YAML.
IMAGES_B64="$(base64 < "${IMAGE_LIST}" | tr -d '\n')"

KUBECTL=(kubectl)
[[ -n "${KUBECONFIG_PATH}" ]] && KUBECTL+=(--kubeconfig "${KUBECONFIG_PATH}")
KUBECTL+=(--namespace "${NAMESPACE}")

echo ">> namespace=${NAMESPACE} job=${JOB_NAME} scheduler=${SCHEDULER_ADDR} interval=${INTERVAL_SECONDS}s ttl=${TTL_SECONDS}s"

# Submit the Job without waiting for preheating to finish.
"${KUBECTL[@]}" apply -f - <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: ${JOB_NAME}
  namespace: ${NAMESPACE}
  labels:
    app: preheat
spec:
  ttlSecondsAfterFinished: ${TTL_SECONDS}
  backoffLimit: 0
  template:
    metadata:
      labels:
        app: preheat
    spec:
      restartPolicy: Never
      containers:
        - name: grpcurl
          image: ${RUNNER_IMAGE}
          env:
            - name: SCHEDULER_ADDR
              value: "${SCHEDULER_ADDR}"
            - name: INTERVAL_SECONDS
              value: "${INTERVAL_SECONDS}"
            - name: REGISTRY_USERNAME
              value: "${USERNAME}"
            - name: REGISTRY_PASSWORD
              value: "${PASSWORD}"
            - name: IMAGES_B64
              value: "${IMAGES_B64}"
          command: ["/bin/bash", "-c"]
          args:
            - |
              set -euo pipefail
              export DEBIAN_FRONTEND=noninteractive
              apt-get update
              apt-get install -y --no-install-recommends curl ca-certificates tar
              GRPCURL_VERSION=1.9.1
              ARCH="\$(uname -m)"
              case "\${ARCH}" in
                x86_64) GRPCURL_ARCH=x86_64 ;;
                aarch64) GRPCURL_ARCH=arm64 ;;
                *) echo "unsupported arch: \${ARCH}" >&2; exit 1 ;;
              esac
              curl -fsSL -o /tmp/grpcurl.tar.gz \
                "https://github.com/fullstorydev/grpcurl/releases/download/v\${GRPCURL_VERSION}/grpcurl_\${GRPCURL_VERSION}_linux_\${GRPCURL_ARCH}.tar.gz"
              tar -xzf /tmp/grpcurl.tar.gz -C /usr/local/bin grpcurl
              chmod +x /usr/local/bin/grpcurl
              grpcurl --version

              echo "\${IMAGES_B64}" | base64 -d > /tmp/images.txt

              # HOST/NS/REPO:TAG  ->  https://HOST/v2/NS/REPO/manifests/TAG
              build_url() {
                local image="\$1" host rest repo ref
                host="\${image%%/*}"
                rest="\${image#*/}"
                if [[ "\${host}" == "\${image}" ]]; then
                  echo "ERR: not a fully qualified image: \${image}" >&2
                  return 1
                fi
                if [[ "\${rest}" == *"@"* ]]; then
                  ref="\${rest##*@}"; repo="\${rest%@*}"
                elif [[ "\${rest##*/}" == *":"* ]]; then
                  ref="\${rest##*:}"; repo="\${rest%:*}"
                else
                  ref="latest"; repo="\${rest}"
                fi
                echo "https://\${host}/v2/\${repo}/manifests/\${ref}"
              }

              total=0; ok=0; fail=0
              while IFS= read -r line || [[ -n "\${line}" ]]; do
                image="\$(echo "\${line}" | sed 's/#.*//' | xargs || true)"
                [[ -z "\${image}" ]] && continue
                total=\$((total+1))
                if ! url="\$(build_url "\${image}")"; then
                  echo "[SKIP] \${image} (parse failed)"; fail=\$((fail+1)); continue
                fi
                echo "[PREHEAT] \${image} -> \${url}"
                req=\$(printf '{"url":"%s","username":"%s","password":"%s","scope":"all_seed_peers","insecureSkipVerify":true}' \
                  "\${url}" "\${REGISTRY_USERNAME}" "\${REGISTRY_PASSWORD}")
                if grpcurl -plaintext -d "\${req}" \
                     "\${SCHEDULER_ADDR}" scheduler.v2.Scheduler.PreheatImage; then
                  echo "[OK] \${image}"; ok=\$((ok+1))
                else
                  echo "[FAIL] \${image}"; fail=\$((fail+1))
                fi
                sleep "\${INTERVAL_SECONDS}"
              done < /tmp/images.txt

              echo "Done. total=\${total} ok=\${ok} fail=\${fail}"
              [[ "\${fail}" -eq 0 ]]
          resources:
            requests:
              cpu: "100m"
              memory: "128Mi"
            limits:
              cpu: "500m"
              memory: "256Mi"
EOF

cat <<EOF
>> Job ${JOB_NAME} submitted; it runs in the cluster and self-cleans ${TTL_SECONDS}s after finishing.
>> Track progress:
     kubectl -n ${NAMESPACE} logs -f job/${JOB_NAME}
>> Check status:
     kubectl -n ${NAMESPACE} get job ${JOB_NAME}
EOF
